"""Extract monthly SPEI at each region centroid.

One NetCDF download per time scale. The URL, the scales, and the output
path live in ``ingest/spei.yml``. Centroids and the start year live in
``ingest/regions.yml``.

The body is streamed to a temporary file and deleted after the extract.
A CSV that is already there is left alone unless ``force`` is set.
``test`` is the one region and scale in the config. ``backfill`` is
every region and every configured scale.

The CSV is the extract. This module does not create a table.
"""

import argparse
import csv
import math
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Protocol

import numpy as np
import xarray as xr

from ingest.config import (
    ConfigError,
    Region,
    SpeiConfig,
    StudyConfig,
    load_config,
    load_spei_config,
)

# NetCDF4 is HDF5. The magic is checked before xarray opens the file.
_HDF5_MAGIC = b"\x89HDF\r\n\x1a\n"
# One mebibyte. The download writes this much at a time.
_CHUNK_BYTES = 1024 * 1024
_HEADER = "region,month,scale,spei"
_NETCDF_ENGINE = "h5netcdf"
_MONTH = re.compile(r"[0-9]{4}-[0-9]{2}")


class SpeiError(RuntimeError):
    """A SPEI series could not be saved."""

    def __init__(self, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable


class Transport(Protocol):
    """The HTTP call this module makes. Tests pass a fake.

    The body is a stream. The caller closes it. The whole file is not
    returned as one bytes object.
    """

    def open(self, url: str) -> tuple[int, Mapping[str, str], BinaryIO]: ...


@dataclass(frozen=True)
class ScaleJob:
    scale: int
    regions: tuple[Region, ...]


@dataclass(frozen=True)
class ExtractResult:
    path: Path
    skipped: bool
    rows: int
    cell_lat: float | None
    cell_lon: float | None
    first_month: str | None
    last_month: str | None


@dataclass(frozen=True)
class RunResult:
    extracts: tuple[ExtractResult, ...]
    downloads: int


def scale_token(scale: int, width: int) -> str:
    """Zero-pad a time scale to the configured width."""
    if scale < 1 or width < 1:
        raise SpeiError(f"Cannot format scale {scale} with width {width}.")
    text = f"{scale:0{width}d}"
    if len(text) != width:
        raise SpeiError(f"Scale {scale} does not fit in {width} digits.")
    return text


def build_url(scale: int, settings: SpeiConfig) -> str:
    """The NetCDF URL for one time scale, from the config template."""
    return settings.url_template.format(scale=scale_token(scale, settings.scale_width))


def artifact_path(
    output_dir: Path, region_slug: str, scale: int, settings: SpeiConfig
) -> Path:
    """``{output_dir}/{region}/spei{scale}.csv``.

    The scale is padded the same way as the remote file name, so a second
    run finds the same path.
    """
    token = scale_token(scale, settings.scale_width)
    path = output_dir / region_slug / f"spei{token}.csv"
    root = output_dir.resolve()
    if not path.resolve().is_relative_to(root):
        raise SpeiError(f"Refusing to write outside {output_dir}.")
    return path


def nearest_cell(
    coords: Sequence[float], target: float, *, axis: str
) -> tuple[int, float]:
    """Index of the closest cell, and the distance in degrees.

    Latitude uses absolute distance. Longitude folds into -180 to 180
    and wraps at the date line. When two cells are equally close, the
    lower coordinate wins: the more southern cell, or the more western
    cell. The second key is the earlier index, so a repeated coordinate
    is stable.
    """
    if axis not in ("latitude", "longitude"):
        raise SpeiError(f"Unknown axis {axis!r}.")
    values = [float(item) for item in coords]
    if not values:
        raise SpeiError(f"The {axis} axis is empty.")
    if not math.isfinite(target) or any(not math.isfinite(item) for item in values):
        raise SpeiError(f"The {axis} axis has a non-finite value.")
    if axis == "longitude":
        folded_target = _fold_longitude(target)
        folded = [_fold_longitude(item) for item in values]
        distances = [_longitude_delta(item, folded_target) for item in folded]
        order = folded
    else:
        distances = [abs(item - target) for item in values]
        order = values
    best = min(distances)
    chosen = min(
        (
            index
            for index, distance in enumerate(distances)
            if math.isclose(distance, best, rel_tol=0.0, abs_tol=1e-8)
        ),
        key=lambda index: (order[index], index),
    )
    return chosen, distances[chosen]


def plan_test(study: StudyConfig, settings: SpeiConfig) -> tuple[ScaleJob, ...]:
    """The one region and scale named in the SPEI config."""
    region = _by_slug(study.regions, settings.test_region, "region")
    return (ScaleJob(scale=settings.test_scale, regions=(region,)),)


def plan_backfill(study: StudyConfig, settings: SpeiConfig) -> tuple[ScaleJob, ...]:
    """One download per scale, covering every region."""
    if not study.regions:
        raise ConfigError("No regions to extract.")
    return tuple(
        ScaleJob(scale=scale, regions=study.regions) for scale in settings.scales
    )


def urllib_transport(settings: SpeiConfig) -> Transport:
    """Build the urllib transport. SPEIbase needs no API key."""
    return UrllibTransport(
        user_agent=settings.user_agent,
        timeout_seconds=settings.request_timeout_seconds,
    )


def extract_all(
    jobs: Sequence[ScaleJob],
    *,
    study: StudyConfig,
    settings: SpeiConfig,
    output_dir: Path,
    transport: Transport,
    sleep: Callable[[float], None],
    force: bool = False,
    scratch_dir: Path | None = None,
    chunk_bytes: int = _CHUNK_BYTES,
) -> RunResult:
    """Extract each scale, or skip a region whose CSV is already there.

    A scale is downloaded only when at least one of its regions still
    needs a file. The pause sits between downloads, not before the first
    and not after a scale that was entirely skipped.
    """
    if chunk_bytes < 1:
        raise SpeiError(f"Download chunk size must be positive, got {chunk_bytes}.")
    extracts: list[ExtractResult] = []
    downloads = 0
    for job in jobs:
        decisions = _decisions(job, output_dir, settings, force=force)
        pending = [(region, path) for region, path, skip in decisions if not skip]
        written: dict[Path, ExtractResult] = {}
        if pending:
            if downloads > 0 and settings.pause_between_downloads_seconds > 0:
                sleep(float(settings.pause_between_downloads_seconds))
            written = _download_scale(
                job,
                pending,
                study=study,
                settings=settings,
                transport=transport,
                sleep=sleep,
                scratch_dir=scratch_dir,
                chunk_bytes=chunk_bytes,
            )
            downloads += 1
        for _region, path, skip in decisions:
            if skip:
                extracts.append(_skipped(path))
            else:
                extracts.append(written[path])
    return RunResult(extracts=tuple(extracts), downloads=downloads)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``python -m ingest.spei``."""
    parser = argparse.ArgumentParser(
        description=(
            "Extract monthly SPEI at each region centroid. "
            "test is the one region and scale in ingest/spei.yml. "
            "backfill is every region and every configured scale."
        )
    )
    parser.add_argument(
        "mode",
        choices=("test", "backfill"),
        help=(
            "test extracts one region and one scale. "
            "backfill extracts every region and scale."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Replace a CSV that is already there. Without this, it is left as it is.",
    )
    parser.add_argument(
        "--regions-config",
        type=Path,
        default=None,
        help="Study-frame YAML. Defaults to ingest/regions.yml.",
    )
    parser.add_argument(
        "--spei-config",
        type=Path,
        default=None,
        help="SPEI YAML. Defaults to ingest/spei.yml.",
    )
    args = parser.parse_args(argv)
    try:
        study = load_config(args.regions_config)
        settings = load_spei_config(args.spei_config)
        if args.mode == "test":
            jobs = plan_test(study, settings)
        else:
            jobs = plan_backfill(study, settings)
        result = extract_all(
            jobs,
            study=study,
            settings=settings,
            output_dir=Path(settings.output_dir),
            transport=urllib_transport(settings),
            sleep=time.sleep,
            force=args.force,
        )
    except (ConfigError, SpeiError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    _report(result)
    return 0


class UrllibTransport:
    """GET a NetCDF file. No API key is sent.

    ``open`` returns the response body unread, so the caller can stream
    it to disk.
    """

    def __init__(self, *, user_agent: str, timeout_seconds: int) -> None:
        self.user_agent = user_agent
        self.timeout_seconds = timeout_seconds

    def open(self, url: str) -> tuple[int, Mapping[str, str], BinaryIO]:
        request = urllib.request.Request(url, method="GET")
        request.add_header("User-Agent", self.user_agent)
        request.add_header("Accept", "application/netcdf, application/x-netcdf, */*")
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout_seconds)
        except urllib.error.HTTPError as exc:
            return exc.code, _header_map(exc.headers), exc
        except urllib.error.URLError as exc:
            raise SpeiError(
                f"Could not reach {url}: {exc.reason}", retryable=True
            ) from exc
        return response.status, _header_map(response.headers), response


def _decisions(
    job: ScaleJob,
    output_dir: Path,
    settings: SpeiConfig,
    *,
    force: bool,
) -> list[tuple[Region, Path, bool]]:
    decisions: list[tuple[Region, Path, bool]] = []
    for region in job.regions:
        path = artifact_path(output_dir, region.slug, job.scale, settings)
        skip = not force and _is_done(path)
        decisions.append((region, path, skip))
    return decisions


def _is_done(path: Path) -> bool:
    """True when a finished CSV is already at ``path``.

    A missing path is not done. A path that exists but is not this
    extract is an error, so a stray file is not treated as success.
    """
    if not path.exists():
        return False
    if not path.is_file():
        raise SpeiError(f"{path} is not a file. Delete it or pass --force.")
    try:
        with path.open(encoding="utf-8") as handle:
            header = handle.readline()
            row = handle.readline()
    except OSError as exc:
        raise SpeiError(f"Could not read {path}: {exc}") from exc
    if header.rstrip("\r\n") != _HEADER or row.strip() == "":
        raise SpeiError(
            f"{path} is not a finished SPEI extract. Delete it or pass --force."
        )
    return True


def _download_scale(
    job: ScaleJob,
    pending: Sequence[tuple[Region, Path]],
    *,
    study: StudyConfig,
    settings: SpeiConfig,
    transport: Transport,
    sleep: Callable[[float], None],
    scratch_dir: Path | None,
    chunk_bytes: int,
) -> dict[Path, ExtractResult]:
    token = scale_token(job.scale, settings.scale_width)
    if scratch_dir is None:
        with tempfile.TemporaryDirectory(prefix="spei-") as tmp:
            return _extract_downloaded(
                Path(tmp),
                token,
                job,
                pending,
                study=study,
                settings=settings,
                transport=transport,
                sleep=sleep,
                chunk_bytes=chunk_bytes,
            )
    scratch_dir.mkdir(parents=True, exist_ok=True)
    return _extract_downloaded(
        scratch_dir,
        token,
        job,
        pending,
        study=study,
        settings=settings,
        transport=transport,
        sleep=sleep,
        chunk_bytes=chunk_bytes,
    )


def _extract_downloaded(
    folder: Path,
    token: str,
    job: ScaleJob,
    pending: Sequence[tuple[Region, Path]],
    *,
    study: StudyConfig,
    settings: SpeiConfig,
    transport: Transport,
    sleep: Callable[[float], None],
    chunk_bytes: int,
) -> dict[Path, ExtractResult]:
    nc_path = folder / f"spei{token}.nc"
    try:
        download_file(
            build_url(job.scale, settings),
            nc_path,
            settings=settings,
            transport=transport,
            sleep=sleep,
            chunk_bytes=chunk_bytes,
        )
        return _read_regions(
            nc_path,
            job,
            pending,
            study=study,
            settings=settings,
        )
    finally:
        nc_path.unlink(missing_ok=True)


def download_file(
    url: str,
    dest: Path,
    *,
    settings: SpeiConfig,
    transport: Transport,
    sleep: Callable[[float], None],
    chunk_bytes: int = _CHUNK_BYTES,
) -> None:
    """Stream ``url`` to ``dest``. A failed attempt deletes the partial file."""
    if chunk_bytes < 1:
        raise SpeiError(f"Download chunk size must be positive, got {chunk_bytes}.")
    for attempt in range(settings.retry_max_attempts):
        try:
            _download_once(url, dest, transport=transport, chunk_bytes=chunk_bytes)
            return
        except SpeiError as exc:
            dest.unlink(missing_ok=True)
            if not exc.retryable or attempt + 1 == settings.retry_max_attempts:
                raise
            sleep(_backoff_seconds(attempt, settings))


def _download_once(
    url: str,
    dest: Path,
    *,
    transport: Transport,
    chunk_bytes: int,
) -> None:
    status, _headers, body = transport.open(url)
    try:
        if status != 200:
            snippet = body.read(300)
            detail = _excerpt(snippet)
            extra = f" {detail}" if detail else ""
            raise SpeiError(
                f"Could not download {url}: HTTP {status}.{extra}",
                retryable=status == 429 or 500 <= status <= 599,
            )
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            with dest.open("wb") as handle:
                while True:
                    chunk = body.read(chunk_bytes)
                    if not chunk:
                        break
                    handle.write(chunk)
        except TimeoutError as exc:
            raise SpeiError(f"Could not download {url}: {exc}", retryable=True) from exc
        except OSError as exc:
            raise SpeiError(f"Could not download {url}: {exc}", retryable=True) from exc
    finally:
        body.close()
    _require_hdf5(dest, url)


def _require_hdf5(path: Path, url: str) -> None:
    try:
        with path.open("rb") as handle:
            magic = handle.read(len(_HDF5_MAGIC))
    except OSError as exc:
        raise SpeiError(f"Could not read {path.name}: {exc}", retryable=True) from exc
    if magic != _HDF5_MAGIC:
        raise SpeiError(
            f"{url} did not return a NetCDF4 file. The download was deleted."
        )


def _read_regions(
    nc_path: Path,
    job: ScaleJob,
    pending: Sequence[tuple[Region, Path]],
    *,
    study: StudyConfig,
    settings: SpeiConfig,
) -> dict[Path, ExtractResult]:
    try:
        dataset = xr.open_dataset(
            nc_path,
            engine=_NETCDF_ENGINE,
            mask_and_scale=True,
            decode_times=True,
        )
    except Exception as exc:
        raise SpeiError(f"Could not open the NetCDF file: {exc}") from exc
    written: dict[Path, ExtractResult] = {}
    errors: list[SpeiError] = []
    try:
        _require_version(dataset, settings.version)
        if settings.variable not in dataset:
            raise SpeiError(f"The NetCDF file has no variable {settings.variable!r}.")
        if settings.time_name not in dataset:
            raise SpeiError(f"The NetCDF file has no time axis {settings.time_name!r}.")
        latitudes = _axis(dataset, settings.latitude_name, "latitude")
        longitudes = _axis(dataset, settings.longitude_name, "longitude")
        stamps = np.atleast_1d(np.asarray(dataset[settings.time_name].values))
        for region, path in pending:
            try:
                written[path] = _write_region(
                    dataset,
                    region,
                    path,
                    stamps=stamps,
                    scale=job.scale,
                    start_year=study.study_start_year,
                    settings=settings,
                    latitudes=latitudes,
                    longitudes=longitudes,
                )
            except SpeiError as exc:
                errors.append(exc)
    finally:
        dataset.close()
    if errors:
        raise errors[0]
    return written


def _write_region(
    dataset: xr.Dataset,
    region: Region,
    path: Path,
    *,
    stamps: Sequence[object],
    scale: int,
    start_year: int,
    settings: SpeiConfig,
    latitudes: np.ndarray,
    longitudes: np.ndarray,
) -> ExtractResult:
    lat_index, lat_distance = nearest_cell(
        latitudes.tolist(), region.centroid.lat, axis="latitude"
    )
    lon_index, lon_distance = nearest_cell(
        longitudes.tolist(), region.centroid.lon, axis="longitude"
    )
    _require_on_grid(lat_distance, latitudes, axis="latitude", region=region.slug)
    _require_on_grid(lon_distance, longitudes, axis="longitude", region=region.slug)
    cell_lat = float(latitudes[lat_index])
    cell_lon = float(longitudes[lon_index])
    try:
        series = dataset[settings.variable].isel(
            {
                settings.latitude_name: lat_index,
                settings.longitude_name: lon_index,
            }
        )
    except (KeyError, ValueError) as exc:
        raise SpeiError(
            f"Could not read one cell of {settings.variable}: {exc}"
        ) from exc
    values = np.atleast_1d(np.squeeze(np.asarray(series.values)))
    if values.ndim != 1 or len(values) != len(stamps):
        raise SpeiError("The time axis and the SPEI series differ in length.")
    months = _months_from(
        stamps,
        values,
        _fill_values(series),
        start_year=start_year,
        decimals=settings.decimals,
    )
    if not months:
        raise SpeiError(
            f"{region.slug} scale {scale} has no months from {start_year} onward."
        )
    if all(spei == "" for _month, spei in months):
        where = f"{_format_coordinate(cell_lat)},{_format_coordinate(cell_lon)}"
        raise SpeiError(
            f"{region.slug} scale {scale} is missing at the nearest cell ({where})."
        )
    written = [(region.slug, month, str(scale), spei) for month, spei in months]
    _write_csv(path, written)
    return ExtractResult(
        path=path,
        skipped=False,
        rows=len(written),
        cell_lat=cell_lat,
        cell_lon=cell_lon,
        first_month=written[0][1],
        last_month=written[-1][1],
    )


def _months_from(
    stamps: Sequence[object],
    values: np.ndarray,
    fills: Sequence[float],
    *,
    start_year: int,
    decimals: int,
) -> list[tuple[str, str]]:
    paired = [
        (_month_label(stamp), float(value))
        for stamp, value in zip(stamps, values.tolist(), strict=True)
    ]
    paired.sort(key=lambda item: item[0])
    seen: set[str] = set()
    for month, _value in paired:
        if month in seen:
            raise SpeiError(f"The time axis repeats {month}.")
        seen.add(month)
    kept = [(month, value) for month, value in paired if int(month[:4]) >= start_year]
    return [
        (month, "" if _is_missing(value, fills) else _format_spei(value, decimals))
        for month, value in kept
    ]


def _require_on_grid(
    distance: float, coords: np.ndarray, *, axis: str, region: str
) -> None:
    """Refuse a cell more than half a grid step away.

    On a regular grid the nearest centre is at most half a step from a
    point inside the axis. A larger distance means the centroid is off
    the grid, and the edge cell would be a silent wrong answer.
    """
    limit = _half_step(coords, axis=axis)
    if distance > limit + 1e-6:
        raise SpeiError(
            f"{region} is {distance:.3f} degrees from the nearest {axis} "
            f"cell, more than half a grid step ({limit:.3f})."
        )


def _half_step(coords: np.ndarray, *, axis: str) -> float:
    if axis == "longitude":
        folded = sorted({_fold_longitude(float(item)) for item in coords.tolist()})
    else:
        folded = sorted({float(item) for item in coords.tolist()})
    if len(folded) < 2:
        return 180.0 if axis == "longitude" else 90.0
    gaps = [folded[index + 1] - folded[index] for index in range(len(folded) - 1)]
    if axis == "longitude":
        gaps.append((folded[0] + 360.0) - folded[-1])
    return max(gaps) / 2.0


def _require_version(dataset: xr.Dataset, expected: str) -> None:
    raw = dataset.attrs.get("version")
    if raw is None:
        raise SpeiError("The NetCDF file has no version attribute.")
    found = str(raw).strip()
    if found != expected and not found.startswith(expected + "."):
        raise SpeiError(f"The NetCDF version is {found}, not {expected}.")


def _axis(dataset: xr.Dataset, name: str, kind: str) -> np.ndarray:
    if name not in dataset:
        raise SpeiError(f"The NetCDF file has no {kind} axis {name!r}.")
    values = np.asarray(dataset[name].values, dtype=np.float64)
    if values.ndim != 1 or values.size == 0:
        raise SpeiError(f"The {kind} axis {name!r} is not a one-dimensional list.")
    return values


def _fill_values(series: xr.DataArray) -> list[float]:
    found: list[float] = []
    for source in (series.attrs, series.encoding):
        for key in ("_FillValue", "missing_value"):
            raw = source.get(key)
            if raw is None:
                continue
            try:
                number = float(raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(number):
                found.append(number)
    return found


def _is_missing(value: float, fills: Sequence[float]) -> bool:
    if not math.isfinite(value):
        return True
    return any(_matches_fill(value, fill) for fill in fills)


def _matches_fill(value: float, fill: float) -> bool:
    """True when ``value`` is the file's fill, within float32 rounding.

    SPEIbase stores the fill as 1e30 in float32. A real SPEI value is of
    order one and does not match that sentinel.
    """
    if not math.isfinite(fill):
        return False
    scale = max(1.0, abs(fill))
    return abs(value - fill) <= scale * 1e-5


def _month_label(stamp: object) -> str:
    if isinstance(stamp, np.datetime64):
        if np.isnat(stamp):
            raise SpeiError("The time axis has a missing value.")
        label = str(np.datetime64(stamp, "M"))
    else:
        year = getattr(stamp, "year", None)
        month = getattr(stamp, "month", None)
        if not isinstance(year, int) or not isinstance(month, int):
            raise SpeiError("The time axis did not decode to calendar months.")
        label = f"{year:04d}-{month:02d}"
    if _MONTH.fullmatch(label) is None:
        raise SpeiError(f"Could not read a month from {stamp!r}.")
    return label


def _format_spei(value: float, decimals: int) -> str:
    text = f"{value:.{decimals}f}"
    if float(text) == 0.0 and text.startswith("-"):
        return text[1:]
    return text


def _write_csv(path: Path, rows: Sequence[tuple[str, str, str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    try:
        with partial.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(_HEADER.split(","))
            writer.writerows(rows)
        os.replace(partial, path)
    except OSError as exc:
        raise SpeiError(f"Could not write {path}: {exc}") from exc
    finally:
        partial.unlink(missing_ok=True)


def _skipped(path: Path) -> ExtractResult:
    return ExtractResult(
        path=path,
        skipped=True,
        rows=0,
        cell_lat=None,
        cell_lon=None,
        first_month=None,
        last_month=None,
    )


def _fold_longitude(value: float) -> float:
    """Fold degrees into the half-open interval [-180, 180)."""
    return (value + 180.0) % 360.0 - 180.0


def _longitude_delta(folded: float, target: float) -> float:
    raw = abs(folded - target)
    return min(raw, 360.0 - raw)


def _backoff_seconds(attempt: int, settings: SpeiConfig) -> float:
    growth = settings.retry_initial_seconds * (settings.retry_multiplier**attempt)
    return float(min(growth, settings.retry_max_seconds))


def _by_slug(items: Sequence[Region], slug: str, kind: str) -> Region:
    for item in items:
        if item.slug == slug:
            return item
    raise ConfigError(f"Unknown {kind} {slug!r}.")


def _header_map(headers: object) -> dict[str, str]:
    items = getattr(headers, "items", None)
    if not callable(items):
        return {}
    return {str(key).lower(): str(value) for key, value in items()}


def _excerpt(payload: bytes) -> str:
    return payload.decode("utf-8", "replace").strip().replace("\n", " ")[:200]


def _format_coordinate(value: float) -> str:
    text = f"{value:.6f}".rstrip("0").rstrip(".")
    if text in {"", "-0"}:
        return "0"
    return text


def _report(result: RunResult) -> None:
    for item in result.extracts:
        if item.skipped:
            print(f"skipped {item.path.as_posix()}")
            continue
        cell = ""
        if item.cell_lat is not None and item.cell_lon is not None:
            cell = (
                f" cell={_format_coordinate(item.cell_lat)},"
                f"{_format_coordinate(item.cell_lon)}"
            )
        span = ""
        if item.first_month is not None and item.last_month is not None:
            span = f" months={item.first_month}..{item.last_month}"
        print(f"wrote {item.path.as_posix()} rows={item.rows}{span}{cell}")
    skipped = sum(1 for item in result.extracts if item.skipped)
    wrote = len(result.extracts) - skipped
    print(f"downloads={result.downloads} wrote={wrote} skipped={skipped}")


if __name__ == "__main__":
    raise SystemExit(main())
