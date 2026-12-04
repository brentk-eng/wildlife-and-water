"""Regional mean of CHIRPS v3 monthly rainfall.

One global GeoTIFF per month, from January of the study start year
through the latest published month. The folder, the file name, and the
test slice live in ``ingest/chirps.yml``. Bounding boxes and the start
year live in ``ingest/regions.yml``.

The body is written to a temporary file. The mean is the cells whose
centres sit inside each region's box, ignoring nodata. The raster is
deleted after that. A month already in a region's CSV is left alone
unless ``force`` is set. ``test`` is one region and the newest few
months. ``backfill`` is every region and every month in the window.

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
from datetime import date, timedelta
from pathlib import Path
from typing import BinaryIO, Protocol

import numpy as np
import rasterio
from rasterio.errors import WindowError
from rasterio.windows import Window, from_bounds

from ingest.config import (
    BoundingBox,
    ChirpsConfig,
    ConfigError,
    Region,
    StudyConfig,
    load_chirps_config,
    load_config,
)

# Classic TIFF and BigTIFF, little-endian or big-endian.
_TIFF_MAGICS = (b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")
# One mebibyte. The download writes this much at a time.
_CHUNK_BYTES = 1024 * 1024
_HEADER = "region,month,precip_mm,n_cells"
_MONTH = re.compile(r"[0-9]{4}-[0-9]{2}")
# Float error on a regular degree grid is far smaller than this share of
# a pixel. It keeps a centre that lands on the box edge inside the box.
_EDGE_FRACTION = 1e-6
# 0.05 degrees times the grid width does not land on 180 in float, so the
# published east edge sits a few millionths past 180. A degree of slack
# still rejects a 0-360 raster.
_DEGREE_SLACK = 1.0


class ChirpsError(RuntimeError):
    """A rainfall series could not be saved."""

    def __init__(self, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable


class Transport(Protocol):
    """The HTTP calls this module makes. Tests pass a fake.

    ``head`` only checks that a month has been published. ``open``
    returns the body unread so the caller can stream it to disk.
    """

    def head(self, url: str) -> int: ...

    def open(self, url: str) -> tuple[int, Mapping[str, str], BinaryIO]: ...


@dataclass(frozen=True)
class Plan:
    regions: tuple[Region, ...]
    months: tuple[str, ...]


@dataclass(frozen=True)
class ExtractResult:
    path: Path
    skipped: bool
    rows: int
    added: int
    first_month: str | None
    last_month: str | None


@dataclass(frozen=True)
class RunResult:
    extracts: tuple[ExtractResult, ...]
    downloads: int


def latest_full_month(today: date) -> str:
    """The month before ``today``, as ``YYYY-MM``."""
    end = today.replace(day=1) - timedelta(days=1)
    return _month_label(end.year, end.month)


def month_span(start_year: int, end_month: str) -> tuple[str, ...]:
    """Inclusive months from January of ``start_year`` through ``end_month``."""
    end_year, end_mon = _parse_month(end_month)
    if start_year < 1:
        raise ChirpsError(f"Cannot start at year {start_year}.")
    if (end_year, end_mon) < (start_year, 1):
        raise ConfigError(
            f"study_start_year {start_year} is after the latest published "
            f"month {end_month}."
        )
    months: list[str] = []
    year, month = start_year, 1
    while (year, month) <= (end_year, end_mon):
        months.append(_month_label(year, month))
        year, month = _shift_month(year, month, 1)
    return tuple(months)


def build_url(month: str, settings: ChirpsConfig) -> str:
    """The GeoTIFF URL for one month, from the config pattern."""
    year, mon = _parse_month(month)
    name = settings.filename_pattern.format(year=f"{year:04d}", month=f"{mon:02d}")
    return f"{settings.base_url}/{name}"


def artifact_path(output_dir: Path, region_slug: str, settings: ChirpsConfig) -> Path:
    """``{output_dir}/{region}/{output_filename}``."""
    path = output_dir / region_slug / settings.output_filename
    root = output_dir.resolve()
    if not path.resolve().is_relative_to(root):
        raise ChirpsError(f"Refusing to write outside {output_dir}.")
    return path


def plan_test(study: StudyConfig, settings: ChirpsConfig, latest_month: str) -> Plan:
    """One region and the newest few published months."""
    region = _by_slug(study.regions, settings.test_region, "region")
    months = month_span(study.study_start_year, latest_month)
    count = min(settings.test_months, len(months))
    return Plan(regions=(region,), months=months[-count:])


def plan_backfill(study: StudyConfig, latest_month: str) -> Plan:
    """Every region, from the study start year through ``latest_month``."""
    if not study.regions:
        raise ConfigError("No regions to read.")
    return Plan(
        regions=study.regions,
        months=month_span(study.study_start_year, latest_month),
    )


def find_latest_published(
    settings: ChirpsConfig,
    *,
    today: date,
    transport: Transport,
    sleep: Callable[[float], None],
) -> str:
    """Newest month that answers, walking back from the latest full month.

    The check is a HEAD request. A 404 means that month is not published
    yet. Anything else is an error once the retries are used up.
    """
    cursor = _parse_month(latest_full_month(today))
    for _step in range(settings.lookback_months):
        label = _month_label(*cursor)
        status = _status(
            build_url(label, settings),
            settings=settings,
            transport=transport,
            sleep=sleep,
        )
        if status == 200:
            return label
        if status != 404:
            raise ChirpsError(f"Could not check {label}: HTTP {status}.")
        cursor = _shift_month(*cursor, -1)
        if cursor[0] < 1:
            break
    start = latest_full_month(today)
    raise ChirpsError(
        f"No monthly file was published in the {settings.lookback_months} "
        f"months through {start}."
    )


def bbox_mean(path: Path, bbox: BoundingBox, *, nodata: float) -> tuple[float, int]:
    """Mean of the cell centres inside ``bbox``, and how many were used.

    ``nodata`` and non-finite values are left out. The published GeoTIFF
    does not tag its missing value, so the caller passes the one from
    config. A cell whose centre is outside the box is left out, even
    when the cell overlaps the edge.
    """
    try:
        dataset = rasterio.open(path)
    except Exception as exc:
        raise ChirpsError(f"Could not open {path.name}: {exc}") from exc
    with dataset:
        return _mean_open(dataset, bbox, nodata=nodata)


def urllib_transport(settings: ChirpsConfig) -> Transport:
    """Build the urllib transport. CHIRPS needs no API key."""
    return UrllibTransport(
        user_agent=settings.user_agent,
        timeout_seconds=settings.request_timeout_seconds,
    )


def ingest_all(
    regions: Sequence[Region],
    months: Sequence[str],
    *,
    settings: ChirpsConfig,
    output_dir: Path,
    transport: Transport,
    sleep: Callable[[float], None],
    force: bool = False,
    scratch_dir: Path | None = None,
    chunk_bytes: int = _CHUNK_BYTES,
) -> RunResult:
    """Fill each region's CSV. A month already stored is not downloaded.

    One GeoTIFF is fetched only when at least one region is missing that
    month, or when ``force`` is set. The pause sits between downloads.
    """
    if not regions:
        raise ChirpsError("No regions to read.")
    if not months:
        raise ChirpsError("No months to read.")
    if chunk_bytes < 1:
        raise ChirpsError(f"Download chunk size must be positive, got {chunk_bytes}.")
    for month in months:
        _parse_month(month)

    stored = {
        region.slug: _load_rows(
            artifact_path(output_dir, region.slug, settings), region.slug, force=force
        )
        for region in regions
    }
    added = dict.fromkeys((region.slug for region in regions), 0)
    downloads = 0
    for month in months:
        pending = [
            region for region in regions if force or month not in stored[region.slug]
        ]
        if not pending:
            continue
        if downloads > 0 and settings.pause_between_downloads_seconds > 0:
            sleep(float(settings.pause_between_downloads_seconds))
        means = _download_month(
            month,
            pending,
            settings=settings,
            transport=transport,
            sleep=sleep,
            scratch_dir=scratch_dir,
            chunk_bytes=chunk_bytes,
        )
        downloads += 1
        for region in pending:
            mean, count = means[region.slug]
            stored[region.slug][month] = (
                region.slug,
                month,
                _format_mm(mean, settings.decimals),
                str(count),
            )
            _write_rows(
                artifact_path(output_dir, region.slug, settings),
                stored[region.slug],
            )
            added[region.slug] += 1

    extracts: list[ExtractResult] = []
    for region in regions:
        path = artifact_path(output_dir, region.slug, settings)
        if added[region.slug] == 0:
            extracts.append(_skipped(path))
            continue
        keys = sorted(stored[region.slug])
        extracts.append(
            ExtractResult(
                path=path,
                skipped=False,
                rows=len(keys),
                added=added[region.slug],
                first_month=keys[0],
                last_month=keys[-1],
            )
        )
    return RunResult(extracts=tuple(extracts), downloads=downloads)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``python -m ingest.chirps``."""
    parser = argparse.ArgumentParser(
        description=(
            "Mean CHIRPS monthly rainfall inside each region box. "
            "test is one region and the newest few months in ingest/chirps.yml. "
            "backfill is every region from the study start year through the "
            "latest published month."
        )
    )
    parser.add_argument(
        "mode",
        choices=("test", "backfill"),
        help=(
            "test reads one region and a few recent months. "
            "backfill reads every region and month."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help=(
            "Download the planned months again and replace those rows. "
            "Without this, a month already in the CSV is left as it is."
        ),
    )
    parser.add_argument(
        "--regions-config",
        type=Path,
        default=None,
        help="Study-frame YAML. Defaults to ingest/regions.yml.",
    )
    parser.add_argument(
        "--chirps-config",
        type=Path,
        default=None,
        help="CHIRPS YAML. Defaults to ingest/chirps.yml.",
    )
    args = parser.parse_args(argv)
    try:
        study = load_config(args.regions_config)
        settings = load_chirps_config(args.chirps_config)
        transport = urllib_transport(settings)
        latest = find_latest_published(
            settings,
            today=date.today(),
            transport=transport,
            sleep=time.sleep,
        )
        if args.mode == "test":
            planned = plan_test(study, settings, latest)
        else:
            planned = plan_backfill(study, latest)
        result = ingest_all(
            planned.regions,
            planned.months,
            settings=settings,
            output_dir=Path(settings.output_dir),
            transport=transport,
            sleep=time.sleep,
            force=args.force,
        )
    except (ConfigError, ChirpsError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    _report(result)
    return 0


class UrllibTransport:
    """GET a GeoTIFF, or HEAD it to see if the month exists. No API key."""

    def __init__(self, *, user_agent: str, timeout_seconds: int) -> None:
        self.user_agent = user_agent
        self.timeout_seconds = timeout_seconds

    def head(self, url: str) -> int:
        request = urllib.request.Request(url, method="HEAD")
        request.add_header("User-Agent", self.user_agent)
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout_seconds)
        except urllib.error.HTTPError as exc:
            exc.close()
            return exc.code
        except urllib.error.URLError as exc:
            raise ChirpsError(
                f"Could not reach {url}: {exc.reason}", retryable=True
            ) from exc
        with response:
            return response.status

    def open(self, url: str) -> tuple[int, Mapping[str, str], BinaryIO]:
        request = urllib.request.Request(url, method="GET")
        request.add_header("User-Agent", self.user_agent)
        request.add_header("Accept", "image/tiff, application/octet-stream, */*")
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout_seconds)
        except urllib.error.HTTPError as exc:
            return exc.code, _header_map(exc.headers), exc
        except urllib.error.URLError as exc:
            raise ChirpsError(
                f"Could not reach {url}: {exc.reason}", retryable=True
            ) from exc
        return response.status, _header_map(response.headers), response


def download_file(
    url: str,
    dest: Path,
    *,
    settings: ChirpsConfig,
    transport: Transport,
    sleep: Callable[[float], None],
    chunk_bytes: int = _CHUNK_BYTES,
) -> None:
    """Stream ``url`` to ``dest``. A failed attempt deletes the partial file."""
    if chunk_bytes < 1:
        raise ChirpsError(f"Download chunk size must be positive, got {chunk_bytes}.")
    for attempt in range(settings.retry_max_attempts):
        try:
            _download_once(url, dest, transport=transport, chunk_bytes=chunk_bytes)
            return
        except ChirpsError as exc:
            dest.unlink(missing_ok=True)
            if not exc.retryable or attempt + 1 == settings.retry_max_attempts:
                raise
            sleep(_backoff_seconds(attempt, settings))


def _mean_open(
    dataset: rasterio.DatasetReader, bbox: BoundingBox, *, nodata: float
) -> tuple[float, int]:
    crs = dataset.crs
    if crs is not None and not crs.is_geographic:
        raise ChirpsError(
            f"The raster CRS is {crs.to_string()}, not longitude and latitude."
        )
    _require_degree_bounds(dataset)
    window = _window_for(dataset, bbox)
    if window is None:
        raise ChirpsError("No cell centre falls inside the bounding box.")
    try:
        data = dataset.read(1, window=window, masked=True)
    except Exception as exc:
        raise ChirpsError(f"Could not read the raster window: {exc}") from exc
    if data.shape != (int(window.height), int(window.width)):
        raise ChirpsError("The raster window came back a different shape.")
    transform = dataset.window_transform(window)
    inside = _centres_inside(transform, data.shape[0], data.shape[1], bbox)
    if not bool(inside.any()):
        raise ChirpsError("No cell centre falls inside the bounding box.")
    values = _observed(data[inside], dataset, nodata)
    scale, offset = _scale_offset(dataset)
    if scale != 1.0 or offset != 0.0:
        values = values * scale + offset
        values = values[np.isfinite(values)]
    if values.size == 0:
        raise ChirpsError("Every cell inside the bounding box is missing.")
    return float(values.mean()), int(values.size)


def _window_for(dataset: rasterio.DatasetReader, bbox: BoundingBox) -> Window | None:
    raw = from_bounds(
        bbox.min_lon,
        bbox.min_lat,
        bbox.max_lon,
        bbox.max_lat,
        dataset.transform,
    )
    expanded = Window(
        raw.col_off - 1,
        raw.row_off - 1,
        raw.width + 2,
        raw.height + 2,
    )
    full = Window(0, 0, dataset.width, dataset.height)
    clipped = _clip(expanded, full)
    if clipped is None:
        return None
    clipped = clipped.round_offsets(op="floor").round_lengths(op="ceil")
    clipped = _clip(clipped, full)
    if clipped is None or clipped.width < 1 or clipped.height < 1:
        return None
    return Window(
        int(clipped.col_off),
        int(clipped.row_off),
        int(clipped.width),
        int(clipped.height),
    )


def _clip(window: Window, full: Window) -> Window | None:
    try:
        return window.intersection(full)
    except WindowError:
        return None


def _centres_inside(
    transform: rasterio.Affine,
    height: int,
    width: int,
    bbox: BoundingBox,
) -> np.ndarray:
    cols = np.arange(width, dtype=np.float64) + 0.5
    rows = np.arange(height, dtype=np.float64) + 0.5
    lon = transform.a * cols[np.newaxis, :] + transform.b * rows[:, np.newaxis]
    lon = lon + transform.c
    lat = transform.d * cols[np.newaxis, :] + transform.e * rows[:, np.newaxis]
    lat = lat + transform.f
    step = max(
        abs(transform.a),
        abs(transform.b),
        abs(transform.d),
        abs(transform.e),
        1e-9,
    )
    edge = step * _EDGE_FRACTION
    return (
        (lon >= bbox.min_lon - edge)
        & (lon <= bbox.max_lon + edge)
        & (lat >= bbox.min_lat - edge)
        & (lat <= bbox.max_lat + edge)
    )


def _observed(
    chosen: np.ndarray, dataset: rasterio.DatasetReader, nodata: float
) -> np.ndarray:
    if np.ma.isMaskedArray(chosen):
        values = np.asarray(chosen.filled(np.nan), dtype=np.float64)
    else:
        values = np.asarray(chosen, dtype=np.float64).ravel()
    values = values[np.isfinite(values)]
    values = values[~_near(values, nodata)]
    file_nodata = dataset.nodata
    if file_nodata is not None:
        try:
            file_value = float(file_nodata)
        except (TypeError, ValueError):
            file_value = float("nan")
        if math.isfinite(file_value):
            values = values[~_near(values, file_value)]
    return values


def _near(values: np.ndarray, fill: float) -> np.ndarray:
    scale = max(1.0, abs(fill))
    return np.abs(values - fill) <= scale * 1e-5


def _require_degree_bounds(dataset: rasterio.DatasetReader) -> None:
    left, bottom, right, top = dataset.bounds
    if (
        left < -180 - _DEGREE_SLACK
        or right > 180 + _DEGREE_SLACK
        or bottom < -90 - _DEGREE_SLACK
        or top > 90 + _DEGREE_SLACK
        or right <= left
        or top <= bottom
    ):
        raise ChirpsError(
            "The raster is not a longitude and latitude grid in the range "
            "-180 to 180 and -90 to 90."
        )


def _scale_offset(dataset: rasterio.DatasetReader) -> tuple[float, float]:
    scales = dataset.scales
    offsets = dataset.offsets
    scale = float(scales[0]) if scales else 1.0
    offset = float(offsets[0]) if offsets else 0.0
    if not math.isfinite(scale) or not math.isfinite(offset) or scale == 0.0:
        raise ChirpsError("The raster scale is not a usable number.")
    return scale, offset


def _download_month(
    month: str,
    pending: Sequence[Region],
    *,
    settings: ChirpsConfig,
    transport: Transport,
    sleep: Callable[[float], None],
    scratch_dir: Path | None,
    chunk_bytes: int,
) -> dict[str, tuple[float, int]]:
    def run(folder: Path) -> dict[str, tuple[float, int]]:
        dest = folder / f"{month}.tif"
        try:
            download_file(
                build_url(month, settings),
                dest,
                settings=settings,
                transport=transport,
                sleep=sleep,
                chunk_bytes=chunk_bytes,
            )
            return {
                region.slug: bbox_mean(dest, region.bbox, nodata=settings.nodata)
                for region in pending
            }
        finally:
            dest.unlink(missing_ok=True)

    if scratch_dir is None:
        with tempfile.TemporaryDirectory(prefix="chirps-") as tmp:
            return run(Path(tmp))
    scratch_dir.mkdir(parents=True, exist_ok=True)
    return run(scratch_dir)


def _status(
    url: str,
    *,
    settings: ChirpsConfig,
    transport: Transport,
    sleep: Callable[[float], None],
) -> int:
    last = 0
    for attempt in range(settings.retry_max_attempts):
        try:
            status = transport.head(url)
        except ChirpsError as exc:
            if not exc.retryable or attempt + 1 == settings.retry_max_attempts:
                raise
            sleep(_backoff_seconds(attempt, settings))
            continue
        if status == 200 or status == 404:
            return status
        last = status
        retryable = status == 429 or 500 <= status <= 599
        if not retryable or attempt + 1 == settings.retry_max_attempts:
            return status
        sleep(_backoff_seconds(attempt, settings))
    return last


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
            detail = _excerpt(body.read(300))
            extra = f" {detail}" if detail else ""
            raise ChirpsError(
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
            raise ChirpsError(
                f"Could not download {url}: {exc}", retryable=True
            ) from exc
        except OSError as exc:
            raise ChirpsError(
                f"Could not download {url}: {exc}", retryable=True
            ) from exc
    finally:
        body.close()
    _require_tiff(dest, url)


def _require_tiff(path: Path, url: str) -> None:
    try:
        with path.open("rb") as handle:
            magic = handle.read(4)
    except OSError as exc:
        raise ChirpsError(f"Could not read {path.name}: {exc}", retryable=True) from exc
    if magic not in _TIFF_MAGICS:
        raise ChirpsError(f"{url} did not return a GeoTIFF. The download was deleted.")


def _load_rows(
    path: Path, slug: str, *, force: bool
) -> dict[str, tuple[str, str, str, str]]:
    if not path.exists():
        return {}
    if not path.is_file():
        raise ChirpsError(f"{path} is not a file. Delete it and run again.")
    try:
        return _parse_csv(path, slug)
    except ChirpsError:
        if force:
            return {}
        raise


def _parse_csv(path: Path, slug: str) -> dict[str, tuple[str, str, str, str]]:
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.reader(handle))
    except OSError as exc:
        raise ChirpsError(f"Could not read {path}: {exc}") from exc
    if not rows or rows[0] != _HEADER.split(","):
        raise ChirpsError(
            f"{path} is not a finished CHIRPS extract. Delete it and run again."
        )
    parsed: dict[str, tuple[str, str, str, str]] = {}
    for row in rows[1:]:
        if len(row) != 4 or row[0] != slug or _MONTH.fullmatch(row[1]) is None:
            raise ChirpsError(
                f"{path} is not a finished CHIRPS extract. Delete it and run again."
            )
        if row[1] in parsed:
            raise ChirpsError(f"{path} repeats {row[1]}.")
        _require_measurement(row[2], row[3])
        parsed[row[1]] = (row[0], row[1], row[2], row[3])
    if not parsed:
        raise ChirpsError(f"{path} has no months. Delete it and run again.")
    return parsed


def _require_measurement(precip: str, count: str) -> None:
    try:
        value = float(precip)
        cells = int(count)
    except ValueError as exc:
        raise ChirpsError("A CHIRPS row has a value that is not a number.") from exc
    if not math.isfinite(value) or cells < 1 or str(cells) != count:
        raise ChirpsError("A CHIRPS row has a value that is not a number.")


def _write_rows(path: Path, rows: Mapping[str, tuple[str, str, str, str]]) -> None:
    ordered = [rows[key] for key in sorted(rows)]
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    try:
        with partial.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(_HEADER.split(","))
            writer.writerows(ordered)
        os.replace(partial, path)
    except OSError as exc:
        raise ChirpsError(f"Could not write {path}: {exc}") from exc
    finally:
        partial.unlink(missing_ok=True)


def _format_mm(value: float, decimals: int) -> str:
    text = f"{value:.{decimals}f}"
    if float(text) == 0.0 and text.startswith("-"):
        return text[1:]
    return text


def _parse_month(value: str) -> tuple[int, int]:
    if _MONTH.fullmatch(value) is None:
        raise ChirpsError(f"Month {value!r} is not YYYY-MM.")
    year = int(value[:4])
    month = int(value[5:7])
    if year < 1 or not 1 <= month <= 12:
        raise ChirpsError(f"Month {value!r} is not YYYY-MM.")
    return year, month


def _month_label(year: int, month: int) -> str:
    return f"{year:04d}-{month:02d}"


def _shift_month(year: int, month: int, step: int) -> tuple[int, int]:
    index = year * 12 + (month - 1) + step
    return index // 12, index % 12 + 1


def _backoff_seconds(attempt: int, settings: ChirpsConfig) -> float:
    growth = settings.retry_initial_seconds * (settings.retry_multiplier**attempt)
    return float(min(growth, settings.retry_max_seconds))


def _by_slug(items: Sequence[Region], slug: str, kind: str) -> Region:
    for item in items:
        if item.slug == slug:
            return item
    raise ConfigError(f"Unknown {kind} {slug!r}.")


def _skipped(path: Path) -> ExtractResult:
    return ExtractResult(
        path=path,
        skipped=True,
        rows=0,
        added=0,
        first_month=None,
        last_month=None,
    )


def _header_map(headers: object) -> dict[str, str]:
    items = getattr(headers, "items", None)
    if not callable(items):
        return {}
    return {str(key).lower(): str(value) for key, value in items()}


def _excerpt(payload: bytes) -> str:
    return payload.decode("utf-8", "replace").strip().replace("\n", " ")[:200]


def _report(result: RunResult) -> None:
    for item in result.extracts:
        if item.skipped:
            print(f"skipped {item.path.as_posix()}")
            continue
        span = ""
        if item.first_month is not None and item.last_month is not None:
            span = f" months={item.first_month}..{item.last_month}"
        print(f"wrote {item.path.as_posix()} rows={item.rows} added={item.added}{span}")
    skipped = sum(1 for item in result.extracts if item.skipped)
    wrote = len(result.extracts) - skipped
    print(f"downloads={result.downloads} wrote={wrote} skipped={skipped}")


if __name__ == "__main__":
    raise SystemExit(main())
