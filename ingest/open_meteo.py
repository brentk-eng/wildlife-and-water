"""Download ERA5 daily precipitation at each region centroid.

One HTTP request per region per calendar year, from the study start year
through the end of the latest full month. The archive URL, the variable,
the reanalysis model, the timezone, and the rate limits live in
``ingest/open_meteo.yml``. Centroids and the start year live in
``ingest/regions.yml``.

A finished year whose file already ends on 31 December is left alone. The
year that is still open is requested again, and so is a past year whose
file stops before 31 December. ``test`` is the one region and year in the
config. ``backfill`` is every region and year.

The 1991-2020 normal is not requested here. There is no upload and no
schedule.
"""

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Protocol

from ingest.config import (
    ConfigError,
    OpenMeteoConfig,
    Region,
    StudyConfig,
    load_config,
    load_open_meteo_config,
)

_SOURCE = "Open-Meteo Historical Weather API"


class OpenMeteoError(RuntimeError):
    """A year of precipitation could not be saved."""


class Transport(Protocol):
    """The HTTP call this module makes. Tests pass a fake."""

    def open(self, url: str) -> tuple[int, Mapping[str, str], bytes]: ...


@dataclass(frozen=True)
class YearSlice:
    region: Region
    year: int
    start: date
    end: date

    @property
    def partial(self) -> bool:
        """True when the window stops before 31 December."""
        return self.end < date(self.year, 12, 31)

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1


@dataclass(frozen=True)
class FetchResult:
    path: Path
    skipped: bool
    rows: int
    weighted_calls: float


def latest_full_month_end(today: date) -> date:
    """Last day of the month before ``today``."""
    return today.replace(day=1) - timedelta(days=1)


def plan_test(study: StudyConfig, settings: OpenMeteoConfig, today: date) -> YearSlice:
    """The one region and year named in the Open-Meteo config."""
    region = _by_slug(study.regions, settings.test_region, "region")
    if settings.test_year < study.study_start_year:
        raise ConfigError(
            f"test_year {settings.test_year} is before study_start_year "
            f"{study.study_start_year}."
        )
    end_limit = latest_full_month_end(today)
    window = _year_window(settings.test_year, end_limit)
    if window is None:
        raise ConfigError(
            f"test_year {settings.test_year} is after the latest full month "
            f"ending {end_limit.isoformat()}."
        )
    start, end = window
    return YearSlice(region, settings.test_year, start, end)


def plan_backfill(study: StudyConfig, today: date) -> tuple[YearSlice, ...]:
    """One file per region per year, from the start year through last month.

    The current year stops at the end of the last full month. Earlier years
    are 1 January through 31 December.
    """
    end_limit = latest_full_month_end(today)
    if study.study_start_year > end_limit.year:
        raise ConfigError(
            f"study_start_year {study.study_start_year} is after the latest "
            f"full month ending {end_limit.isoformat()}."
        )
    slices: list[YearSlice] = []
    for region in study.regions:
        for year in range(study.study_start_year, end_limit.year + 1):
            window = _year_window(year, end_limit)
            if window is None:
                continue
            start, end = window
            slices.append(YearSlice(region, year, start, end))
    return tuple(slices)


def weighted_calls(n_days: int, settings: OpenMeteoConfig) -> float:
    """Call weight for one location and one variable.

    Open-Meteo bills ``locations * (days / weight_days) * (variables /
    weight_variables)``. This client sends one of each. A result below
    ``minimum_weighted_calls`` is raised to that floor. On 4 December 2026
    the ``X-RateLimit-Cost`` header was 1 for a 5-day request and 2.607143
    for 365 days, which is ``365 / 14 / 10``.
    """
    if n_days < 1:
        raise OpenMeteoError(f"Cannot weight {n_days} days.")
    raw = (n_days / settings.weight_days) * (1 / settings.weight_variables)
    if raw < settings.minimum_weighted_calls:
        return settings.minimum_weighted_calls
    return raw


def build_url(sl: YearSlice, settings: OpenMeteoConfig) -> str:
    """One archive request for one centroid and one year window.

    The archive API's query key for the reanalysis is ``models``. The value
    is the model in the config.
    """
    query = urllib.parse.urlencode(
        (
            ("latitude", _format_coordinate(sl.region.centroid.lat)),
            ("longitude", _format_coordinate(sl.region.centroid.lon)),
            ("start_date", sl.start.isoformat()),
            ("end_date", sl.end.isoformat()),
            ("daily", settings.daily_variable),
            ("timezone", settings.timezone),
            ("models", settings.model),
            ("precipitation_unit", settings.precipitation_unit),
        )
    )
    return f"{settings.api_base_url}?{query}"


def artifact_path(output_dir: Path, sl: YearSlice) -> Path:
    """``{output_dir}/{region}/{year}.json``.

    The year is the file name, so a second run finds the same path.
    """
    if sl.year < 1 or sl.start.year != sl.year or sl.end.year != sl.year:
        raise OpenMeteoError(
            f"Year {sl.year} does not match {sl.start.isoformat()} "
            f"through {sl.end.isoformat()}."
        )
    if sl.start > sl.end:
        raise OpenMeteoError(f"{sl.start.isoformat()} is after {sl.end.isoformat()}.")
    folder = output_dir / sl.region.slug
    root = output_dir.resolve()
    if not folder.resolve().is_relative_to(root):
        raise OpenMeteoError(f"Refusing to write outside {output_dir}.")
    return folder / f"{sl.year}.json"


def urllib_transport(settings: OpenMeteoConfig) -> Transport:
    """Build the urllib transport. Open-Meteo needs no API key."""
    return UrllibTransport(
        user_agent=settings.user_agent,
        timeout_seconds=settings.request_timeout_seconds,
    )


def fetch_all(
    slices: Sequence[YearSlice],
    *,
    settings: OpenMeteoConfig,
    output_dir: Path,
    transport: Transport,
    sleep: Callable[[float], None],
) -> tuple[FetchResult, ...]:
    """Download each year, or skip a finished year that is already complete.

    An open year is always requested again. A past year is skipped only
    when its file exists and records 31 December. The pause sits between
    requests that hit the API, not before the first and not after a skip.
    """
    planned = [
        (sl, artifact_path(output_dir, sl), _should_skip(sl, output_dir))
        for sl in slices
    ]
    _require_limits([sl for sl, _path, skip in planned if not skip], settings)

    results: list[FetchResult] = []
    requested = False
    for sl, path, skip in planned:
        if skip:
            results.append(
                FetchResult(path=path, skipped=True, rows=0, weighted_calls=0.0)
            )
            continue
        if requested and settings.pause_between_requests_seconds > 0:
            sleep(float(settings.pause_between_requests_seconds))
        results.append(
            _fetch_one(sl, path, settings=settings, transport=transport, sleep=sleep)
        )
        requested = True
    return tuple(results)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``python -m ingest.open_meteo``."""
    parser = argparse.ArgumentParser(
        description=(
            "Download ERA5 daily precipitation at each region centroid. "
            "test is the one region and year in ingest/open_meteo.yml. "
            "backfill is every region from the study start year through "
            "the latest full month."
        )
    )
    parser.add_argument(
        "mode",
        choices=("test", "backfill"),
        help=(
            "test downloads one region and one year. "
            "backfill downloads every region and year."
        ),
    )
    parser.add_argument(
        "--regions-config",
        type=Path,
        default=None,
        help="Study-frame YAML. Defaults to ingest/regions.yml.",
    )
    parser.add_argument(
        "--open-meteo-config",
        type=Path,
        default=None,
        help="Open-Meteo client YAML. Defaults to ingest/open_meteo.yml.",
    )
    args = parser.parse_args(argv)
    try:
        study = load_config(args.regions_config)
        settings = load_open_meteo_config(args.open_meteo_config)
        today = date.today()
        slices: Sequence[YearSlice]
        if args.mode == "test":
            slices = (plan_test(study, settings, today),)
        else:
            slices = plan_backfill(study, today)
        results = fetch_all(
            slices,
            settings=settings,
            output_dir=Path(settings.output_dir),
            transport=urllib_transport(settings),
            sleep=time.sleep,
        )
    except (ConfigError, OpenMeteoError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    _report(results)
    return 0


class UrllibTransport:
    """GET against the archive API. No API key is sent."""

    def __init__(self, *, user_agent: str, timeout_seconds: int) -> None:
        self.user_agent = user_agent
        self.timeout_seconds = timeout_seconds

    def open(self, url: str) -> tuple[int, Mapping[str, str], bytes]:
        request = urllib.request.Request(url, method="GET")
        request.add_header("User-Agent", self.user_agent)
        request.add_header("Accept", "application/json")
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout_seconds)
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            return exc.code, _header_map(exc.headers), raw
        except urllib.error.URLError as exc:
            raise OpenMeteoError(f"Could not reach Open-Meteo: {exc.reason}") from exc
        with response:
            return response.status, _header_map(response.headers), response.read()


def _fetch_one(
    sl: YearSlice,
    path: Path,
    *,
    settings: OpenMeteoConfig,
    transport: Transport,
    sleep: Callable[[float], None],
) -> FetchResult:
    url = build_url(sl, settings)
    body = _request(url, settings=settings, transport=transport, sleep=sleep)
    document = _parse_daily(body, sl, settings)
    _write_json(path, document)
    return FetchResult(
        path=path,
        skipped=False,
        rows=sl.days,
        weighted_calls=weighted_calls(sl.days, settings),
    )


def _request(
    url: str,
    *,
    settings: OpenMeteoConfig,
    transport: Transport,
    sleep: Callable[[float], None],
) -> bytes:
    last_status = 0
    last_body = b""
    for attempt in range(settings.retry_max_attempts):
        status, headers, payload = transport.open(url)
        if status == 200:
            return payload
        last_status = status
        last_body = payload
        if attempt + 1 == settings.retry_max_attempts or not _retryable(status):
            break
        sleep(_backoff_seconds(attempt, settings, headers))
    _raise_for_status(last_status, last_body)
    raise OpenMeteoError(f"Open-Meteo returned HTTP {last_status}.")


def _should_skip(sl: YearSlice, output_dir: Path) -> bool:
    """Skip a closed year only when the file already ends on 31 December.

    An open year is never skipped. ERA5 can fill a null in the last days
    without the end date moving, and the next month extends the window.
    A file left from that open year does not block the full year later,
    because its end date is not 31 December.
    """
    if sl.partial:
        return False
    path = artifact_path(output_dir, sl)
    return _recorded_end(path) == date(sl.year, 12, 31)


def _recorded_end(path: Path) -> date | None:
    if not path.is_file():
        return None
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise OpenMeteoError(
            f"{path} is not valid JSON. Delete it to download the year again."
        ) from exc
    if not isinstance(parsed, dict):
        raise OpenMeteoError(
            f"{path} is not a JSON object. Delete it to download the year again."
        )
    raw = parsed.get("end_date")
    if not isinstance(raw, str):
        raise OpenMeteoError(
            f"{path} has no end_date. Delete it to download the year again."
        )
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise OpenMeteoError(
            f"{path} has an end_date this client cannot read. "
            "Delete it to download the year again."
        ) from exc


def _require_limits(pending: Sequence[YearSlice], settings: OpenMeteoConfig) -> None:
    if not pending:
        return
    weights = [weighted_calls(sl.days, settings) for sl in pending]
    total = sum(weights)
    heaviest = max(weights)
    if heaviest > settings.limit_per_minute:
        raise OpenMeteoError(
            f"One year would count as {_format_calls(heaviest)} API calls, "
            f"above the per-minute limit of {settings.limit_per_minute}."
        )
    if total > settings.limit_per_hour:
        raise OpenMeteoError(
            f"This run would count as {_format_calls(total)} API calls, "
            f"above the hourly limit of {settings.limit_per_hour}. "
            "The client does not spread one run across hours."
        )
    if total > settings.limit_per_day:
        raise OpenMeteoError(
            f"This run would count as {_format_calls(total)} API calls, "
            f"above the daily limit of {settings.limit_per_day}."
        )


def _parse_daily(
    payload: bytes, sl: YearSlice, settings: OpenMeteoConfig
) -> dict[str, object]:
    document = _json_object(payload)
    if document.get("error") is True:
        reason = document.get("reason")
        detail = reason.strip() if isinstance(reason, str) else ""
        suffix = f" {detail}" if detail else ""
        raise OpenMeteoError(f"Open-Meteo rejected the request.{suffix}")
    timezone = document.get("timezone")
    if timezone != settings.timezone:
        raise OpenMeteoError(
            f"Open-Meteo timezone {timezone!r} did not match {settings.timezone!r}."
        )
    daily = document.get("daily")
    units = document.get("daily_units")
    if not isinstance(daily, dict) or not isinstance(units, dict):
        raise OpenMeteoError("Open-Meteo returned no daily series.")
    variable = settings.daily_variable
    times = daily.get("time")
    values = daily.get(variable)
    if not isinstance(times, list) or not isinstance(values, list):
        raise OpenMeteoError(f"Open-Meteo returned no daily {variable} series.")
    unit = units.get(variable)
    if unit != settings.precipitation_unit:
        raise OpenMeteoError(
            f"Open-Meteo unit for {variable} was {unit!r}, "
            f"not {settings.precipitation_unit!r}."
        )
    if len(times) != len(values):
        raise OpenMeteoError(
            f"Open-Meteo returned {len(times)} dates and {len(values)} "
            f"{variable} values for {sl.region.slug} {sl.year}."
        )
    expected = [
        (sl.start + timedelta(days=offset)).isoformat() for offset in range(sl.days)
    ]
    if times != expected:
        raise OpenMeteoError(
            f"Open-Meteo dates for {sl.region.slug} {sl.year} did not match "
            f"{sl.start.isoformat()} through {sl.end.isoformat()}."
        )
    rows = [
        {"date": day, variable: _measurement(value, day, variable)}
        for day, value in zip(times, values, strict=True)
    ]
    return {
        "attribution": settings.attribution,
        "elevation_m": _required_number(document, "elevation"),
        "end_date": sl.end.isoformat(),
        "grid_latitude": _required_number(document, "latitude"),
        "grid_longitude": _required_number(document, "longitude"),
        "latitude": round(sl.region.centroid.lat, 5),
        "longitude": round(sl.region.centroid.lon, 5),
        "model": settings.model,
        "partial": sl.partial,
        "region_name": sl.region.name,
        "region_slug": sl.region.slug,
        "rows": rows,
        "source": _SOURCE,
        "source_url": settings.api_base_url,
        "start_date": sl.start.isoformat(),
        "timezone": settings.timezone,
        "unit": unit,
        "utc_offset_seconds": _required_int(document, "utc_offset_seconds"),
        "variable": variable,
        "year": sl.year,
    }


def _measurement(value: object, day: object, variable: str) -> float | int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise OpenMeteoError(
            f"Open-Meteo {variable} for {day} was {value!r}, not a number."
        )
    return value


def _required_number(document: Mapping[str, object], key: str) -> float | int:
    value = document.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise OpenMeteoError(f"Open-Meteo returned no {key}.")
    return value


def _required_int(document: Mapping[str, object], key: str) -> int:
    value = document.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise OpenMeteoError(f"Open-Meteo returned no {key}.")
    return value


def _year_window(year: int, end_limit: date) -> tuple[date, date] | None:
    if year > end_limit.year or year < 1:
        return None
    start = date(year, 1, 1)
    end = date(year, 12, 31)
    if end > end_limit:
        end = end_limit
    if start > end:
        return None
    return start, end


def _by_slug(items: Sequence[Region], slug: str, kind: str) -> Region:
    for item in items:
        if item.slug == slug:
            return item
    raise ConfigError(f"No {kind} with slug {slug!r}.")


def _format_coordinate(value: float) -> str:
    text = f"{value:.5f}".rstrip("0").rstrip(".")
    if text in {"", "-0"}:
        return "0"
    return text


def _format_calls(value: float) -> str:
    text = f"{value:.6f}".rstrip("0").rstrip(".")
    if text in {"", "-0"}:
        return "0"
    return text


def _retryable(status: int) -> bool:
    return status == 429 or 500 <= status <= 599


def _backoff_seconds(
    attempt: int, settings: OpenMeteoConfig, headers: Mapping[str, str]
) -> float:
    growth = settings.retry_initial_seconds * (settings.retry_multiplier**attempt)
    delay = min(float(growth), float(settings.retry_max_seconds))
    retry_after = _retry_after_seconds(headers)
    if retry_after is not None:
        delay = max(delay, min(retry_after, float(settings.retry_max_seconds)))
    return delay


def _retry_after_seconds(headers: Mapping[str, str]) -> float | None:
    raw = None
    for key, value in headers.items():
        if key.lower() == "retry-after":
            raw = value
            break
    if raw is None:
        return None
    try:
        parsed = float(raw.strip())
    except ValueError:
        return None
    if parsed < 0:
        return None
    return parsed


def _header_map(headers: object) -> dict[str, str]:
    items = getattr(headers, "items", None)
    if not callable(items):
        return {}
    return {str(key).lower(): str(value) for key, value in items()}


def _json_object(payload: bytes) -> dict[str, object]:
    try:
        parsed = json.loads(payload.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise OpenMeteoError(
            "Open-Meteo returned a response that was not JSON."
        ) from exc
    if not isinstance(parsed, dict):
        raise OpenMeteoError(
            "Open-Meteo returned a response that was not a JSON object."
        )
    return parsed


def _raise_for_status(status: int, payload: bytes) -> None:
    if status == 429:
        raise OpenMeteoError(
            "Open-Meteo returned HTTP 429 (too many requests). Wait, then "
            "run the command again. A finished year that is already saved "
            "is skipped."
        )
    excerpt = _excerpt(payload)
    detail = f" {excerpt}" if excerpt else ""
    raise OpenMeteoError(f"Open-Meteo returned HTTP {status}.{detail}")


def _excerpt(payload: bytes) -> str:
    text = payload.decode("utf-8", "replace").strip().replace("\n", " ")
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, dict):
        reason = parsed.get("reason")
        if isinstance(reason, str) and reason.strip() != "":
            text = reason.strip().replace("\n", " ")
    return text[:300]


def _write_json(path: Path, payload: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    try:
        partial.write_text(
            json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        os.replace(partial, path)
    finally:
        partial.unlink(missing_ok=True)


def _report(results: Sequence[FetchResult]) -> None:
    for result in results:
        if result.skipped:
            print(f"skipped {result.path.as_posix()}")
        else:
            print(
                f"wrote {result.path.as_posix()} "
                f"rows={result.rows} calls={_format_calls(result.weighted_calls)}"
            )
    made = [result for result in results if not result.skipped]
    total = sum(result.weighted_calls for result in made)
    print(
        f"http_requests={len(made)} skipped={len(results) - len(made)} "
        f"weighted_calls={_format_calls(total)}"
    )


if __name__ == "__main__":
    raise SystemExit(main())
