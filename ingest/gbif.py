"""Download GBIF occurrences for the study frame.

The search API stops paging once ``offset + limit`` passes 100,001 records.
This module uses the asynchronous download API instead: it submits one
predicate, polls until the zip is ready, and saves that zip plus a manifest
that holds the download key, the DOI, and the dataset citations.

``test`` downloads the single slice in ``ingest/gbif.yml``. ``backfill``
downloads every region and taxon from the study start year through the
latest full calendar year, one request at a time. A zip that is already on
disk is left alone. Credentials are ``GBIF_USER`` and ``GBIF_PASSWORD``.
Notifications are off, so an email address is not read.

The download format, the poll backoff, and the output directory come from
``ingest/gbif.yml``. Region boxes, taxon keys, and the start year come from
``ingest/regions.yml``.
"""

import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Protocol, TypeVar

from ingest.config import (
    BoundingBox,
    ConfigError,
    GbifConfig,
    Region,
    SpeciesGroup,
    StudyConfig,
    load_config,
    load_gbif_config,
)

# Statuses that still need another poll. SUSPENDED is paused and resumed
# by GBIF, so it is not a failure.
_IN_PROGRESS = frozenset({"PREPARING", "RUNNING", "SUSPENDED"})
# Statuses that will not produce a file we can save.
_TERMINAL_FAILURE = frozenset({"FAILED", "KILLED", "CANCELLED", "FILE_ERASED"})
# A broken dataset list must not loop forever.
_MAX_DATASET_PAGES = 10000

_S = TypeVar("_S", bound="_Slugged")


class GbifError(RuntimeError):
    """A download could not be saved."""


class _Slugged(Protocol):
    @property
    def slug(self) -> str: ...


class Transport(Protocol):
    """The HTTP calls this module makes. Tests pass a fake."""

    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
    ) -> tuple[int, str, bytes]: ...

    def download(self, url: str, destination: Path) -> tuple[int, str]: ...


@dataclass(frozen=True)
class DownloadSlice:
    region: Region
    species_group: SpeciesGroup
    year_start: int
    year_end: int


@dataclass(frozen=True)
class DownloadResult:
    zip_path: Path
    manifest_path: Path
    skipped: bool
    doi: str | None
    manifest_missing: bool


@dataclass(frozen=True)
class _Paths:
    zip_path: Path
    manifest_path: Path
    pending_path: Path


def latest_full_year(today: date) -> int:
    """Return the last calendar year that is already over."""
    return today.year - 1


def plan_test(study: StudyConfig, gbif: GbifConfig, today: date) -> DownloadSlice:
    """The one slice named in the GBIF config, for a single year."""
    region = _by_slug(study.regions, gbif.test_region, "region")
    group = _by_slug(study.species_groups, gbif.test_taxon, "species group")
    if gbif.test_year < study.study_start_year:
        raise ConfigError(
            f"test_year {gbif.test_year} is before study_start_year "
            f"{study.study_start_year}."
        )
    if gbif.test_year > today.year:
        raise ConfigError(
            f"test_year {gbif.test_year} is after the current year {today.year}."
        )
    return DownloadSlice(region, group, gbif.test_year, gbif.test_year)


def plan_backfill(study: StudyConfig, today: date) -> tuple[DownloadSlice, ...]:
    """One slice per region and taxon, from the start year through last year.

    Six regions and two taxa is twelve downloads, each covering the whole
    year range. They run one at a time, so the client holds at most one of
    the incomplete downloads GBIF allows a user.
    """
    end = latest_full_year(today)
    if study.study_start_year > end:
        raise ConfigError(
            f"study_start_year {study.study_start_year} is after the latest "
            f"full year {end}."
        )
    return tuple(
        DownloadSlice(region, group, study.study_start_year, end)
        for region in study.regions
        for group in study.species_groups
    )


def format_coordinate(value: float) -> str:
    """Format a degree value for WKT, without trailing zeros."""
    text = f"{value:.5f}".rstrip("0").rstrip(".")
    if text in {"", "-0"}:
        return "0"
    return text


def bounding_polygon(bbox: BoundingBox) -> str:
    """Anti-clockwise WKT polygon for a region box.

    GBIF treats a clockwise ring as the outside of the box. The ring starts
    at the south-west corner and walks east, so the interior stays on the left.
    """
    corners = (
        (bbox.min_lon, bbox.min_lat),
        (bbox.max_lon, bbox.min_lat),
        (bbox.max_lon, bbox.max_lat),
        (bbox.min_lon, bbox.max_lat),
        (bbox.min_lon, bbox.min_lat),
    )
    body = ", ".join(
        f"{format_coordinate(lon)} {format_coordinate(lat)}" for lon, lat in corners
    )
    return f"POLYGON(({body}))"


def build_predicate(sl: DownloadSlice) -> dict[str, object]:
    """Build the download predicate for one slice.

    ``checklistKey`` is omitted. The study frame stores GBIF backbone integer
    keys, and that is the taxonomy the download API uses when the checklist
    is left unset. Catalogue of Life identifiers are a different list.
    """
    group = sl.species_group
    return {
        "type": "and",
        "predicates": [
            _equals("TAXON_KEY", str(group.gbif_taxon_key)),
            {"type": "within", "geometry": bounding_polygon(sl.region.bbox)},
            _equals_range("greaterThanOrEquals", "YEAR", sl.year_start),
            _equals_range("lessThanOrEquals", "YEAR", sl.year_end),
            _equals("HAS_COORDINATE", "true"),
            _equals("HAS_GEOSPATIAL_ISSUE", "false"),
        ],
    }


def build_request(sl: DownloadSlice, fmt: str) -> dict[str, object]:
    """JSON body for ``POST /occurrence/download/request``.

    ``sendNotification`` is false, so GBIF is not asked to mail anyone and
    the body has no email address.
    """
    return {
        "sendNotification": False,
        "format": fmt,
        "predicate": build_predicate(sl),
    }


def artifact_paths(output_dir: Path, sl: DownloadSlice) -> _Paths:
    """Local zip, manifest, and pending paths for one slice.

    The names are the region slug, the taxon slug, and the year range, so a
    second run finds the same paths. The GBIF download key is not part of
    the name, because GBIF mints a new key for every request.
    """
    if sl.year_start < 1 or sl.year_end < 1 or sl.year_start > sl.year_end:
        raise GbifError(
            f"Year range {sl.year_start}-{sl.year_end} is not a usable range."
        )
    folder = output_dir / sl.region.slug / sl.species_group.slug
    root = output_dir.resolve()
    if not folder.resolve().is_relative_to(root):
        raise GbifError(f"Refusing to write outside {output_dir}.")
    stem = f"{sl.year_start}-{sl.year_end}"
    return _Paths(
        zip_path=folder / f"{stem}.zip",
        manifest_path=folder / f"{stem}.manifest.json",
        pending_path=folder / f"{stem}.pending.json",
    )


def gbif_credentials(environ: Mapping[str, str] | None = None) -> tuple[str, str]:
    """Read ``GBIF_USER`` and ``GBIF_PASSWORD``.

    Raises ``GbifError`` when either is missing. The values are not included
    in the error. ``GBIF_EMAIL`` is not read.
    """
    env = os.environ if environ is None else environ
    missing = [
        name
        for name in ("GBIF_USER", "GBIF_PASSWORD")
        if env.get(name, "").strip() == ""
    ]
    if missing:
        raise GbifError(
            "Missing environment variable(s): "
            + ", ".join(missing)
            + ". See .env.example."
        )
    user = env["GBIF_USER"].strip()
    password = env["GBIF_PASSWORD"].strip()
    if ":" in user or any(char.isspace() for char in user):
        raise GbifError("GBIF_USER must not contain a colon or whitespace.")
    return user, password


def same_api_host(url: str, api_base_url: str) -> bool:
    """True when ``url`` is https on the same host as the GBIF API base."""
    target = urllib.parse.urlsplit(url)
    base = urllib.parse.urlsplit(api_base_url)
    return (
        target.scheme == "https"
        and base.scheme == "https"
        and target.netloc != ""
        and target.netloc == base.netloc
    )


def gbif_transport(gbif: GbifConfig, user: str, password: str) -> Transport:
    """Build the urllib transport. The password stays on this object."""
    return UrllibTransport(
        api_base_url=gbif.api_base_url,
        user=user,
        password=password,
        user_agent=gbif.user_agent,
        timeout_seconds=gbif.request_timeout_seconds,
    )


def download_all(
    slices: Sequence[DownloadSlice],
    *,
    gbif: GbifConfig,
    output_dir: Path,
    transport: Transport | None,
    sleep: Callable[[float], None],
) -> tuple[DownloadResult, ...]:
    """Download each slice, or skip a zip that is already present.

    Requests run one at a time. After a request is submitted, the next
    submission waits ``pause_between_requests_seconds``. A skipped file
    does not count as a submission and does not open a connection.
    """
    results: list[DownloadResult] = []
    submitted = False
    for sl in slices:
        paths = artifact_paths(output_dir, sl)
        if paths.zip_path.is_file():
            if paths.manifest_path.is_file():
                paths.pending_path.unlink(missing_ok=True)
            results.append(
                DownloadResult(
                    zip_path=paths.zip_path,
                    manifest_path=paths.manifest_path,
                    skipped=True,
                    doi=None,
                    manifest_missing=not paths.manifest_path.is_file(),
                )
            )
            continue
        if transport is None:
            raise GbifError(
                "Missing environment variable(s): GBIF_USER, GBIF_PASSWORD. "
                "See .env.example."
            )
        if submitted and gbif.pause_between_requests_seconds > 0:
            sleep(gbif.pause_between_requests_seconds)
        results.append(
            _fetch_slice(sl, gbif=gbif, paths=paths, transport=transport, sleep=sleep)
        )
        submitted = True
    return tuple(results)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``python -m ingest.gbif``."""
    parser = argparse.ArgumentParser(
        description=(
            "Download GBIF occurrences. test is the one slice in "
            "ingest/gbif.yml. backfill is every region and taxon from the "
            "study start year through the latest full calendar year."
        )
    )
    parser.add_argument(
        "mode",
        choices=("test", "backfill"),
        help=(
            "test downloads one region, one taxon, and one year. "
            "backfill downloads the full study frame, one request at a time."
        ),
    )
    parser.add_argument(
        "--regions-config",
        type=Path,
        default=None,
        help="Study-frame YAML. Defaults to ingest/regions.yml.",
    )
    parser.add_argument(
        "--gbif-config",
        type=Path,
        default=None,
        help="GBIF client YAML. Defaults to ingest/gbif.yml.",
    )
    args = parser.parse_args(argv)
    try:
        study = load_config(args.regions_config)
        gbif = load_gbif_config(args.gbif_config)
        today = date.today()
        slices: Sequence[DownloadSlice]
        if args.mode == "test":
            slices = (plan_test(study, gbif, today),)
        else:
            slices = plan_backfill(study, today)
        output_dir = Path(gbif.output_dir)
        transport: Transport | None = None
        if any(not artifact_paths(output_dir, sl).zip_path.is_file() for sl in slices):
            user, password = gbif_credentials()
            transport = gbif_transport(gbif, user, password)
        results = download_all(
            slices,
            gbif=gbif,
            output_dir=output_dir,
            transport=transport,
            sleep=time.sleep,
        )
    except (ConfigError, GbifError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    for result in results:
        if result.skipped:
            print(f"skipped {result.zip_path.as_posix()}")
            if result.manifest_missing:
                print(
                    f"warning: {result.manifest_path.as_posix()} is missing. "
                    "The zip was left in place. Delete the zip to request "
                    "the download again.",
                    file=sys.stderr,
                )
        else:
            print(f"downloaded {result.zip_path.as_posix()} {result.doi}")
    return 0


class UrllibTransport:
    """GBIF HTTP calls. Basic auth is sent only to the API host."""

    def __init__(
        self,
        *,
        api_base_url: str,
        user: str,
        password: str,
        user_agent: str,
        timeout_seconds: int,
    ) -> None:
        self.api_base_url = api_base_url
        self.user = user
        self.password = password
        self.user_agent = user_agent
        self.timeout_seconds = timeout_seconds

    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
    ) -> tuple[int, str, bytes]:
        try:
            status, content_type, payload = self._send(
                method,
                url,
                body=body,
                accept="application/json",
                stream_to=None,
            )
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            content_type = exc.headers.get("Content-Type", "") if exc.headers else ""
            return exc.code, content_type, raw
        return status, content_type, payload

    def download(self, url: str, destination: Path) -> tuple[int, str]:
        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            status, _content_type, _payload = self._send(
                "GET",
                url,
                body=None,
                accept="*/*",
                stream_to=destination,
            )
        except urllib.error.HTTPError as exc:
            destination.unlink(missing_ok=True)
            raw = exc.read().decode("utf-8", "replace").strip().replace("\n", " ")
            return exc.code, raw[:300]
        except GbifError:
            destination.unlink(missing_ok=True)
            raise
        return status, ""

    def _send(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None,
        accept: str,
        stream_to: Path | None,
    ) -> tuple[int, str, bytes]:
        request = urllib.request.Request(url, data=body, method=method)
        for key, value in _outbound_headers(
            url,
            api_base_url=self.api_base_url,
            user=self.user,
            password=self.password,
            user_agent=self.user_agent,
            accept=accept,
            content_json=body is not None,
        ).items():
            request.add_header(key, value)
        handler = _StripAuthRedirect(self.api_base_url)
        opener = urllib.request.build_opener(handler)
        try:
            response = opener.open(request, timeout=self.timeout_seconds)
        except urllib.error.HTTPError:
            raise
        except urllib.error.URLError as exc:
            raise GbifError(f"Could not reach GBIF: {exc.reason}") from exc
        with response:
            content_type = response.headers.get("Content-Type", "")
            if stream_to is None:
                return response.status, content_type, response.read()
            expected = response.headers.get("Content-Length")
            written = 0
            with stream_to.open("wb") as handle:
                while True:
                    chunk = response.read(64 * 1024)
                    if not chunk:
                        break
                    handle.write(chunk)
                    written += len(chunk)
            if expected is not None and expected.isdigit() and int(expected) != written:
                raise GbifError(
                    f"Download stopped after {written} bytes; "
                    f"GBIF announced {expected}."
                )
            return response.status, content_type, b""


class _StripAuthRedirect(urllib.request.HTTPRedirectHandler):
    """Drop Basic auth when a redirect leaves the GBIF API host."""

    def __init__(self, api_base_url: str) -> None:
        super().__init__()
        self.api_base_url = api_base_url

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: object,
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> urllib.request.Request | None:
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is not None and not same_api_host(
            redirected.full_url, self.api_base_url
        ):
            redirected.remove_header("Authorization")
        return redirected


def _fetch_slice(
    sl: DownloadSlice,
    *,
    gbif: GbifConfig,
    paths: _Paths,
    transport: Transport,
    sleep: Callable[[float], None],
) -> DownloadResult:
    predicate = build_predicate(sl)
    key = _download_key(
        sl, gbif=gbif, paths=paths, predicate=predicate, transport=transport
    )
    payload = _poll(key, gbif=gbif, paths=paths, transport=transport, sleep=sleep)
    citation = _citation(key, gbif=gbif, transport=transport)
    datasets = _datasets(key, gbif=gbif, transport=transport)
    doi = _doi_text(payload.get("doi"), key)
    document = _manifest(
        sl,
        gbif=gbif,
        key=key,
        doi=doi,
        citation=citation,
        payload=payload,
        datasets=datasets,
        predicate=predicate,
    )
    partial = paths.zip_path.with_name(paths.zip_path.name + ".partial")
    try:
        _download_zip(payload, key, gbif=gbif, partial=partial, transport=transport)
        _require_zip(partial, key)
        _write_json(paths.manifest_path, document)
        os.replace(partial, paths.zip_path)
    finally:
        partial.unlink(missing_ok=True)
    paths.pending_path.unlink(missing_ok=True)
    return DownloadResult(
        zip_path=paths.zip_path,
        manifest_path=paths.manifest_path,
        skipped=False,
        doi=doi,
        manifest_missing=False,
    )


def _download_key(
    sl: DownloadSlice,
    *,
    gbif: GbifConfig,
    paths: _Paths,
    predicate: Mapping[str, object],
    transport: Transport,
) -> str:
    pending = _read_pending(paths.pending_path)
    if pending is not None:
        if (
            pending.get("predicate") != predicate
            or pending.get("format") != gbif.format
            or pending.get("region_slug") != sl.region.slug
            or pending.get("taxon_slug") != sl.species_group.slug
            or pending.get("year_start") != sl.year_start
            or pending.get("year_end") != sl.year_end
        ):
            raise GbifError(
                f"{paths.pending_path} records a different request. "
                "Delete it to submit a new download."
            )
        key = pending.get("download_key")
        if not isinstance(key, str):
            raise GbifError(
                f"{paths.pending_path} has no download_key. "
                "Delete it to submit a new download."
            )
        return _check_key(key)
    key = _submit(sl, gbif=gbif, transport=transport)
    _write_json(
        paths.pending_path,
        {
            "download_key": key,
            "format": gbif.format,
            "region_slug": sl.region.slug,
            "taxon_slug": sl.species_group.slug,
            "year_start": sl.year_start,
            "year_end": sl.year_end,
            "predicate": predicate,
        },
    )
    return key


def _submit(sl: DownloadSlice, *, gbif: GbifConfig, transport: Transport) -> str:
    url = _api_url(gbif.api_base_url, "occurrence/download/request")
    body = json.dumps(build_request(sl, gbif.format)).encode("utf-8")
    status, _content_type, payload = transport.open("POST", url, body=body)
    _raise_for_status(status, payload, what="the download request")
    return _parse_key(payload)


def _poll(
    key: str,
    *,
    gbif: GbifConfig,
    paths: _Paths,
    transport: Transport,
    sleep: Callable[[float], None],
) -> dict[str, object]:
    url = _api_url(gbif.api_base_url, f"occurrence/download/{_quote_key(key)}")
    delay = float(gbif.poll_initial_seconds)
    waited = 0
    while True:
        status_code, _content_type, payload = transport.open("GET", url)
        _raise_for_status(status_code, payload, what=f"download {key}")
        document = _json_object(payload, "download status")
        status = _status_name(document, key)
        if status == "SUCCEEDED":
            return document
        if status in _TERMINAL_FAILURE:
            paths.pending_path.unlink(missing_ok=True)
            raise GbifError(
                f"GBIF download {key} ended with status {status}. No file was saved."
            )
        if status not in _IN_PROGRESS:
            raise GbifError(
                f"GBIF download {key} returned status {status!r}, which this "
                "client does not handle. No file was saved."
            )
        if waited >= gbif.poll_timeout_seconds:
            raise GbifError(
                f"GBIF download {key} was still {status} after {waited} seconds. "
                "No file was saved. The download key is in the pending file, so "
                "the next run keeps waiting on this same request. Increase "
                "poll_timeout_seconds in ingest/gbif.yml to wait longer."
            )
        sleep(delay)
        waited += int(delay)
        delay = min(delay * gbif.poll_multiplier, float(gbif.poll_max_seconds))


def _citation(key: str, *, gbif: GbifConfig, transport: Transport) -> str:
    url = _api_url(gbif.api_base_url, f"occurrence/download/{_quote_key(key)}/citation")
    status, _content_type, payload = transport.open("GET", url)
    _raise_for_status(status, payload, what=f"the citation for download {key}")
    text = payload.decode("utf-8").strip()
    if text.startswith('"'):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            parsed = None
        if isinstance(parsed, str):
            text = parsed.strip()
    if text == "":
        raise GbifError(f"GBIF did not return a citation for download {key}.")
    return text


def _datasets(
    key: str,
    *,
    gbif: GbifConfig,
    transport: Transport,
) -> list[dict[str, object]]:
    found: list[dict[str, object]] = []
    offset = 0
    seen: set[int] = set()
    for _page in range(_MAX_DATASET_PAGES):
        if offset in seen:
            raise GbifError(f"GBIF repeated dataset page offset {offset} for {key}.")
        seen.add(offset)
        url = _api_url(
            gbif.api_base_url,
            f"occurrence/download/{_quote_key(key)}/datasets",
            {"limit": str(gbif.dataset_page_size), "offset": str(offset)},
        )
        status, _content_type, payload = transport.open("GET", url)
        _raise_for_status(status, payload, what=f"the dataset list for download {key}")
        page = _json_object(payload, "dataset list")
        results = page.get("results", [])
        if not isinstance(results, list):
            raise GbifError("GBIF dataset list was not a list.")
        records = [_dataset_record(item) for item in results]
        found.extend(records)
        if page.get("endOfRecords") is True or len(records) < gbif.dataset_page_size:
            found.sort(key=lambda item: str(item.get("dataset_key") or ""))
            return found
        offset += len(records)
    raise GbifError(f"GBIF dataset list for download {key} did not end.")


def _download_zip(
    payload: Mapping[str, object],
    key: str,
    *,
    gbif: GbifConfig,
    partial: Path,
    transport: Transport,
) -> None:
    link = payload.get("downloadLink")
    if isinstance(link, str) and same_api_host(link, gbif.api_base_url):
        url = link
    elif isinstance(link, str) and link.startswith("https://"):
        url = link
    else:
        url = _api_url(
            gbif.api_base_url,
            f"occurrence/download/request/{_quote_key(key)}.zip",
        )
    partial.parent.mkdir(parents=True, exist_ok=True)
    status, excerpt = transport.download(url, partial)
    if status != 200:
        partial.unlink(missing_ok=True)
        if status in (401, 403):
            raise GbifError(
                "GBIF rejected GBIF_USER or GBIF_PASSWORD "
                f"(HTTP {status}). See .env.example."
            )
        if status == 429:
            raise GbifError(
                "GBIF returned HTTP 429 (too many requests). Wait, then run "
                "the command again. A zip that was already saved is skipped."
            )
        detail = f" {excerpt}" if excerpt else ""
        raise GbifError(f"GBIF returned HTTP {status} for the zip of {key}.{detail}")


def _manifest(
    sl: DownloadSlice,
    *,
    gbif: GbifConfig,
    key: str,
    doi: str,
    citation: str,
    payload: Mapping[str, object],
    datasets: list[dict[str, object]],
    predicate: Mapping[str, object],
) -> dict[str, object]:
    group = sl.species_group
    return {
        "region_slug": sl.region.slug,
        "region_name": sl.region.name,
        "taxon_slug": group.slug,
        "taxon_name": group.name,
        "taxon_rank": group.rank,
        "scientific_name": group.scientific_name,
        "gbif_taxon_key": group.gbif_taxon_key,
        "year_start": sl.year_start,
        "year_end": sl.year_end,
        "format": gbif.format,
        "download_key": key,
        "doi": doi,
        "doi_url": f"https://doi.org/{doi}",
        "citation": citation,
        "download_license": payload.get("license"),
        "status": "SUCCEEDED",
        "total_records": payload.get("totalRecords"),
        "size_bytes": payload.get("size"),
        "number_datasets": payload.get("numberDatasets"),
        "created": payload.get("created"),
        "modified": payload.get("modified"),
        "download_link": payload.get("downloadLink"),
        "datasets": datasets,
        "predicate": predicate,
    }


def _dataset_record(item: object) -> dict[str, object]:
    if not isinstance(item, dict):
        raise GbifError("GBIF dataset list contained an entry that was not an object.")
    return {
        "dataset_key": item.get("datasetKey"),
        "title": item.get("datasetTitle"),
        "doi": item.get("datasetDOI"),
        "citation": item.get("datasetCitation"),
        "records": item.get("numberRecords"),
        "publishing_country": item.get("publishingCountryCode"),
    }


def _doi_text(value: object, key: str) -> str:
    text = ""
    if isinstance(value, str):
        text = value.strip()
    elif isinstance(value, dict):
        prefix = value.get("prefix")
        suffix = value.get("suffix")
        if isinstance(prefix, str) and isinstance(suffix, str):
            text = f"{prefix}/{suffix}".strip()
    if text.startswith("https://doi.org/"):
        text = text[len("https://doi.org/") :]
    if text == "" or any(char.isspace() for char in text) or "/" not in text:
        raise GbifError(
            f"GBIF download {key} succeeded but did not include a DOI, "
            "so no file was saved."
        )
    return text


def _require_zip(path: Path, key: str) -> None:
    with path.open("rb") as handle:
        magic = handle.read(2)
    if magic != b"PK":
        raise GbifError(
            f"GBIF download {key} was not a zip archive. No file was saved."
        )


def _equals(key: str, value: str) -> dict[str, str]:
    return {"type": "equals", "key": key, "value": value}


def _equals_range(predicate_type: str, key: str, year: int) -> dict[str, str]:
    return {"type": predicate_type, "key": key, "value": str(year)}


def _by_slug(items: Sequence[_S], slug: str, kind: str) -> _S:
    for item in items:
        if item.slug == slug:
            return item
    raise ConfigError(f"No {kind} with slug {slug!r}.")


def _outbound_headers(
    url: str,
    *,
    api_base_url: str,
    user: str,
    password: str,
    user_agent: str,
    accept: str,
    content_json: bool,
) -> dict[str, str]:
    headers = {"User-Agent": user_agent, "Accept": accept}
    if content_json:
        headers["Content-Type"] = "application/json"
    if same_api_host(url, api_base_url):
        token = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        headers["Authorization"] = f"Basic {token}"
    return headers


def _api_url(base: str, path: str, query: Mapping[str, str] | None = None) -> str:
    url = base.rstrip("/") + "/" + path.lstrip("/")
    if query:
        url += "?" + urllib.parse.urlencode(query)
    return url


def _quote_key(key: str) -> str:
    return urllib.parse.quote(key, safe="-")


def _parse_key(payload: bytes) -> str:
    text = payload.decode("utf-8").strip()
    if text.startswith('"') or text.startswith("{"):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise GbifError("GBIF did not return a download key.") from exc
        if isinstance(parsed, str):
            text = parsed.strip()
        elif isinstance(parsed, dict) and isinstance(parsed.get("key"), str):
            text = parsed["key"].strip()
        else:
            raise GbifError("GBIF did not return a download key.")
    return _check_key(text)


def _check_key(key: str) -> str:
    if not key or any(char.isspace() for char in key) or "/" in key:
        raise GbifError("GBIF returned a download key this client will not store.")
    allowed = set("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-")
    if any(char not in allowed for char in key) or "-" not in key:
        raise GbifError("GBIF returned a download key this client will not store.")
    return key


def _status_name(payload: Mapping[str, object], key: str) -> str:
    status = payload.get("status")
    if not isinstance(status, str) or status.strip() == "":
        raise GbifError(f"GBIF download {key} did not include a status.")
    return status


def _json_object(payload: bytes, label: str) -> dict[str, object]:
    try:
        parsed = json.loads(payload.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise GbifError(f"GBIF returned a {label} response that was not JSON.") from exc
    if not isinstance(parsed, dict):
        raise GbifError(f"GBIF returned a {label} response that was not a JSON object.")
    return parsed


def _raise_for_status(status: int, payload: bytes, *, what: str) -> None:
    if status in (200, 201):
        return
    if status in (401, 403):
        raise GbifError(
            "GBIF rejected GBIF_USER or GBIF_PASSWORD "
            f"(HTTP {status}). See .env.example."
        )
    if status == 429:
        raise GbifError(
            "GBIF returned HTTP 429 (too many requests). Wait, then run the "
            "command again. A zip that was already saved is skipped."
        )
    excerpt = payload.decode("utf-8", "replace").strip().replace("\n", " ")[:300]
    detail = f" {excerpt}" if excerpt else ""
    raise GbifError(f"GBIF returned HTTP {status} for {what}.{detail}")


def _read_pending(path: Path) -> dict[str, object] | None:
    if not path.is_file():
        return None
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise GbifError(
            f"{path} is not valid JSON. Delete it to submit a new download."
        ) from exc
    if not isinstance(parsed, dict):
        raise GbifError(
            f"{path} is not a JSON object. Delete it to submit a new download."
        )
    return parsed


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
        # replace() removes the partial. A failed write should not leave it either.
        partial.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())
