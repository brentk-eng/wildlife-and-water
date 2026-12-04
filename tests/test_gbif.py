"""Tests for the GBIF download client. HTTP is mocked."""

import json
import urllib.parse
import urllib.request
from datetime import date
from pathlib import Path

import pytest

from ingest.config import ConfigError, GbifConfig, load_config, load_gbif_config
from ingest.gbif import (
    DownloadResult,
    DownloadSlice,
    GbifError,
    _StripAuthRedirect,
    artifact_paths,
    build_predicate,
    build_request,
    download_all,
    gbif_credentials,
    main,
    plan_backfill,
    plan_test,
    same_api_host,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DOWNLOAD_KEY = "0065432-202612041200000"
DOI = "10.15468/dl.abcde"
CITATION = "GBIF.org (4 December 2026) GBIF Occurrence Download https://doi.org/10.15468/dl.abcde"
TODAY = date(2026, 12, 4)


@pytest.fixture(autouse=True)
def _no_gbif_network(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("GBIF_USER", "GBIF_PASSWORD", "GBIF_EMAIL"):
        monkeypatch.delenv(name, raising=False)

    def forbid(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("GBIF transport was constructed")

    monkeypatch.setattr("ingest.gbif.gbif_transport", forbid)


class ScriptedTransport:
    """Returns a fixed download conversation. No socket is opened."""

    def __init__(
        self,
        statuses: list[str],
        *,
        download_failures: int = 0,
        post_status: int = 201,
        post_body: bytes = b"",
    ) -> None:
        self.statuses = list(statuses)
        self.download_failures = download_failures
        self.post_status = post_status
        self.post_body = post_body
        self.posts = 0
        self.downloads = 0
        self.bodies: list[bytes] = []

    def open(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
    ) -> tuple[int, str, bytes]:
        parsed = urllib.parse.urlsplit(url)
        if method == "POST" and parsed.path.endswith("/occurrence/download/request"):
            self.posts += 1
            if body is not None:
                self.bodies.append(body)
            if self.post_status != 201:
                return self.post_status, "text/plain", self.post_body
            return 201, "application/json", f'"{DOWNLOAD_KEY}"'.encode()
        if parsed.path.endswith("/citation"):
            return 200, "text/plain", (CITATION + "\n").encode()
        if parsed.path.endswith("/datasets"):
            return 200, "application/json", _dataset_page(parsed.query)
        if "/occurrence/download/" in parsed.path:
            if not self.statuses:
                raise AssertionError(f"no status left for {url}")
            status = self.statuses.pop(0)
            return 200, "application/json", json.dumps(_status_body(status)).encode()
        raise AssertionError(f"unexpected {method} {url}")

    def download(self, url: str, destination: Path) -> tuple[int, str]:
        self.downloads += 1
        if self.download_failures > 0:
            self.download_failures -= 1
            return 503, "unavailable"
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(b"PK\x03\x04fake-zip")
        return 200, ""


def _status_body(status: str) -> dict[str, object]:
    body: dict[str, object] = {
        "key": DOWNLOAD_KEY,
        "status": status,
        "downloadLink": (
            f"https://api.gbif.org/v1/occurrence/download/request/{DOWNLOAD_KEY}.zip"
        ),
        "created": "2026-12-04T12:00:00.000+00:00",
        "modified": "2026-12-04T12:05:00.000+00:00",
    }
    if status == "SUCCEEDED":
        body["doi"] = DOI
        body["license"] = "http://creativecommons.org/licenses/by/4.0/legalcode"
        body["size"] = 128
        body["totalRecords"] = 33
        body["numberDatasets"] = 2
    return body


def _dataset_page(query: str) -> bytes:
    offset = int(urllib.parse.parse_qs(query).get("offset", ["0"])[0])
    if offset == 0:
        results = [_dataset("m-second", 10)]
        end = False
    elif offset == 1:
        results = [_dataset("a-first", 23)]
        end = True
    else:
        raise AssertionError(f"unexpected dataset offset {offset}")
    return json.dumps(
        {
            "offset": offset,
            "limit": 1,
            "endOfRecords": end,
            "count": 2,
            "results": results,
        }
    ).encode()


def _dataset(key: str, records: int) -> dict[str, object]:
    return {
        "datasetKey": key,
        "datasetTitle": f"Title {key}",
        "datasetDOI": f"10.15468/{key}",
        "datasetCitation": f"Citation {key}.",
        "numberRecords": records,
        "publishingCountryCode": "BW",
    }


def _settings(**overrides: object) -> GbifConfig:
    values: dict[str, object] = {
        "api_base_url": "https://api.gbif.org/v1",
        "format": "SIMPLE_CSV",
        "output_dir": "data/gbif",
        "user_agent": "wildlife-and-water-test",
        "poll_initial_seconds": 2,
        "poll_max_seconds": 8,
        "poll_multiplier": 2,
        "poll_timeout_seconds": 30,
        "pause_between_requests_seconds": 0,
        "dataset_page_size": 1,
        "request_timeout_seconds": 5,
        "test_region": "southern-african-wetlands",
        "test_taxon": "anura",
        "test_year": 2023,
    }
    values.update(overrides)
    return GbifConfig(**values)  # type: ignore[arg-type]


def _slice(
    *,
    region: str = "southern-african-wetlands",
    taxon: str = "anura",
    year_start: int = 2023,
    year_end: int = 2023,
) -> DownloadSlice:
    study = load_config()
    return DownloadSlice(
        region=next(item for item in study.regions if item.slug == region),
        species_group=next(item for item in study.species_groups if item.slug == taxon),
        year_start=year_start,
        year_end=year_end,
    )


def _run(
    tmp_path: Path,
    transport: ScriptedTransport,
    slices: list[DownloadSlice],
    *,
    sleep: list[float] | None = None,
    **overrides: object,
) -> tuple[DownloadResult, ...]:
    slept = sleep if sleep is not None else []
    return download_all(
        slices,
        gbif=_settings(**overrides),
        output_dir=tmp_path,
        transport=transport,
        sleep=slept.append,
    )


def test_shipped_gbif_config_is_the_okavango_anura_slice() -> None:
    config = load_gbif_config()

    assert config.api_base_url == "https://api.gbif.org/v1"
    assert config.format == "SIMPLE_CSV"
    assert config.output_dir == "data/gbif"
    assert config.test_region == "southern-african-wetlands"
    assert config.test_taxon == "anura"
    assert config.test_year == 2023
    assert config.poll_initial_seconds == 5
    assert config.poll_multiplier == 2
    assert config.poll_max_seconds == 60
    assert config.pause_between_requests_seconds == 10
    assert config.poll_max_seconds >= config.poll_initial_seconds


def test_env_example_names_gbif_variables_and_has_no_email_or_values() -> None:
    lines = (REPO_ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    assignments = {
        line.split("=", 1)[0]: line.split("=", 1)[1]
        for line in lines
        if line.startswith("GBIF_") and "=" in line
    }

    assert assignments == {"GBIF_USER": "", "GBIF_PASSWORD": ""}


def test_data_directory_is_gitignored() -> None:
    text = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "\ndata/\n" in f"\n{text}"


def test_predicate_uses_the_configured_box_taxon_and_year() -> None:
    study = load_config()
    gbif = load_gbif_config()
    sl = plan_test(study, gbif, TODAY)

    predicate = build_predicate(sl)
    request = build_request(sl, gbif.format)

    assert sl.region.name == "Southern African wetlands"
    assert sl.species_group.gbif_taxon_key == 952
    assert (sl.year_start, sl.year_end) == (2023, 2023)
    assert predicate == {
        "type": "and",
        "predicates": [
            {"type": "equals", "key": "TAXON_KEY", "value": "952"},
            {
                "type": "within",
                "geometry": (
                    "POLYGON((21.75 -20.75, 25.2 -20.75, 25.2 -17.7, "
                    "21.75 -17.7, 21.75 -20.75))"
                ),
            },
            {"type": "greaterThanOrEquals", "key": "YEAR", "value": "2023"},
            {"type": "lessThanOrEquals", "key": "YEAR", "value": "2023"},
            {"type": "equals", "key": "HAS_COORDINATE", "value": "true"},
            {"type": "equals", "key": "HAS_GEOSPATIAL_ISSUE", "value": "false"},
        ],
    }
    assert request["sendNotification"] is False
    assert request["format"] == "SIMPLE_CSV"
    assert "notificationAddresses" not in request
    assert "checklistKey" not in request
    assert "checklistKey" not in json.dumps(request)


def test_backfill_is_one_request_per_region_and_taxon() -> None:
    slices = plan_backfill(load_config(), TODAY)

    assert len(slices) == 12
    assert [(item.region.slug, item.species_group.slug) for item in slices[:2]] == [
        ("amazon-basin", "anura"),
        ("amazon-basin", "anatidae"),
    ]
    assert {(item.year_start, item.year_end) for item in slices} == {(2015, 2025)}
    assert slices[-1].region.slug == "lower-mekong"
    assert slices[-1].species_group.gbif_taxon_key == 2986


def test_unknown_test_region_fails_before_a_request() -> None:
    gbif = load_gbif_config()
    broken = GbifConfig(
        api_base_url=gbif.api_base_url,
        format=gbif.format,
        output_dir=gbif.output_dir,
        user_agent=gbif.user_agent,
        poll_initial_seconds=gbif.poll_initial_seconds,
        poll_max_seconds=gbif.poll_max_seconds,
        poll_multiplier=gbif.poll_multiplier,
        poll_timeout_seconds=gbif.poll_timeout_seconds,
        pause_between_requests_seconds=gbif.pause_between_requests_seconds,
        dataset_page_size=gbif.dataset_page_size,
        request_timeout_seconds=gbif.request_timeout_seconds,
        test_region="no-such-region",
        test_taxon=gbif.test_taxon,
        test_year=gbif.test_year,
    )

    with pytest.raises(ConfigError, match="No region with slug 'no-such-region'"):
        plan_test(load_config(), broken, TODAY)


def test_gbif_config_rejects_an_absolute_output_dir_and_a_bad_format(
    tmp_path: Path,
) -> None:
    path = tmp_path / "gbif.yml"
    path.write_text(
        "api_base_url: https://api.gbif.org/v1\n"
        "format: simple csv\n"
        "output_dir: /tmp/gbif\n"
        "user_agent: test\n"
        "poll_initial_seconds: 5\n"
        "poll_max_seconds: 60\n"
        "poll_multiplier: 2\n"
        "poll_timeout_seconds: 30\n"
        "pause_between_requests_seconds: 0\n"
        "dataset_page_size: 100\n"
        "request_timeout_seconds: 30\n"
        "test_region: southern-african-wetlands\n"
        "test_taxon: anura\n"
        "test_year: 2023\n",
        encoding="utf-8",
    )

    with pytest.raises(ConfigError, match="format"):
        load_gbif_config(path)

    text = path.read_text(encoding="utf-8").replace(
        "format: simple csv\n", "format: SIMPLE_CSV\n"
    )
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigError, match="output_dir"):
        load_gbif_config(path)


def test_polling_succeeded_writes_the_manifest_doi_and_a_second_run_skips(
    tmp_path: Path,
) -> None:
    sl = _slice()
    transport = ScriptedTransport(["PREPARING", "RUNNING", "SUCCEEDED"])
    slept: list[float] = []

    first = _run(tmp_path, transport, [sl], sleep=slept)
    paths = artifact_paths(tmp_path, sl)
    manifest = json.loads(paths.manifest_path.read_text(encoding="utf-8"))

    assert slept == [2, 4]
    assert transport.posts == 1
    assert transport.downloads == 1
    assert first == (
        DownloadResult(
            zip_path=paths.zip_path,
            manifest_path=paths.manifest_path,
            skipped=False,
            doi=DOI,
            manifest_missing=False,
        ),
    )
    assert paths.zip_path.read_bytes() == b"PK\x03\x04fake-zip"
    assert manifest["doi"] == DOI
    assert manifest["doi_url"] == f"https://doi.org/{DOI}"
    assert manifest["citation"] == CITATION
    assert manifest["download_key"] == DOWNLOAD_KEY
    assert manifest["gbif_taxon_key"] == 952
    assert manifest["predicate"] == build_predicate(sl)
    assert [item["dataset_key"] for item in manifest["datasets"]] == [
        "a-first",
        "m-second",
    ]
    assert manifest["datasets"][0]["doi"] == "10.15468/a-first"
    assert manifest["datasets"][0]["citation"] == "Citation a-first."
    posted = json.loads(transport.bodies[0])
    assert posted["sendNotification"] is False
    assert "notificationAddresses" not in posted
    names = sorted(path.name for path in paths.zip_path.parent.iterdir())
    assert names == ["2023-2023.manifest.json", "2023-2023.zip"]

    second = _run(tmp_path, transport, [sl])

    assert second[0].skipped is True
    assert transport.posts == 1
    assert transport.downloads == 1
    assert paths.zip_path.read_bytes() == b"PK\x03\x04fake-zip"


def test_failed_status_saves_nothing(tmp_path: Path) -> None:
    sl = _slice()
    transport = ScriptedTransport(["PREPARING", "FAILED"])
    slept: list[float] = []

    with pytest.raises(
        GbifError, match=f"download {DOWNLOAD_KEY} ended with status FAILED"
    ):
        _run(tmp_path, transport, [sl], sleep=slept)

    paths = artifact_paths(tmp_path, sl)
    assert slept == [2]
    assert transport.downloads == 0
    assert not paths.zip_path.exists()
    assert not paths.manifest_path.exists()
    assert not paths.pending_path.exists()


def test_preparing_timeout_keeps_the_pending_key(tmp_path: Path) -> None:
    sl = _slice()
    transport = ScriptedTransport(["PREPARING", "PREPARING", "PREPARING"])

    with pytest.raises(GbifError, match="still PREPARING"):
        _run(
            tmp_path,
            transport,
            [sl],
            poll_initial_seconds=2,
            poll_max_seconds=2,
            poll_timeout_seconds=2,
        )

    pending = json.loads(
        artifact_paths(tmp_path, sl).pending_path.read_text(encoding="utf-8")
    )
    assert pending["download_key"] == DOWNLOAD_KEY
    assert transport.posts == 1
    assert not artifact_paths(tmp_path, sl).zip_path.exists()


def test_a_failed_transfer_resumes_the_same_key(tmp_path: Path) -> None:
    sl = _slice()
    transport = ScriptedTransport(
        ["SUCCEEDED", "SUCCEEDED"],
        download_failures=1,
    )

    with pytest.raises(GbifError, match="HTTP 503"):
        _run(tmp_path, transport, [sl])

    paths = artifact_paths(tmp_path, sl)
    assert transport.posts == 1
    assert paths.pending_path.is_file()
    assert not paths.zip_path.exists()

    results = _run(tmp_path, transport, [sl])

    assert transport.posts == 1
    assert results[0].doi == DOI
    assert results[0].skipped is False
    assert not paths.pending_path.exists()
    manifest = json.loads(paths.manifest_path.read_text(encoding="utf-8"))
    assert manifest["doi"] == DOI


def test_skip_if_the_zip_already_exists(tmp_path: Path) -> None:
    sl = _slice()
    paths = artifact_paths(tmp_path, sl)
    paths.zip_path.parent.mkdir(parents=True)
    paths.zip_path.write_bytes(b"PK\x03\x04already")

    class Boom:
        def open(self, *_args: object, **_kwargs: object) -> tuple[int, str, bytes]:
            raise AssertionError("HTTP was called")

        def download(self, *_args: object, **_kwargs: object) -> tuple[int, str]:
            raise AssertionError("HTTP was called")

    results = download_all(
        [sl],
        gbif=_settings(),
        output_dir=tmp_path,
        transport=Boom(),
        sleep=lambda _seconds: None,
    )

    assert results[0].skipped is True
    assert results[0].manifest_missing is True
    assert paths.zip_path.read_bytes() == b"PK\x03\x04already"


def test_backfill_pauses_between_submissions_and_not_before_the_first(
    tmp_path: Path,
) -> None:
    slices = [_slice(taxon="anura"), _slice(taxon="anatidae")]
    transport = ScriptedTransport(["SUCCEEDED", "SUCCEEDED"])
    slept: list[float] = []

    _run(tmp_path, transport, slices, sleep=slept, pause_between_requests_seconds=3)

    assert transport.posts == 2
    assert slept == [3]
    assert artifact_paths(tmp_path, slices[0]).zip_path.is_file()
    assert artifact_paths(tmp_path, slices[1]).zip_path.is_file()


def test_rejected_password_does_not_echo_the_response_body(tmp_path: Path) -> None:
    transport = ScriptedTransport(
        [],
        post_status=401,
        post_body=b"secret-value",
    )

    with pytest.raises(
        GbifError, match=r"GBIF_USER or GBIF_PASSWORD \(HTTP 401\)"
    ) as exc:
        _run(tmp_path, transport, [_slice()])

    assert "secret-value" not in str(exc.value)
    assert not artifact_paths(tmp_path, _slice()).pending_path.exists()


def test_missing_credentials_name_the_variables() -> None:
    with pytest.raises(
        GbifError,
        match=r"^Missing environment variable\(s\): GBIF_USER, GBIF_PASSWORD\. See",
    ):
        gbif_credentials({})

    with pytest.raises(
        GbifError,
        match=r"^Missing environment variable\(s\): GBIF_PASSWORD\. See",
    ) as exc:
        gbif_credentials({"GBIF_USER": "gbif-user", "GBIF_PASSWORD": "   "})

    assert "gbif-user" not in str(exc.value)


def test_main_missing_env_does_not_open_a_connection(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["test"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert (
        "error: Missing environment variable(s): GBIF_USER, GBIF_PASSWORD. "
        "See .env.example."
    ) in captured.err


def test_main_test_mode_prints_the_doi_and_not_the_password(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("GBIF_USER", "gbif-user")
    monkeypatch.setenv("GBIF_PASSWORD", "secret-value")
    monkeypatch.setattr(
        "ingest.gbif.gbif_transport", lambda *_args, **_kwargs: object()
    )

    def fake(
        slices: list[DownloadSlice], **_kwargs: object
    ) -> tuple[DownloadResult, ...]:
        assert len(slices) == 1
        assert slices[0].region.slug == "southern-african-wetlands"
        assert slices[0].species_group.gbif_taxon_key == 952
        assert (slices[0].year_start, slices[0].year_end) == (2023, 2023)
        paths = artifact_paths(Path("data/gbif"), slices[0])
        return (
            DownloadResult(
                zip_path=paths.zip_path,
                manifest_path=paths.manifest_path,
                skipped=False,
                doi=DOI,
                manifest_missing=False,
            ),
        )

    monkeypatch.setattr("ingest.gbif.download_all", fake)

    assert main(["test"]) == 0

    captured = capsys.readouterr()
    assert captured.err == ""
    assert captured.out == (
        f"downloaded data/gbif/southern-african-wetlands/anura/2023-2023.zip {DOI}\n"
    )
    assert "secret-value" not in captured.out
    assert "gbif-user" not in captured.out


def test_main_backfill_plans_twelve_slices(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("GBIF_USER", "gbif-user")
    monkeypatch.setenv("GBIF_PASSWORD", "secret-value")
    monkeypatch.setattr(
        "ingest.gbif.gbif_transport", lambda *_args, **_kwargs: object()
    )
    seen: dict[str, object] = {}

    def fake(
        slices: list[DownloadSlice], **_kwargs: object
    ) -> tuple[DownloadResult, ...]:
        seen["years"] = {(item.year_start, item.year_end) for item in slices}
        seen["count"] = len(slices)
        return tuple(
            DownloadResult(
                zip_path=Path(f"data/gbif/{index}.zip"),
                manifest_path=Path(f"data/gbif/{index}.manifest.json"),
                skipped=True,
                doi=None,
                manifest_missing=False,
            )
            for index, _item in enumerate(slices)
        )

    monkeypatch.setattr("ingest.gbif.download_all", fake)

    assert main(["backfill"]) == 0

    captured = capsys.readouterr()
    assert seen["count"] == 12
    assert seen["years"] == {(2015, date.today().year - 1)}
    assert captured.out.count("skipped ") == 12
    assert "secret-value" not in captured.out
    assert "secret-value" not in captured.err


def test_succeeded_without_a_doi_saves_nothing(tmp_path: Path) -> None:
    class NoDoi(ScriptedTransport):
        def open(
            self,
            method: str,
            url: str,
            *,
            body: bytes | None = None,
        ) -> tuple[int, str, bytes]:
            status, content_type, payload = super().open(method, url, body=body)
            if payload.startswith(b"{") and b"SUCCEEDED" in payload:
                document = json.loads(payload)
                document["doi"] = None
                payload = json.dumps(document).encode()
            return status, content_type, payload

    sl = _slice()
    with pytest.raises(GbifError, match="did not include a DOI"):
        _run(tmp_path, NoDoi(["SUCCEEDED"]), [sl])

    paths = artifact_paths(tmp_path, sl)
    assert not paths.zip_path.exists()
    assert not paths.manifest_path.exists()
    assert paths.pending_path.is_file()


def test_redirect_to_another_host_drops_basic_auth() -> None:
    handler = _StripAuthRedirect("https://api.gbif.org/v1")
    request = urllib.request.Request(
        "https://api.gbif.org/v1/occurrence/download/request/abc.zip",
        method="GET",
    )
    request.add_header("Authorization", "Basic dGVzdDpzZWNyZXQ=")

    off_host = handler.redirect_request(
        request,
        None,
        302,
        "Found",
        {},
        "https://storage.example/file.zip",
    )
    same_host = handler.redirect_request(
        request,
        None,
        302,
        "Found",
        {},
        "https://api.gbif.org/v1/occurrence/download/request/abc.zip",
    )

    assert off_host is not None
    assert off_host.get_header("Authorization") is None
    assert same_host is not None
    assert same_host.get_header("Authorization") == "Basic dGVzdDpzZWNyZXQ="


def test_authorization_stays_on_the_api_host() -> None:
    base = "https://api.gbif.org/v1"
    assert same_api_host(f"{base}/occurrence/download/request", base) is True
    assert same_api_host("https://storage.gbif.org/occurrence/file.zip", base) is False
    assert (
        same_api_host("http://api.gbif.org/v1/occurrence/download/request", base)
        is False
    )
