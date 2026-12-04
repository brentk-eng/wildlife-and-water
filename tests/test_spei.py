"""Tests for the SPEI extract. HTTP is mocked. The NetCDF is synthetic."""

import csv
from dataclasses import replace
from pathlib import Path

import numpy as np
import pytest
import xarray as xr

from ingest.config import ConfigError, load_config, load_spei_config
from ingest.spei import (
    ExtractResult,
    RunResult,
    ScaleJob,
    SpeiError,
    UrllibTransport,
    _is_missing,
    artifact_path,
    build_url,
    extract_all,
    main,
    nearest_cell,
    plan_backfill,
    plan_test,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
FILL = np.float32(1.0e30)


@pytest.fixture(autouse=True)
def _no_spei_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbid(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("SPEI transport was used")

    monkeypatch.setattr("ingest.spei.urllib.request.urlopen", forbid)


class ChunkStream:
    """A body that returns a few bytes at a time. No socket is opened."""

    def __init__(self, payload: bytes) -> None:
        self.payload = payload
        self.offset = 0
        self.reads: list[int] = []

    def read(self, size: int = -1) -> bytes:
        self.reads.append(size)
        if self.offset >= len(self.payload):
            return b""
        take = len(self.payload) - self.offset if size is None or size < 0 else size
        start = self.offset
        self.offset = min(len(self.payload), start + take)
        return self.payload[start : self.offset]

    def close(self) -> None:
        return None


class ScriptedTransport:
    def __init__(self, responses: list[tuple[int, bytes]]) -> None:
        self.responses = list(responses)
        self.urls: list[str] = []
        self.streams: list[ChunkStream] = []

    def open(self, url: str) -> tuple[int, dict[str, str], ChunkStream]:
        self.urls.append(url)
        if not self.responses:
            raise AssertionError(f"no response left for {url}")
        status, payload = self.responses.pop(0)
        stream = ChunkStream(payload)
        self.streams.append(stream)
        return status, {}, stream


class Boom:
    def open(self, url: str) -> tuple[int, dict[str, str], ChunkStream]:
        raise AssertionError(f"HTTP was called for {url}")


def _settings(**overrides: object):
    values: dict[str, object] = {
        "pause_between_downloads_seconds": 0,
        "retry_max_attempts": 1,
        "retry_initial_seconds": 1,
        "retry_max_seconds": 1,
    }
    values.update(overrides)
    return replace(load_spei_config(), **values)  # type: ignore[arg-type]


def _region(slug: str):
    return next(item for item in load_config().regions if item.slug == slug)


def _job(*slugs: str, scale: int = 3) -> ScaleJob:
    if not slugs:
        slugs = ("southern-african-wetlands",)
    return ScaleJob(scale=scale, regions=tuple(_region(slug) for slug in slugs))


def _cube(
    path: Path,
    *,
    lats: list[float],
    lons: list[float],
    months: list[str],
    values: list[list[list[float]]],
    version: str = "2.11.0",
) -> None:
    """Write a small NetCDF4 file in the SPEIbase dimension order."""
    cube = np.array(values, dtype=np.float32)
    data = np.transpose(cube, (2, 1, 0))
    # Day 16 sits inside the month, the same shape as the CRU time axis.
    # xarray writes it as CF days and the reader decodes it back.
    times = np.array([f"{month}-16" for month in months], dtype="datetime64[D]")
    dataset = xr.Dataset(
        {"spei": (("lon", "lat", "time"), data)},
        coords={
            "lon": ("lon", np.asarray(lons, dtype=np.float64)),
            "lat": ("lat", np.asarray(lats, dtype=np.float64)),
            "time": ("time", times),
        },
        attrs={"version": version},
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    dataset.to_netcdf(
        path,
        engine="h5netcdf",
        encoding={"spei": {"dtype": "float32", "_FillValue": FILL}},
    )


def _okavango_bytes(tmp_path: Path, *, version: str = "2.11.0") -> bytes:
    """A cube whose nearest cell to the Okavango centroid is known.

    The centroid is -19.28, 22.90. The nearest centres are -19.25 and
    22.75. A neighbour is filled with 9 so the wrong cell fails the test.
    """
    path = tmp_path / "source.nc"
    months = ["2014-12", "2015-01", "2015-02", "2015-03", "2015-04", "2015-05"]
    lat_index = 1
    lon_index = 1
    series = [-9.0, 0.25, float(FILL), 0.0, -1.5, float("nan")]
    values = [[[0.0, 0.0, 0.0], [9.0, 9.0, 9.0], [0.0, 0.0, 0.0]] for _month in months]
    for offset, sample in enumerate(series):
        values[offset][lat_index][lon_index] = sample
    _cube(
        path,
        lats=[-19.75, -19.25, -18.75],
        lons=[22.25, 22.75, 23.25],
        months=months,
        values=values,
        version=version,
    )
    return path.read_bytes()


def _two_region_bytes(tmp_path: Path) -> bytes:
    """Okavango and the Mediterranean centroid, one month each."""
    path = tmp_path / "two.nc"
    # Mediterranean centroid 36.97, -6.39 -> 36.75, -6.25.
    # Okavango centroid -19.28, 22.90 -> -19.25, 22.75.
    lats = [-19.25, 36.75]
    lons = [-6.25, 22.75]
    values = [[[0.0, 0.25], [1.25, 0.0]]]
    _cube(path, lats=lats, lons=lons, months=["2015-01"], values=values)
    return path.read_bytes()


def _run(
    tmp_path: Path,
    transport: ScriptedTransport | Boom,
    jobs: list[ScaleJob],
    *,
    force: bool = False,
    chunk_bytes: int = 1024 * 1024,
    study=None,
    **overrides: object,
):
    slept: list[float] = []
    result = extract_all(
        jobs,
        study=load_config() if study is None else study,
        settings=_settings(**overrides),
        output_dir=tmp_path / "out",
        transport=transport,
        sleep=slept.append,
        force=force,
        scratch_dir=tmp_path / "scratch",
        chunk_bytes=chunk_bytes,
    )
    return result, slept


def _csv(path: Path) -> list[list[str]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.reader(handle))


def _finished(path: Path, body: str | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if body is None:
        body = "region,month,scale,spei\nsouthern-african-wetlands,2015-01,3,1.0000\n"
    path.write_text(body, encoding="utf-8")


def test_shipped_spei_config_is_speibase_v2_11() -> None:
    settings = load_spei_config()

    assert settings.version == "2.11"
    assert (
        settings.url_template
        == "https://spei.csic.es/spei_database_2_11/nc/spei{scale}.nc"
    )
    assert settings.scales == (3, 12)
    assert settings.scale_width == 2
    assert settings.variable == "spei"
    assert settings.output_dir == "data/spei"
    assert settings.decimals == 4
    assert settings.test_region == "southern-african-wetlands"
    assert settings.test_scale == 3
    assert build_url(3, settings).endswith("/spei03.nc")
    assert build_url(12, settings).endswith("/spei12.nc")


def test_spei_config_rejects_a_bad_url_and_a_bad_scale(tmp_path: Path) -> None:
    source = (REPO_ROOT / "ingest" / "spei.yml").read_text(encoding="utf-8")
    path = tmp_path / "spei.yml"

    path.write_text(source.replace("https://", "http://"), encoding="utf-8")
    with pytest.raises(ConfigError, match="url_template"):
        load_spei_config(path)

    path.write_text(
        source.replace("spei{scale}.nc", "spei.nc"),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="url_template"):
        load_spei_config(path)

    path.write_text(
        source.replace("output_dir: data/spei", "output_dir: /tmp/spei"),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="output_dir"):
        load_spei_config(path)

    path.write_text(source.replace("  - 12\n", "  - 12\n  - 12\n"), encoding="utf-8")
    with pytest.raises(ConfigError, match="Duplicate scale 12"):
        load_spei_config(path)

    path.write_text(source.replace("test_scale: 3", "test_scale: 6"), encoding="utf-8")
    with pytest.raises(ConfigError, match="test_scale 6 is not listed"):
        load_spei_config(path)


def test_nearest_cell_breaks_ties_south_and_west_and_wraps_longitude() -> None:
    south, south_distance = nearest_cell([-19.5, -19.0], -19.25, axis="latitude")
    west, west_distance = nearest_cell([22.5, 23.0], 22.75, axis="longitude")
    near_date_line, _distance = nearest_cell([179.75, -179.75], 179.9, axis="longitude")
    tied_date_line, tie_distance = nearest_cell(
        [179.75, -179.75], 180.0, axis="longitude"
    )

    assert (south, south_distance) == (0, pytest.approx(0.25))
    assert (west, west_distance) == (0, pytest.approx(0.25))
    assert near_date_line == 0
    assert tied_date_line == 1
    assert tie_distance == pytest.approx(0.25)
    with pytest.raises(SpeiError, match="Unknown axis"):
        nearest_cell([0.0, 1.0], 0.0, axis="height")


def test_fill_and_non_finite_are_missing_and_zero_is_not() -> None:
    fills = [1.0e30]

    assert _is_missing(float("nan"), fills)
    assert _is_missing(float(FILL), fills)
    assert not _is_missing(0.0, fills)
    assert not _is_missing(-1.5, fills)


def test_extract_keeps_the_nearest_cell_and_blanks_fill(
    tmp_path: Path,
) -> None:
    payload = _okavango_bytes(tmp_path)
    transport = ScriptedTransport([(200, payload)])

    result, slept = _run(tmp_path, transport, [_job()], chunk_bytes=8)

    path = artifact_path(tmp_path / "out", "southern-african-wetlands", 3, _settings())
    assert result.downloads == 1
    assert slept == []
    assert result.extracts[0].path == path
    assert result.extracts[0].skipped is False
    assert result.extracts[0].rows == 5
    assert result.extracts[0].cell_lat == pytest.approx(-19.25)
    assert result.extracts[0].cell_lon == pytest.approx(22.75)
    assert result.extracts[0].first_month == "2015-01"
    assert result.extracts[0].last_month == "2015-05"
    assert _csv(path) == [
        ["region", "month", "scale", "spei"],
        ["southern-african-wetlands", "2015-01", "3", "0.2500"],
        ["southern-african-wetlands", "2015-02", "3", ""],
        ["southern-african-wetlands", "2015-03", "3", "0.0000"],
        ["southern-african-wetlands", "2015-04", "3", "-1.5000"],
        ["southern-african-wetlands", "2015-05", "3", ""],
    ]
    assert 8 in transport.streams[0].reads
    assert list((tmp_path / "scratch").glob("*.nc")) == []
    assert list((tmp_path / "out").rglob("*.nc")) == []
    assert transport.urls == [build_url(3, _settings())]


def test_an_earlier_start_year_keeps_the_previous_december(tmp_path: Path) -> None:
    payload = _okavango_bytes(tmp_path)
    study = replace(load_config(), study_start_year=2014)

    result, _slept = _run(
        tmp_path,
        ScriptedTransport([(200, payload)]),
        [_job()],
        study=study,
    )

    assert result.extracts[0].first_month == "2014-12"
    assert _csv(result.extracts[0].path)[1] == [
        "southern-african-wetlands",
        "2014-12",
        "3",
        "-9.0000",
    ]


def test_a_missing_cell_or_the_wrong_version_writes_nothing(tmp_path: Path) -> None:
    path = tmp_path / "missing.nc"
    _cube(
        path,
        lats=[-19.75, -19.25],
        lons=[22.75, 23.25],
        months=["2015-01"],
        values=[[[float(FILL), float(FILL)], [float(FILL), float(FILL)]]],
    )
    with pytest.raises(SpeiError, match="missing at the nearest cell"):
        _run(tmp_path, ScriptedTransport([(200, path.read_bytes())]), [_job()])
    assert list((tmp_path / "out").rglob("*.csv")) == []
    assert list((tmp_path / "scratch").glob("*.nc")) == []

    wrong = _okavango_bytes(tmp_path / "other", version="1.0.0")
    with pytest.raises(SpeiError, match="version is 1.0.0"):
        _run(tmp_path, ScriptedTransport([(200, wrong)]), [_job()])
    assert list((tmp_path / "out").rglob("*.csv")) == []
    assert list((tmp_path / "scratch").glob("*.nc")) == []


def test_a_centroid_off_the_grid_writes_nothing(tmp_path: Path) -> None:
    path = tmp_path / "arctic.nc"
    _cube(
        path,
        lats=[40.0, 41.0],
        lons=[10.0, 11.0],
        months=["2015-01"],
        values=[[[1.0, 1.0], [1.0, 1.0]]],
    )

    with pytest.raises(SpeiError, match="half a grid step"):
        _run(tmp_path, ScriptedTransport([(200, path.read_bytes())]), [_job()])

    assert list((tmp_path / "out").rglob("*.csv")) == []
    assert list((tmp_path / "scratch").glob("*.nc")) == []


def test_html_instead_of_netcdf_is_deleted(tmp_path: Path) -> None:
    transport = ScriptedTransport([(200, b"<html>no</html>")])

    with pytest.raises(SpeiError, match="did not return a NetCDF4 file"):
        _run(tmp_path, transport, [_job()])

    assert list(tmp_path.rglob("*.nc")) == []
    assert list((tmp_path / "out").rglob("*.csv")) == []


def test_skip_a_finished_csv_and_leave_its_bytes(tmp_path: Path) -> None:
    path = artifact_path(tmp_path / "out", "southern-african-wetlands", 3, _settings())
    _finished(path)
    before = path.read_bytes()

    result, slept = _run(tmp_path, Boom(), [_job()])

    assert result.downloads == 0
    assert slept == []
    assert result.extracts[0].skipped is True
    assert path.read_bytes() == before


def test_a_stray_file_is_not_treated_as_done(tmp_path: Path) -> None:
    path = artifact_path(tmp_path / "out", "southern-african-wetlands", 3, _settings())
    _finished(path, "not,a,spei,file\n")

    with pytest.raises(SpeiError, match="not a finished SPEI extract"):
        _run(tmp_path, Boom(), [_job()])


def test_force_replaces_a_finished_csv(tmp_path: Path) -> None:
    payload = _okavango_bytes(tmp_path)
    path = artifact_path(tmp_path / "out", "southern-african-wetlands", 3, _settings())
    _finished(path)

    result, _slept = _run(
        tmp_path, ScriptedTransport([(200, payload)]), [_job()], force=True
    )

    assert result.extracts[0].skipped is False
    assert _csv(path)[1][3] == "0.2500"


def test_one_download_fills_the_missing_region_and_keeps_the_other(
    tmp_path: Path,
) -> None:
    payload = _two_region_bytes(tmp_path)
    settings = _settings()
    kept = artifact_path(tmp_path / "out", "southern-african-wetlands", 3, settings)
    _finished(
        kept, "region,month,scale,spei\nsouthern-african-wetlands,2015-01,3,9.0000\n"
    )
    before = kept.read_bytes()
    transport = ScriptedTransport([(200, payload)])

    result, _slept = _run(
        tmp_path,
        transport,
        [_job("southern-african-wetlands", "mediterranean-wetlands")],
    )

    other = artifact_path(tmp_path / "out", "mediterranean-wetlands", 3, settings)
    assert transport.urls == [build_url(3, settings)]
    assert [item.skipped for item in result.extracts] == [True, False]
    assert kept.read_bytes() == before
    assert _csv(other) == [
        ["region", "month", "scale", "spei"],
        ["mediterranean-wetlands", "2015-01", "3", "1.2500"],
    ]
    assert list((tmp_path / "scratch").glob("*.nc")) == []


def test_a_second_run_does_not_download(tmp_path: Path) -> None:
    payload = _okavango_bytes(tmp_path)
    jobs = [_job()]
    first, _slept = _run(tmp_path, ScriptedTransport([(200, payload)]), jobs)
    assert first.downloads == 1

    second, slept = _run(tmp_path, Boom(), jobs)

    assert second.downloads == 0
    assert slept == []
    assert second.extracts[0].skipped is True


def test_retry_a_503_then_save_and_do_not_retry_a_404(tmp_path: Path) -> None:
    payload = _okavango_bytes(tmp_path)
    retry = ScriptedTransport([(503, b"busy"), (200, payload)])

    result, slept = _run(
        tmp_path,
        retry,
        [_job()],
        retry_max_attempts=2,
        retry_initial_seconds=2,
        retry_max_seconds=60,
        retry_multiplier=2,
    )

    assert result.downloads == 1
    assert slept == [2.0]
    assert len(retry.urls) == 2
    assert result.extracts[0].rows == 5

    failed = ScriptedTransport([(404, b"missing")])
    with pytest.raises(SpeiError, match="HTTP 404"):
        _run(
            tmp_path / "miss",
            failed,
            [_job()],
            retry_max_attempts=4,
            retry_initial_seconds=2,
            retry_max_seconds=60,
        )
    assert len(failed.urls) == 1
    assert list((tmp_path / "miss").rglob("*.csv")) == []


def test_pause_sits_between_scale_downloads(tmp_path: Path) -> None:
    payload = _okavango_bytes(tmp_path)
    transport = ScriptedTransport([(200, payload), (200, payload)])

    result, slept = _run(
        tmp_path,
        transport,
        [_job(scale=3), _job(scale=12)],
        pause_between_downloads_seconds=3,
    )

    assert result.downloads == 2
    assert slept == [3.0]
    assert [item.skipped for item in result.extracts] == [False, False]


def test_pause_is_skipped_when_the_second_scale_is_done(tmp_path: Path) -> None:
    payload = _okavango_bytes(tmp_path)
    settings = _settings(pause_between_downloads_seconds=3)
    done = artifact_path(tmp_path / "out", "southern-african-wetlands", 12, settings)
    _finished(
        done,
        "region,month,scale,spei\nsouthern-african-wetlands,2015-01,12,1.0000\n",
    )
    transport = ScriptedTransport([(200, payload)])

    result, slept = _run(
        tmp_path,
        transport,
        [_job(scale=3), _job(scale=12)],
        pause_between_downloads_seconds=3,
    )

    assert [item.skipped for item in result.extracts] == [False, True]
    assert slept == []
    assert transport.urls == [build_url(3, settings)]


def test_backfill_is_one_download_per_scale() -> None:
    study = load_config()
    settings = load_spei_config()
    jobs = plan_backfill(study, settings)

    assert [job.scale for job in jobs] == [3, 12]
    assert len(jobs[0].regions) == 6
    assert [region.slug for region in jobs[0].regions] == [
        region.slug for region in study.regions
    ]
    test_jobs = plan_test(study, settings)
    assert test_jobs[0].scale == 3
    assert test_jobs[0].regions[0].slug == "southern-african-wetlands"


def test_unknown_test_region_fails_before_a_download(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        "ingest.spei.load_spei_config",
        lambda _path=None: replace(load_spei_config(), test_region="missing"),
    )

    assert main(["test"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Unknown region 'missing'" in captured.err


def test_urls_and_the_start_year_are_not_hardcoded() -> None:
    source = (REPO_ROOT / "ingest" / "spei.py").read_text(encoding="utf-8")

    assert "spei.csic.es" not in source
    assert "spei03" not in source
    assert "spei12" not in source
    assert "2015" not in source


def test_readme_licence_and_decision_cover_the_extract() -> None:
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    licence = (REPO_ROOT / "docs" / "licences.md").read_text(encoding="utf-8")
    decision = (
        REPO_ROOT / "docs" / "decisions" / "0005-spei-nearest-cell.md"
    ).read_text(encoding="utf-8")
    ignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")

    assert "python -m ingest.spei test" in readme
    assert "python -m ingest.spei backfill" in readme
    assert (
        "DATABRICKS_VOLUME_BASE_PATH=spei python -m ingest.upload data/spei" in readme
    )
    assert "Open Database License" in readme
    assert "ODbL" in licence
    assert "https://opendatacommons.org/licenses/odbl/1-0/" in licence
    assert "10.1175/2009JCLI2909.1" in licence
    assert "10.1002/joc.3887" in licence
    assert "GBIF" in licence
    assert "Open-Meteo" in licence
    assert "CC BY 4.0" in licence
    assert "nearest" in decision.lower()
    assert "h5netcdf" in decision
    assert "ODbL" in decision
    assert "*.nc" in ignore
    assert "data/" in ignore


def test_urllib_transport_returns_the_body_unread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, object] = {}

    class FakeResponse:
        status = 200
        headers: dict[str, str] = {}

        def read(self, _size: int = -1) -> bytes:
            raise AssertionError("the body was read in open()")

        def close(self) -> None:
            return None

    def fake_open(request: object, timeout: int = 0) -> FakeResponse:
        seen["url"] = getattr(request, "full_url", "")
        seen["timeout"] = timeout
        header = getattr(request, "get_header", None)
        seen["agent"] = header("User-agent") if callable(header) else None
        return FakeResponse()

    monkeypatch.setattr("ingest.spei.urllib.request.urlopen", fake_open)

    transport = UrllibTransport(user_agent="wildlife-and-water/0.1", timeout_seconds=12)
    status, _headers, body = transport.open("https://example.test/spei03.nc")

    assert status == 200
    assert isinstance(body, FakeResponse)
    assert seen["url"] == "https://example.test/spei03.nc"
    assert seen["timeout"] == 12
    assert seen["agent"] == "wildlife-and-water/0.1"


def test_main_test_mode_prints_the_cell(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = load_spei_config()
    expected = plan_test(load_config(), settings)
    seen: dict[str, object] = {}

    def fake(jobs: tuple[ScaleJob, ...], **kwargs: object) -> RunResult:
        seen["jobs"] = jobs
        seen["force"] = kwargs["force"]
        item = ExtractResult(
            path=artifact_path(
                Path(settings.output_dir),
                settings.test_region,
                settings.test_scale,
                settings,
            ),
            skipped=False,
            rows=120,
            cell_lat=-19.25,
            cell_lon=22.75,
            first_month="2015-01",
            last_month="2024-12",
        )
        return RunResult(extracts=(item,), downloads=1)

    monkeypatch.setattr("ingest.spei.extract_all", fake)

    assert main(["test"]) == 0
    assert main(["test", "--force"]) == 0

    captured = capsys.readouterr()
    assert seen["jobs"] == expected
    assert seen["force"] is True
    assert (
        "wrote data/spei/southern-african-wetlands/spei03.csv "
        "rows=120 months=2015-01..2024-12 cell=-19.25,22.75\n"
    ) in captured.out
    assert "downloads=1 wrote=1 skipped=0\n" in captured.out
    assert captured.err == ""


def test_main_backfill_plans_every_region(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    expected = plan_backfill(load_config(), load_spei_config())
    seen: dict[str, object] = {}

    def fake(jobs: tuple[ScaleJob, ...], **_kwargs: object) -> RunResult:
        seen["jobs"] = jobs
        extracts = tuple(
            ExtractResult(
                path=Path(f"data/spei/{region.slug}/spei{job.scale:02d}.csv"),
                skipped=True,
                rows=0,
                cell_lat=None,
                cell_lon=None,
                first_month=None,
                last_month=None,
            )
            for job in jobs
            for region in job.regions
        )
        return RunResult(extracts=extracts, downloads=0)

    monkeypatch.setattr("ingest.spei.extract_all", fake)

    assert main(["backfill"]) == 0

    captured = capsys.readouterr()
    assert seen["jobs"] == expected
    assert captured.out.count("skipped ") == 12
    assert "downloads=0 wrote=0 skipped=12\n" in captured.out
