"""Tests for the CHIRPS regional mean. HTTP is mocked. The GeoTIFF is synthetic."""

import csv
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from ingest.chirps import (
    ChirpsError,
    ExtractResult,
    RunResult,
    artifact_path,
    bbox_mean,
    build_url,
    find_latest_published,
    ingest_all,
    latest_full_month,
    main,
    month_span,
    plan_backfill,
    plan_test,
)
from ingest.config import (
    BoundingBox,
    Centroid,
    ChirpsConfig,
    ConfigError,
    Region,
    load_chirps_config,
    load_config,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
NODATA = -9999.0
HEADER = ["region", "month", "precip_mm", "n_cells"]


@pytest.fixture(autouse=True)
def _no_chirps_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbid(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("CHIRPS transport was used")

    monkeypatch.setattr("ingest.chirps.urllib.request.urlopen", forbid)


class ChunkStream:
    """A body that returns a few bytes at a time. No socket is opened."""

    def __init__(self, payload: bytes) -> None:
        self.payload = payload
        self.offset = 0

    def read(self, size: int = -1) -> bytes:
        if self.offset >= len(self.payload):
            return b""
        take = len(self.payload) - self.offset if size is None or size < 0 else size
        start = self.offset
        self.offset = min(len(self.payload), start + take)
        return self.payload[start : self.offset]

    def close(self) -> None:
        return None


class ScriptedTransport:
    def __init__(
        self,
        *,
        heads: list[int] | None = None,
        gets: list[tuple[int, bytes]] | None = None,
    ) -> None:
        self.heads = list(heads or [])
        self.gets = list(gets or [])
        self.head_urls: list[str] = []
        self.get_urls: list[str] = []

    def head(self, url: str) -> int:
        self.head_urls.append(url)
        if not self.heads:
            raise AssertionError(f"no HEAD left for {url}")
        return self.heads.pop(0)

    def open(self, url: str) -> tuple[int, dict[str, str], ChunkStream]:
        self.get_urls.append(url)
        if not self.gets:
            raise AssertionError(f"no response left for {url}")
        status, payload = self.gets.pop(0)
        return status, {}, ChunkStream(payload)


class Boom:
    def head(self, url: str) -> int:
        raise AssertionError(f"HEAD was called for {url}")

    def open(self, url: str) -> tuple[int, dict[str, str], ChunkStream]:
        raise AssertionError(f"HTTP was called for {url}")


def _settings(**overrides: object):
    values: dict[str, object] = {
        "pause_between_downloads_seconds": 0,
        "retry_max_attempts": 1,
    }
    values.update(overrides)
    return replace(load_chirps_config(), **values)  # type: ignore[arg-type]


def _region(slug: str, box: tuple[float, float, float, float]) -> Region:
    min_lon, min_lat, max_lon, max_lat = box
    return Region(
        slug=slug,
        name=slug,
        bbox=BoundingBox(min_lon, min_lat, max_lon, max_lat),
        centroid=Centroid(lat=(min_lat + max_lat) / 2, lon=(min_lon + max_lon) / 2),
    )


def _write_tif(
    path: Path,
    values: list[list[float]],
    *,
    west: float,
    north: float,
    res: float = 1.0,
    nodata_value: float | None = NODATA,
) -> None:
    array = np.array(values, dtype=np.float32)
    height, width = array.shape
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=height,
        width=width,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(west, north, res, res),
        nodata=nodata_value,
    ) as dataset:
        dataset.write(array, 1)


def _csv(path: Path) -> list[list[str]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.reader(handle))


def test_shipped_chirps_config_points_at_the_monthly_geotiffs() -> None:
    settings = load_chirps_config()

    assert settings.base_url == (
        "https://data.chc.ucsb.edu/products/CHIRPS/v3.0/monthly/global/tifs"
    )
    assert settings.filename_pattern == "chirps-v3.0.{year}.{month}.tif"
    assert settings.output_dir == "data/chirps"
    assert settings.output_filename == "monthly.csv"
    assert settings.decimals == 2
    assert settings.nodata == -9999.0
    assert settings.lookback_months == 6
    assert settings.test_region == "southern-african-wetlands"
    assert settings.test_months == 2
    assert build_url("2020-01", settings).endswith("/chirps-v3.0.2020.01.tif")


def test_chirps_config_rejects_a_bad_url_and_a_bad_name(tmp_path: Path) -> None:
    source = (REPO_ROOT / "ingest" / "chirps.yml").read_text(encoding="utf-8")
    path = tmp_path / "chirps.yml"

    path.write_text(source.replace("https://", "http://"), encoding="utf-8")
    with pytest.raises(ConfigError, match="base_url"):
        load_chirps_config(path)

    path.write_text(source.replace("{month}", "01"), encoding="utf-8")
    with pytest.raises(ConfigError, match="filename_pattern"):
        load_chirps_config(path)

    path.write_text(
        source.replace("output_dir: data/chirps", "output_dir: /tmp/chirps"),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="output_dir"):
        load_chirps_config(path)

    path.write_text(source.replace("monthly.csv", "monthly.txt"), encoding="utf-8")
    with pytest.raises(ConfigError, match="output_filename"):
        load_chirps_config(path)


def test_bbox_mean_ignores_nodata_and_cells_outside_the_box(tmp_path: Path) -> None:
    # Centres, from the north-west: (0.5, 1.5)=10, (1.5, 1.5)=0,
    # (0.5, 0.5)=nodata, (1.5, 0.5)=30. Zero is rain. Nodata is not.
    path = tmp_path / "grid.tif"
    _write_tif(path, [[10.0, 0.0], [NODATA, 30.0]], west=0.0, north=2.0)

    mean, count = bbox_mean(path, BoundingBox(0.0, 1.0, 2.0, 2.0), nodata=NODATA)
    assert (count, mean) == (2, pytest.approx(5.0))

    mixed, mixed_count = bbox_mean(path, BoundingBox(0.0, 0.0, 1.0, 2.0), nodata=NODATA)
    assert (mixed_count, mixed) == (1, pytest.approx(10.0))

    with pytest.raises(ChirpsError, match="missing"):
        bbox_mean(path, BoundingBox(0.0, 0.0, 1.0, 1.0), nodata=NODATA)
    with pytest.raises(ChirpsError, match="centre"):
        bbox_mean(path, BoundingBox(0.0, 0.0, 0.2, 0.2), nodata=NODATA)

    south = tmp_path / "south.tif"
    _write_tif(south, [[8.0]], west=-5.0, north=-18.0)
    shifted, shifted_count = bbox_mean(
        south, BoundingBox(-5.0, -19.0, -4.0, -18.0), nodata=NODATA
    )
    assert (shifted_count, shifted) == (1, pytest.approx(8.0))

    # The published file stores -9999 and does not set a nodata tag.
    untagged = tmp_path / "untagged.tif"
    _write_tif(untagged, [[10.0, NODATA]], west=0.0, north=1.0, nodata_value=None)
    bare, bare_count = bbox_mean(
        untagged, BoundingBox(0.0, 0.0, 2.0, 1.0), nodata=NODATA
    )
    assert (bare_count, bare) == (1, pytest.approx(10.0))


def test_month_range_starts_at_the_study_year_and_stops_at_the_file() -> None:
    assert latest_full_month(date(2026, 12, 4)) == "2026-11"
    assert latest_full_month(date(2026, 1, 1)) == "2025-12"
    months = month_span(2015, "2016-01")
    assert months[0] == "2015-01"
    assert months[-1] == "2016-01"
    assert len(months) == 13
    with pytest.raises(ConfigError, match="after the latest"):
        month_span(2017, "2016-12")

    settings = load_chirps_config()
    transport = ScriptedTransport(heads=[404, 200])
    found = find_latest_published(
        settings,
        today=date(2026, 12, 4),
        transport=transport,
        sleep=lambda _seconds: None,
    )

    assert found == "2026-10"
    assert transport.head_urls == [
        build_url("2026-11", settings),
        build_url("2026-10", settings),
    ]
    test_plan = plan_test(load_config(), settings, found)
    assert [region.slug for region in test_plan.regions] == [settings.test_region]
    assert test_plan.months == month_span(2015, found)[-settings.test_months :]
    backfill = plan_backfill(load_config(), found)
    assert len(backfill.regions) == 6
    assert backfill.months[0] == "2015-01"
    assert backfill.months[-1] == "2026-10"
    assert len(backfill.months) == (2026 - 2015) * 12 + 10
    missing = replace(settings, test_region="missing")
    with pytest.raises(ConfigError, match="Unknown region 'missing'"):
        plan_test(load_config(), missing, found)
    with pytest.raises(ChirpsError, match="No monthly file"):
        find_latest_published(
            replace(settings, lookback_months=1),
            today=date(2026, 12, 4),
            transport=ScriptedTransport(heads=[404]),
            sleep=lambda _seconds: None,
        )


def test_skip_present_months_force_and_csv_schema(tmp_path: Path) -> None:
    january = tmp_path / "jan.tif"
    february = tmp_path / "feb.tif"
    _write_tif(january, [[10.0, 0.0], [NODATA, 30.0]], west=0.0, north=2.0)
    _write_tif(february, [[2.0, 4.0], [NODATA, 6.0]], west=0.0, north=2.0)
    regions = (
        _region("alpha", (0.0, 1.0, 2.0, 2.0)),
        _region("beta", (1.0, 0.0, 2.0, 1.0)),
    )
    months = ("2015-01", "2015-02")
    settings = _settings(pause_between_downloads_seconds=5)
    alpha = artifact_path(tmp_path / "out", "alpha", settings)
    beta = artifact_path(tmp_path / "out", "beta", settings)
    alpha.parent.mkdir(parents=True)
    alpha.write_text(
        "region,month,precip_mm,n_cells\nalpha,2015-01,9.99,2\n",
        encoding="utf-8",
    )
    first_bytes = january.read_bytes()
    second_bytes = february.read_bytes()
    slept: list[float] = []
    result = ingest_all(
        regions,
        months,
        settings=settings,
        output_dir=tmp_path / "out",
        transport=ScriptedTransport(gets=[(200, first_bytes), (200, second_bytes)]),
        sleep=slept.append,
        scratch_dir=tmp_path / "scratch",
    )

    assert result.downloads == 2
    assert slept == [5.0]
    assert _csv(alpha) == [
        HEADER,
        ["alpha", "2015-01", "9.99", "2"],
        ["alpha", "2015-02", "3.00", "2"],
    ]
    assert _csv(beta) == [
        HEADER,
        ["beta", "2015-01", "30.00", "1"],
        ["beta", "2015-02", "6.00", "1"],
    ]
    assert list((tmp_path / "scratch").glob("*.tif")) == []
    assert list((tmp_path / "out").rglob("*.tif")) == []
    kept_alpha = alpha.read_bytes()
    kept_beta = beta.read_bytes()

    again = ingest_all(
        regions,
        months,
        settings=settings,
        output_dir=tmp_path / "out",
        transport=Boom(),
        sleep=slept.append,
        scratch_dir=tmp_path / "scratch",
    )

    assert again.downloads == 0
    assert alpha.read_bytes() == kept_alpha
    assert beta.read_bytes() == kept_beta

    forced = ingest_all(
        regions,
        months,
        settings=settings,
        output_dir=tmp_path / "out",
        transport=ScriptedTransport(gets=[(200, first_bytes), (200, second_bytes)]),
        sleep=lambda _seconds: None,
        scratch_dir=tmp_path / "scratch",
        force=True,
    )

    assert forced.downloads == 2
    assert _csv(alpha)[1] == ["alpha", "2015-01", "5.00", "2"]
    assert list((tmp_path / "scratch").glob("*.tif")) == []


def test_main_test_mode_uses_the_recent_months(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = load_chirps_config()
    expected = plan_test(load_config(), settings, "2026-10")
    seen: dict[str, object] = {}

    def fake_latest(*_args: object, **_kwargs: object) -> str:
        return "2026-10"

    def fake_ingest(*args: object, **kwargs: object) -> RunResult:
        seen["regions"] = args[0]
        seen["months"] = args[1]
        seen["force"] = kwargs["force"]
        return RunResult(extracts=(_written(settings),), downloads=1)

    monkeypatch.setattr("ingest.chirps.find_latest_published", fake_latest)
    monkeypatch.setattr("ingest.chirps.ingest_all", fake_ingest)

    assert main(["test"]) == 0
    assert main(["test", "--force"]) == 0

    captured = capsys.readouterr()
    regions = seen["regions"]
    assert isinstance(regions, tuple)
    assert [region.slug for region in regions] == [expected.regions[0].slug]
    assert seen["months"] == expected.months
    assert seen["force"] is True
    assert "downloads=1 wrote=1 skipped=0\n" in captured.out
    assert captured.err == ""


def _written(settings: ChirpsConfig) -> ExtractResult:
    return ExtractResult(
        path=artifact_path(Path(settings.output_dir), settings.test_region, settings),
        skipped=False,
        rows=2,
        added=2,
        first_month="2026-09",
        last_month="2026-10",
    )


def test_urls_and_the_start_year_are_not_hardcoded() -> None:
    source = (REPO_ROOT / "ingest" / "chirps.py").read_text(encoding="utf-8")

    assert "data.chc.ucsb.edu" not in source
    assert "chirps-v3.0" not in source
    assert "2015" not in source


def test_readme_licence_and_decision_cover_the_mean() -> None:
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    licence = (REPO_ROOT / "docs" / "licences.md").read_text(encoding="utf-8")
    decision = (
        REPO_ROOT / "docs" / "decisions" / "0006-chirps-regional-mean.md"
    ).read_text(encoding="utf-8")
    ignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")

    assert "python -m ingest.chirps test" in readme
    assert "python -m ingest.chirps backfill" in readme
    assert (
        "DATABRICKS_VOLUME_BASE_PATH=chirps python -m ingest.upload data/chirps"
        in readme
    )
    assert "10.15780/G2JQ0P" in licence
    assert "public domain" in licence.lower()
    assert "nearest" in decision.lower()
    assert "centroid" in decision.lower()
    assert "*.tif" in ignore
    assert "data/" in ignore
