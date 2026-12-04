"""Tests for the Open-Meteo rainfall client. HTTP is mocked."""

import json
import math
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import pytest

from ingest.config import ConfigError, load_config, load_open_meteo_config
from ingest.open_meteo import (
    FetchResult,
    OpenMeteoError,
    YearSlice,
    _format_calls,
    artifact_path,
    build_url,
    fetch_all,
    main,
    plan_backfill,
    plan_test,
    weighted_calls,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _no_open_meteo_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbid(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Open-Meteo transport was constructed")

    monkeypatch.setattr("ingest.open_meteo.urllib_transport", forbid)


class ScriptedTransport:
    """Returns queued HTTP responses. No socket is opened."""

    def __init__(self, responses: list[tuple[int, dict[str, str], bytes]]) -> None:
        self.responses = list(responses)
        self.urls: list[str] = []

    def open(self, url: str) -> tuple[int, dict[str, str], bytes]:
        self.urls.append(url)
        if not self.responses:
            raise AssertionError(f"no response left for {url}")
        return self.responses.pop(0)


class Boom:
    def open(self, url: str) -> tuple[int, dict[str, str], bytes]:
        raise AssertionError(f"HTTP was called for {url}")


def _settings(**overrides: object):
    values: dict[str, object] = {"pause_between_requests_seconds": 0}
    values.update(overrides)
    return replace(load_open_meteo_config(), **values)  # type: ignore[arg-type]


def _slice(
    *,
    year: int = 2023,
    start: date | None = None,
    end: date | None = None,
    region: str = "southern-african-wetlands",
) -> YearSlice:
    study = load_config()
    found = next(item for item in study.regions if item.slug == region)
    return YearSlice(
        region=found,
        year=year,
        start=date(year, 1, 1) if start is None else start,
        end=date(year, 12, 31) if end is None else end,
    )


def _body(
    start: date,
    end: date,
    values: list[float | None] | None = None,
    *,
    unit: str = "mm",
    timezone: str = "GMT",
) -> bytes:
    days = (end - start).days + 1
    times = [(start + timedelta(days=offset)).isoformat() for offset in range(days)]
    amounts = [1.0] * days if values is None else values
    payload = {
        "latitude": -19.25,
        "longitude": 23.0,
        "generationtime_ms": 0.25,
        "utc_offset_seconds": 0,
        "timezone": timezone,
        "elevation": 960.0,
        "daily_units": {"time": "iso8601", "precipitation_sum": unit},
        "daily": {"time": times, "precipitation_sum": amounts},
    }
    return json.dumps(payload).encode()


def _run(
    tmp_path: Path,
    transport: ScriptedTransport | Boom,
    slices: list[YearSlice],
    *,
    sleep: list[float] | None = None,
    **overrides: object,
) -> tuple[tuple[FetchResult, ...], list[float]]:
    slept = sleep if sleep is not None else []
    results = fetch_all(
        slices,
        settings=_settings(**overrides),
        output_dir=tmp_path,
        transport=transport,
        sleep=slept.append,
    )
    return results, slept


def test_shipped_open_meteo_config_is_era5_at_the_okavango_centroid() -> None:
    settings = load_open_meteo_config()

    assert settings.api_base_url == "https://archive-api.open-meteo.com/v1/archive"
    assert settings.daily_variable == "precipitation_sum"
    assert settings.model == "era5"
    assert settings.timezone == "GMT"
    assert settings.precipitation_unit == "mm"
    assert settings.output_dir == "data/open_meteo"
    assert settings.pause_between_requests_seconds == 1
    assert settings.retry_max_attempts == 5
    assert settings.retry_initial_seconds == 2
    assert settings.retry_multiplier == 2
    assert settings.weight_days == 14
    assert settings.weight_variables == 10
    assert settings.minimum_weighted_calls == 1
    assert settings.limit_per_minute == 600
    assert settings.limit_per_hour == 5000
    assert settings.limit_per_day == 10000
    assert settings.test_region == "southern-african-wetlands"
    assert settings.test_year == 2023
    assert "Weather data by Open-Meteo.com" in settings.attribution
    assert "CC BY 4.0" in settings.attribution
    assert "10.24381/cds.adbb2d47" in settings.attribution


def test_open_meteo_config_rejects_a_bad_model_and_an_absolute_dir(
    tmp_path: Path,
) -> None:
    source = (REPO_ROOT / "ingest" / "open_meteo.yml").read_text(encoding="utf-8")
    path = tmp_path / "open_meteo.yml"
    path.write_text(
        source.replace("model: era5\n", "model: best match\n"), encoding="utf-8"
    )

    with pytest.raises(ConfigError, match="model"):
        load_open_meteo_config(path)

    path.write_text(
        source.replace("output_dir: data/open_meteo", "output_dir: /tmp/open_meteo"),
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="output_dir"):
        load_open_meteo_config(path)


def test_url_is_built_from_the_config_and_the_region_centroid() -> None:
    study = load_config()
    settings = load_open_meteo_config()
    sl = plan_test(study, settings, date(2026, 12, 4))

    url = build_url(sl, settings)

    assert sl.region.centroid.lat == -19.28
    assert sl.region.centroid.lon == 22.9
    assert (sl.start, sl.end) == (date(2023, 1, 1), date(2023, 12, 31))
    assert sl.partial is False
    assert url == (
        f"{settings.api_base_url}?latitude=-19.28&longitude=22.9"
        "&start_date=2023-01-01&end_date=2023-12-31"
        f"&daily={settings.daily_variable}&timezone={settings.timezone}"
        f"&models={settings.model}"
        f"&precipitation_unit={settings.precipitation_unit}"
    )
    changed = replace(settings, model="era5_land", timezone="UTC")
    changed_url = build_url(sl, changed)
    assert "models=era5_land" in changed_url
    assert "timezone=UTC" in changed_url
    assert changed_url != url


def test_year_windows_include_the_partial_year_and_stop_in_january() -> None:
    study = load_config()
    december = plan_backfill(study, date(2026, 12, 4))

    assert len(december) == 72
    assert [(sl.region.slug, sl.year) for sl in december[:2]] == [
        ("amazon-basin", 2015),
        ("amazon-basin", 2016),
    ]
    assert december[-1].region.slug == "lower-mekong"
    assert december[-1].year == 2026
    open_year = [sl for sl in december if sl.year == 2026]
    assert len(open_year) == 6
    assert open_year[0].start == date(2026, 1, 1)
    assert open_year[0].end == date(2026, 11, 30)
    assert open_year[0].days == 334
    assert open_year[0].partial is True
    closed = next(sl for sl in december if sl.year == 2024)
    assert closed.end == date(2024, 12, 31)
    assert closed.days == 366
    assert closed.partial is False

    january = plan_backfill(study, date(2026, 1, 15))
    assert len(january) == 66
    assert max(sl.year for sl in january) == 2025
    assert all(not sl.partial for sl in january)

    leap = next(
        sl
        for sl in plan_backfill(study, date(2024, 3, 1))
        if sl.region.slug == "amazon-basin" and sl.year == 2024
    )
    assert leap.end == date(2024, 2, 29)
    assert leap.days == 60
    assert leap.partial is True


def test_unknown_test_region_and_a_future_year_fail_before_a_request() -> None:
    settings = load_open_meteo_config()

    with pytest.raises(ConfigError, match="No region with slug 'no-such-region'"):
        plan_test(
            load_config(),
            replace(settings, test_region="no-such-region"),
            date(2026, 12, 4),
        )
    with pytest.raises(ConfigError, match="after the latest full month"):
        plan_test(load_config(), replace(settings, test_year=2027), date(2026, 12, 4))


def test_weighted_calls_use_the_config_and_the_one_call_floor() -> None:
    settings = load_open_meteo_config()

    assert weighted_calls(5, settings) == 1
    assert weighted_calls(100, settings) == 1
    assert math.isclose(weighted_calls(365, settings), 365 / 14 / 10)
    assert _format_calls(weighted_calls(365, settings)) == "2.607143"
    total = sum(
        weighted_calls(sl.days, settings)
        for sl in plan_backfill(load_config(), date(2026, 12, 4))
    )
    assert math.isclose(total, 26112 / 140)
    assert _format_calls(total) == "186.514286"


def test_response_parses_dates_units_nulls_and_drops_generation_time(
    tmp_path: Path,
) -> None:
    sl = _slice(year=2023, end=date(2023, 1, 3))
    body = _body(sl.start, sl.end, [3.4, None, 0.0])
    transport = ScriptedTransport([(200, {}, body)])

    results, slept = _run(tmp_path, transport, [sl])

    path = artifact_path(tmp_path, sl)
    document = json.loads(path.read_text(encoding="utf-8"))
    assert slept == []
    assert transport.urls == [build_url(sl, _settings())]
    assert results[0].skipped is False
    assert results[0].rows == 3
    assert document["unit"] == "mm"
    assert document["variable"] == "precipitation_sum"
    assert document["model"] == "era5"
    assert document["timezone"] == "GMT"
    assert document["partial"] is True
    assert document["latitude"] == -19.28
    assert document["longitude"] == 22.9
    assert document["grid_latitude"] == -19.25
    assert document["grid_longitude"] == 23.0
    assert document["elevation_m"] == 960.0
    assert document["source"] == "Open-Meteo Historical Weather API"
    assert "CC BY 4.0" in document["attribution"]
    assert "generationtime_ms" not in document
    assert document["rows"] == [
        {"date": "2023-01-01", "precipitation_sum": 3.4},
        {"date": "2023-01-02", "precipitation_sum": None},
        {"date": "2023-01-03", "precipitation_sum": 0.0},
    ]
    assert not path.with_name(path.name + ".partial").exists()


def test_a_short_series_or_the_wrong_unit_writes_nothing(tmp_path: Path) -> None:
    sl = _slice(year=2023, end=date(2023, 1, 3))
    short = json.loads(_body(sl.start, sl.end))
    short["daily"]["time"] = short["daily"]["time"][:-1]
    short["daily"]["precipitation_sum"] = short["daily"]["precipitation_sum"][:-1]
    path = artifact_path(tmp_path, sl)

    with pytest.raises(OpenMeteoError, match="did not match"):
        _run(tmp_path, ScriptedTransport([(200, {}, json.dumps(short).encode())]), [sl])
    assert not path.exists()

    inch = _body(sl.start, sl.end, unit="inch")
    with pytest.raises(OpenMeteoError, match="inch"):
        _run(tmp_path, ScriptedTransport([(200, {}, inch)]), [sl])
    assert not path.exists()


def test_skip_a_completed_year_when_the_file_ends_on_31_december(
    tmp_path: Path,
) -> None:
    sl = _slice()
    path = artifact_path(tmp_path, sl)
    path.parent.mkdir(parents=True)
    original = json.dumps({"end_date": "2023-12-31", "keep": True}) + "\n"
    path.write_text(original, encoding="utf-8")

    results, slept = _run(tmp_path, Boom(), [sl])

    assert results[0].skipped is True
    assert results[0].weighted_calls == 0
    assert slept == []
    assert path.read_text(encoding="utf-8") == original


def test_a_short_file_is_replaced_once_the_year_is_complete(tmp_path: Path) -> None:
    sl = _slice()
    path = artifact_path(tmp_path, sl)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"end_date": "2023-11-30"}) + "\n", encoding="utf-8")
    transport = ScriptedTransport([(200, {}, _body(sl.start, sl.end))])

    results, _slept = _run(tmp_path, transport, [sl])

    document = json.loads(path.read_text(encoding="utf-8"))
    assert results[0].skipped is False
    assert results[0].rows == 365
    assert document["end_date"] == "2023-12-31"
    assert document["partial"] is False
    assert len(document["rows"]) == 365
    assert transport.urls == [build_url(sl, _settings())]


def test_partial_year_is_refetched_and_a_second_write_matches(tmp_path: Path) -> None:
    sl = _slice(year=2026, end=date(2026, 11, 30))
    path = artifact_path(tmp_path, sl)
    path.parent.mkdir(parents=True)
    path.write_text("not json", encoding="utf-8")
    body = _body(sl.start, sl.end)
    transport = ScriptedTransport([(200, {}, body), (200, {}, body)])

    first, _slept = _run(tmp_path, transport, [sl])
    text = path.read_text(encoding="utf-8")
    second, _slept = _run(tmp_path, transport, [sl])

    assert sl.partial is True
    assert first[0].skipped is False
    assert second[0].skipped is False
    assert path.read_text(encoding="utf-8") == text
    assert "not json" not in text
    assert len(transport.urls) == 2
    assert transport.urls[0] == transport.urls[1]


def test_retries_429_using_retry_after(tmp_path: Path) -> None:
    sl = _slice(year=2023, end=date(2023, 1, 3))
    body = _body(sl.start, sl.end, [1.0, 2.0, 3.0])
    transport = ScriptedTransport(
        [
            (429, {"retry-after": "5"}, b"slow"),
            (200, {}, body),
        ]
    )

    results, slept = _run(
        tmp_path,
        transport,
        [sl],
        retry_initial_seconds=2,
        retry_multiplier=2,
        retry_max_seconds=60,
    )

    assert slept == [5.0]
    assert len(transport.urls) == 2
    assert results[0].rows == 3
    assert artifact_path(tmp_path, sl).is_file()


def test_retries_503_with_backoff(tmp_path: Path) -> None:
    sl = _slice(year=2023, end=date(2023, 1, 2))
    body = _body(sl.start, sl.end, [4.0, 5.0])
    transport = ScriptedTransport(
        [
            (503, {}, b"unavailable"),
            (503, {}, b"unavailable"),
            (200, {}, body),
        ]
    )

    results, slept = _run(
        tmp_path,
        transport,
        [sl],
        retry_initial_seconds=2,
        retry_multiplier=2,
        retry_max_seconds=60,
    )

    assert slept == [2.0, 4.0]
    assert len(transport.urls) == 3
    assert results[0].rows == 2


def test_giving_up_after_429_writes_nothing(tmp_path: Path) -> None:
    sl = _slice(year=2023, end=date(2023, 1, 2))
    transport = ScriptedTransport(
        [
            (429, {}, b"slow"),
            (429, {}, b"still slow"),
        ]
    )

    with pytest.raises(OpenMeteoError, match=r"HTTP 429") as exc:
        _run(
            tmp_path,
            transport,
            [sl],
            retry_max_attempts=2,
            retry_initial_seconds=2,
            retry_multiplier=2,
            retry_max_seconds=60,
        )

    assert "still slow" not in str(exc.value)
    assert len(transport.urls) == 2
    assert not artifact_path(tmp_path, sl).exists()


def test_400_is_not_retried(tmp_path: Path) -> None:
    sl = _slice(year=2023, end=date(2023, 1, 2))
    body = json.dumps({"error": True, "reason": "end_date is out of range"}).encode()
    transport = ScriptedTransport([(400, {}, body)])

    with pytest.raises(OpenMeteoError, match="end_date is out of range"):
        _run(tmp_path, transport, [sl], retry_max_attempts=5)

    assert len(transport.urls) == 1
    assert not artifact_path(tmp_path, sl).exists()


def test_pause_sits_between_requests_and_not_around_a_skip(tmp_path: Path) -> None:
    missing_early = _slice(year=2022)
    kept = _slice(year=2023)
    missing_late = _slice(year=2024)
    kept_path = artifact_path(tmp_path, kept)
    kept_path.parent.mkdir(parents=True)
    kept_path.write_text(
        json.dumps({"end_date": "2023-12-31"}) + "\n", encoding="utf-8"
    )
    transport = ScriptedTransport(
        [
            (200, {}, _body(missing_early.start, missing_early.end)),
            (200, {}, _body(missing_late.start, missing_late.end)),
        ]
    )

    results, slept = _run(
        tmp_path,
        transport,
        [missing_early, kept, missing_late],
        pause_between_requests_seconds=3,
    )

    assert [result.skipped for result in results] == [False, True, False]
    assert slept == [3.0]
    assert len(transport.urls) == 2


def test_a_run_over_the_daily_limit_does_not_call(tmp_path: Path) -> None:
    sl = _slice()

    with pytest.raises(OpenMeteoError, match="daily limit"):
        _run(tmp_path, Boom(), [sl], limit_per_day=1)

    assert not artifact_path(tmp_path, sl).exists()


def test_invalid_json_for_a_closed_year_is_not_overwritten(tmp_path: Path) -> None:
    sl = _slice()
    path = artifact_path(tmp_path, sl)
    path.parent.mkdir(parents=True)
    path.write_text("{", encoding="utf-8")

    with pytest.raises(OpenMeteoError, match="not valid JSON"):
        _run(tmp_path, Boom(), [sl])

    assert path.read_text(encoding="utf-8") == "{"


def test_readme_documents_the_command_limits_and_attribution() -> None:
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    decision = (
        REPO_ROOT / "docs" / "decisions" / "0004-centroid-points-per-year.md"
    ).read_text(encoding="utf-8")

    assert "python -m ingest.open_meteo test" in readme
    assert "python -m ingest.open_meteo backfill" in readme
    assert "26,112 / 140" in readme
    assert "Weather data by Open-Meteo.com" in readme
    assert "CC BY 4.0" in readme
    assert "https://creativecommons.org/licenses/by/4.0/" in readme
    assert "10.24381/cds.adbb2d47" in readme
    assert "1991-2020" in readme
    assert "centroid" in decision.lower()
    assert "per year" in decision.lower() or "per-year" in decision.lower()


def test_main_test_mode_prints_the_row_count(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    expected = plan_test(load_config(), load_open_meteo_config(), date.today())
    monkeypatch.setattr(
        "ingest.open_meteo.urllib_transport", lambda *_a, **_k: object()
    )

    def fake(
        slices: tuple[YearSlice, ...], **_kwargs: object
    ) -> tuple[FetchResult, ...]:
        assert slices == (expected,)
        return (
            FetchResult(
                path=artifact_path(Path("data/open_meteo"), expected),
                skipped=False,
                rows=expected.days,
                weighted_calls=2.607142857,
            ),
        )

    monkeypatch.setattr("ingest.open_meteo.fetch_all", fake)

    assert main(["test"]) == 0

    captured = capsys.readouterr()
    assert captured.err == ""
    assert (
        "wrote data/open_meteo/southern-african-wetlands/2023.json "
        f"rows={expected.days} calls=2.607143\n"
    ) in captured.out
    assert "http_requests=1 skipped=0 weighted_calls=2.607143\n" in captured.out


def test_main_backfill_plans_every_region_year(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    expected = plan_backfill(load_config(), date.today())
    monkeypatch.setattr(
        "ingest.open_meteo.urllib_transport", lambda *_a, **_k: object()
    )
    seen: dict[str, object] = {}

    def fake(
        slices: tuple[YearSlice, ...], **_kwargs: object
    ) -> tuple[FetchResult, ...]:
        seen["slices"] = slices
        return tuple(
            FetchResult(
                path=Path(f"data/open_meteo/{index}.json"),
                skipped=True,
                rows=0,
                weighted_calls=0,
            )
            for index, _sl in enumerate(slices)
        )

    monkeypatch.setattr("ingest.open_meteo.fetch_all", fake)

    assert main(["backfill"]) == 0

    captured = capsys.readouterr()
    assert seen["slices"] == expected
    assert captured.out.count("skipped ") == len(expected)
    assert f"skipped={len(expected)}" in captured.out
