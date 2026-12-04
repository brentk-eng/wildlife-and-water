"""Tests for the bronze load helpers. Spark is not started."""

import zipfile
from pathlib import Path

import pytest

from ingest.bronze import (
    BronzeError,
    apply_overrides,
    columns_clash,
    extract_occurrence_table,
    files_not_yet_loaded,
    load_bronze_config,
    normalize_source_path,
    occurrence_member,
    plan_source,
    qualified_table,
    reader_options,
    source_directory,
    stage_directory,
    stage_token,
)

BASE = """\
catalog: wildlife_water
schema: bronze
volume_catalog: wildlife_water
volume_schema: ingest
volume: landing
stage_folder: bronze-stage
sources:
  - name: spei
    path: spei
    format: csv
    suffixes:
      - .csv
    options:
      header: "true"
"""


def _write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "bronze.yml"
    path.write_text(text, encoding="utf-8")
    return path


def _by_name(name: str):
    config = load_bronze_config()
    for source in config.sources:
        if source.name == name:
            return config, source
    raise AssertionError(name)


def test_shipped_config_names_four_sources() -> None:
    config = load_bronze_config()

    assert config.catalog == "wildlife_water"
    assert config.schema == "bronze"
    assert config.volume_catalog == "wildlife_water"
    assert config.volume_schema == "ingest"
    assert config.volume == "landing"
    assert config.stage_folder == "bronze-stage"
    assert [source.name for source in config.sources] == [
        "gbif",
        "open_meteo",
        "chirps",
        "spei",
    ]
    assert [qualified_table(config, source) for source in config.sources] == [
        "wildlife_water.bronze.gbif",
        "wildlife_water.bronze.open_meteo",
        "wildlife_water.bronze.chirps",
        "wildlife_water.bronze.spei",
    ]


def test_shipped_readers_keep_raw_text() -> None:
    _, gbif = _by_name("gbif")
    _, rain = _by_name("open_meteo")
    _, chirps = _by_name("chirps")
    _, spei = _by_name("spei")

    gbif_options = dict(reader_options(gbif))
    assert gbif.unpack_zip is True
    assert gbif_options["sep"] == "\t"
    assert gbif_options["header"] == "true"
    assert gbif_options["inferSchema"] == "false"
    assert gbif_options["mode"] == "FAILFAST"

    rain_options = dict(reader_options(rain))
    assert rain.format == "json"
    assert rain.unpack_zip is False
    assert rain_options["multiLine"] == "true"
    assert rain_options["primitivesAsString"] == "true"

    chirps_options = dict(reader_options(chirps))
    assert chirps.format == "csv"
    assert chirps.unpack_zip is False
    assert chirps.suffixes == (".csv",)
    assert chirps_options["sep"] == ","
    assert chirps_options["header"] == "true"
    assert chirps_options["inferSchema"] == "false"
    assert source_directory(load_bronze_config(), chirps).endswith("/landing/chirps")

    spei_options = dict(reader_options(spei))
    assert spei_options["header"] == "true"
    assert spei_options["inferSchema"] == "false"
    assert source_directory(load_bronze_config(), spei).endswith("/landing/spei")


def test_stage_folder_is_not_a_source_directory() -> None:
    config, gbif = _by_name("gbif")
    data = source_directory(config, gbif)
    stage = stage_directory(config, gbif)
    assert data == "/Volumes/wildlife_water/ingest/landing/gbif"
    assert stage == "/Volumes/wildlife_water/ingest/landing/bronze-stage/gbif"
    assert not stage.startswith(data + "/")


def test_blank_override_keeps_the_file_and_a_bad_name_is_rejected() -> None:
    config = load_bronze_config()
    updated = apply_overrides(config, {"catalog": "  ", "schema": "lake"})
    assert updated.catalog == "wildlife_water"
    assert updated.schema == "lake"
    assert updated.sources == config.sources
    with pytest.raises(BronzeError, match="catalog"):
        apply_overrides(config, {"catalog": "wildlife-water"})


def test_infer_schema_in_the_file_is_forced_off(tmp_path: Path) -> None:
    text = BASE.replace('header: "true"', 'header: "true"\n      inferSchema: "true"')
    source = load_bronze_config(_write(tmp_path, text)).sources[0]
    assert dict(reader_options(source))["inferSchema"] == "false"


def test_bad_configs_are_rejected(tmp_path: Path) -> None:
    missing = tmp_path / "missing.yml"
    with pytest.raises(BronzeError, match="Config file not found"):
        load_bronze_config(missing)

    duplicate = (
        BASE
        + """\
  - name: spei
    path: spei-again
    format: csv
    suffixes:
      - .csv
"""
    )
    with pytest.raises(BronzeError, match="Duplicate source name 'spei'"):
        load_bronze_config(_write(tmp_path, duplicate))

    zipped = BASE.replace("      - .csv", "      - .zip")
    with pytest.raises(BronzeError, match="unpack_zip is false"):
        load_bronze_config(_write(tmp_path, zipped))

    escaped = BASE.replace("path: spei", "path: ../spei")
    with pytest.raises(BronzeError, match="\\.\\."):
        load_bronze_config(_write(tmp_path, escaped))


def test_loaded_path_with_a_scheme_is_skipped() -> None:
    discovered = [
        "/Volumes/c/s/v/spei/b.csv",
        "dbfs:/Volumes/c/s/v/spei/b.csv",
        "/Volumes/c/s/v/spei/a.csv",
    ]
    loaded = ["file:///Volumes/c/s/v/spei/a.csv"]
    assert files_not_yet_loaded(discovered, loaded) == ("/Volumes/c/s/v/spei/b.csv",)
    assert normalize_source_path("dbfs:/Volumes/c/s/v/spei/a.csv") == (
        "/Volumes/c/s/v/spei/a.csv"
    )


def test_plan_skips_a_loaded_zip_and_ignores_manifests() -> None:
    config, source = _by_name("gbif")
    root = "/Volumes/wildlife_water/ingest/landing/gbif/okavango/anura"
    listed = [
        f"{root}/2023-2023.zip",
        f"{root}/2023-2023.manifest.json",
        f"{root}/2023-2023.pending.json",
        f"dbfs:{root}/2015-2025.zip",
    ]
    plan = plan_source(config, source, listed, [f"{root}/2023-2023.zip"])
    assert plan.table == "wildlife_water.bronze.gbif"
    assert plan.pending_direct == ()
    assert plan.pending_zips == (f"dbfs:{root}/2015-2025.zip",)
    assert plan.skipped == 1


def test_plan_keeps_a_new_spei_csv() -> None:
    config, source = _by_name("spei")
    folder = "/Volumes/wildlife_water/ingest/landing/spei/southern-african-wetlands"
    older = f"{folder}/spei03.csv"
    newer = f"dbfs:{folder}/spei12.csv"
    plan = plan_source(config, source, [older, newer], [f"file:{older}"])
    assert plan.pending_zips == ()
    assert plan.pending_direct == (newer,)
    assert plan.skipped == 1


def test_metadata_names_clash_and_dataset_columns_do_not() -> None:
    assert columns_clash(["datasetKey", "license"]) == ()
    assert columns_clash(["license", "_source_file", "_ingested_at"]) == (
        "_source_file",
        "_ingested_at",
    )


def test_plan_keeps_a_new_chirps_csv() -> None:
    config, source = _by_name("chirps")
    folder = "/Volumes/wildlife_water/ingest/landing/chirps/southern-african-wetlands"
    path = f"{folder}/monthly.csv"
    plan = plan_source(config, source, [path, f"{folder}/notes.txt"], [])
    assert plan.table == "wildlife_water.bronze.chirps"
    assert plan.pending_zips == ()
    assert plan.pending_direct == (path,)
    assert plan.skipped == 0


def test_stage_token_ignores_the_scheme() -> None:
    assert stage_token("/Volumes/a/file.zip") == stage_token("dbfs:/Volumes/a/file.zip")


def test_occurrence_member_skips_citation_files() -> None:
    names = ["citations.txt", "rights.txt", "__MACOSX/._0123.csv", "0123.csv"]
    assert occurrence_member(names) == "0123.csv"
    with pytest.raises(BronzeError, match="More than one"):
        occurrence_member(["a.csv", "b.txt"])
    with pytest.raises(BronzeError, match="No occurrence table"):
        occurrence_member(["citations.txt", "rights.txt"])


def test_extract_writes_the_table_inside_the_dest(tmp_path: Path) -> None:
    zip_path = tmp_path / "slice.zip"
    body = b"datasetKey\tlicense\n1\tCC0\n"
    with zipfile.ZipFile(zip_path, "w") as archive:
        archive.writestr("citations.txt", "cite this\n")
        archive.writestr("../secret.csv", body)
    dest = tmp_path / "out"
    written = extract_occurrence_table(zip_path, dest)
    assert written.read_bytes() == body
    assert written.resolve().is_relative_to(dest.resolve())
    assert not (tmp_path / "secret.csv").exists()
