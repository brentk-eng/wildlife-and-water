"""Tests for the study-config loader."""

from pathlib import Path

import pytest

from ingest.config import ConfigError, load_config

VALID_CONFIG = """\
study_start_year: 2015
species_groups:
  - slug: anura
    name: Amphibians
    rank: order
    scientific_name: Anura
    gbif_taxon_key: 952
regions:
  - slug: example
    name: Example wetlands
    bbox:
      min_lon: 0.0
      min_lat: 0.0
      max_lon: 1.0
      max_lat: 1.0
    centroid:
      lat: 0.5
      lon: 0.5
"""


def _write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "regions.yml"
    path.write_text(text, encoding="utf-8")
    return path


def test_shipped_config_loads_six_regions_and_two_groups() -> None:
    config = load_config()

    assert config.study_start_year == 2015
    assert [region.slug for region in config.regions] == [
        "amazon-basin",
        "mediterranean-wetlands",
        "southern-african-wetlands",
        "eastern-australia",
        "prairie-potholes",
        "lower-mekong",
    ]
    assert [(group.slug, group.gbif_taxon_key) for group in config.species_groups] == [
        ("anura", 952),
        ("anatidae", 2986),
    ]
    assert [group.rank for group in config.species_groups] == ["order", "family"]


def test_bad_bbox_raises(tmp_path: Path) -> None:
    reversed_lon = VALID_CONFIG.replace("min_lon: 0.0", "min_lon: 2.0")
    reversed_lat = VALID_CONFIG.replace("min_lat: 0.0", "min_lat: 2.0")
    lat_out_of_range = VALID_CONFIG.replace("max_lat: 1.0", "max_lat: 95.0")
    lon_out_of_range = VALID_CONFIG.replace("max_lon: 1.0", "max_lon: 200.0")

    with pytest.raises(ConfigError, match="min_lon 2.0 must be less than max_lon"):
        load_config(_write(tmp_path, reversed_lon))
    with pytest.raises(ConfigError, match="min_lat 2.0 must be less than max_lat"):
        load_config(_write(tmp_path, reversed_lat))
    with pytest.raises(ConfigError, match="between -90 and 90"):
        load_config(_write(tmp_path, lat_out_of_range))
    with pytest.raises(ConfigError, match="between -180 and 180"):
        load_config(_write(tmp_path, lon_out_of_range))


def test_centroid_outside_bbox_raises(tmp_path: Path) -> None:
    lat_outside = VALID_CONFIG.replace("lat: 0.5", "lat: 2.0")
    lon_outside = VALID_CONFIG.replace("lon: 0.5", "lon: -1.0")

    with pytest.raises(ConfigError, match=r"centroid lat 2.0 is outside bbox"):
        load_config(_write(tmp_path, lat_outside))
    with pytest.raises(ConfigError, match=r"centroid lon -1.0 is outside bbox"):
        load_config(_write(tmp_path, lon_outside))


def test_centroid_on_bbox_edge_is_inside(tmp_path: Path) -> None:
    on_edge = VALID_CONFIG.replace("lat: 0.5", "lat: 1.0").replace(
        "lon: 0.5", "lon: 0.0"
    )
    config = load_config(_write(tmp_path, on_edge))
    assert config.regions[0].centroid.lat == 1.0
    assert config.regions[0].centroid.lon == 0.0


def test_duplicate_region_slug_raises(tmp_path: Path) -> None:
    duplicate = (
        VALID_CONFIG
        + """\
  - slug: example
    name: Example again
    bbox:
      min_lon: 10.0
      min_lat: 10.0
      max_lon: 11.0
      max_lat: 11.0
    centroid:
      lat: 10.5
      lon: 10.5
"""
    )
    with pytest.raises(ConfigError, match="Duplicate region slug 'example'"):
        load_config(_write(tmp_path, duplicate))


def test_missing_config_file_raises(tmp_path: Path) -> None:
    missing = tmp_path / "missing.yml"
    with pytest.raises(ConfigError, match="Config file not found"):
        load_config(missing)
