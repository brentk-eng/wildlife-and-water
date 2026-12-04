"""Load the study configuration from YAML.

Region boxes, species groups, and the study start year live in
``regions.yml`` (or another path passed to ``load_config``). This
module checks that the file is safe to use as a query window: boxes are
ordered, coordinates are on Earth, each centroid sits inside its box, and
slugs are unique.
"""

from dataclasses import dataclass
from pathlib import Path

import yaml

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "regions.yml"

__all__ = [
    "BoundingBox",
    "Centroid",
    "ConfigError",
    "Region",
    "SpeciesGroup",
    "StudyConfig",
    "load_config",
]


class ConfigError(ValueError):
    """The study configuration is missing or inconsistent."""


@dataclass(frozen=True)
class BoundingBox:
    min_lon: float
    min_lat: float
    max_lon: float
    max_lat: float


@dataclass(frozen=True)
class Centroid:
    lat: float
    lon: float


@dataclass(frozen=True)
class Region:
    slug: str
    name: str
    bbox: BoundingBox
    centroid: Centroid


@dataclass(frozen=True)
class SpeciesGroup:
    slug: str
    name: str
    rank: str
    scientific_name: str
    gbif_taxon_key: int


@dataclass(frozen=True)
class StudyConfig:
    study_start_year: int
    species_groups: tuple[SpeciesGroup, ...]
    regions: tuple[Region, ...]


def load_config(path: Path | str | None = None) -> StudyConfig:
    """Load and validate the study configuration.

    ``path`` defaults to ``ingest/regions.yml`` next to this module.
    """
    config_path = DEFAULT_CONFIG_PATH if path is None else Path(path)
    if not config_path.is_file():
        raise ConfigError(f"Config file not found: {config_path}")

    try:
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigError(f"Could not parse {config_path}: {exc}") from exc

    root = _mapping(raw, "config root")
    species_groups = _species_groups(_required(root, "species_groups", "config"))
    regions = _regions(_required(root, "regions", "config"))
    return StudyConfig(
        study_start_year=_integer(
            _required(root, "study_start_year", "config"),
            "study_start_year",
        ),
        species_groups=tuple(species_groups),
        regions=tuple(regions),
    )


def _species_groups(raw: object) -> list[SpeciesGroup]:
    groups = [
        _species_group(item, index)
        for index, item in enumerate(_sequence(raw, "species_groups"))
    ]
    _unique_slugs([group.slug for group in groups], "species group")
    return groups


def _species_group(raw: object, index: int) -> SpeciesGroup:
    label = f"species_groups[{index}]"
    mapping = _mapping(raw, label)
    slug = _text(_required(mapping, "slug", label), f"{label} slug")
    label = f"species group {slug!r}"
    taxon_key = _integer(
        _required(mapping, "gbif_taxon_key", label),
        f"{label} gbif_taxon_key",
    )
    if taxon_key <= 0:
        raise ConfigError(f"{label} gbif_taxon_key must be a positive integer")
    return SpeciesGroup(
        slug=slug,
        name=_text(_required(mapping, "name", label), f"{label} name"),
        rank=_text(_required(mapping, "rank", label), f"{label} rank"),
        scientific_name=_text(
            _required(mapping, "scientific_name", label),
            f"{label} scientific_name",
        ),
        gbif_taxon_key=taxon_key,
    )


def _regions(raw: object) -> list[Region]:
    regions = [
        _region(item, index) for index, item in enumerate(_sequence(raw, "regions"))
    ]
    _unique_slugs([region.slug for region in regions], "region")
    return regions


def _region(raw: object, index: int) -> Region:
    label = f"regions[{index}]"
    mapping = _mapping(raw, label)
    slug = _text(_required(mapping, "slug", label), f"{label} slug")
    label = f"region {slug!r}"
    bbox = _bbox(_required(mapping, "bbox", label), label)
    centroid = _centroid(_required(mapping, "centroid", label), label)
    _centroid_inside(centroid, bbox, label)
    return Region(
        slug=slug,
        name=_text(_required(mapping, "name", label), f"{label} name"),
        bbox=bbox,
        centroid=centroid,
    )


def _bbox(raw: object, label: str) -> BoundingBox:
    mapping = _mapping(raw, f"{label} bbox")
    bbox = BoundingBox(
        min_lon=_longitude(
            _required(mapping, "min_lon", f"{label} bbox"),
            f"{label} bbox.min_lon",
        ),
        min_lat=_latitude(
            _required(mapping, "min_lat", f"{label} bbox"),
            f"{label} bbox.min_lat",
        ),
        max_lon=_longitude(
            _required(mapping, "max_lon", f"{label} bbox"),
            f"{label} bbox.max_lon",
        ),
        max_lat=_latitude(
            _required(mapping, "max_lat", f"{label} bbox"),
            f"{label} bbox.max_lat",
        ),
    )
    if bbox.min_lon >= bbox.max_lon:
        raise ConfigError(
            f"{label} bbox min_lon {bbox.min_lon} must be less than "
            f"max_lon {bbox.max_lon}"
        )
    if bbox.min_lat >= bbox.max_lat:
        raise ConfigError(
            f"{label} bbox min_lat {bbox.min_lat} must be less than "
            f"max_lat {bbox.max_lat}"
        )
    return bbox


def _centroid(raw: object, label: str) -> Centroid:
    mapping = _mapping(raw, f"{label} centroid")
    return Centroid(
        lat=_latitude(
            _required(mapping, "lat", f"{label} centroid"),
            f"{label} centroid.lat",
        ),
        lon=_longitude(
            _required(mapping, "lon", f"{label} centroid"),
            f"{label} centroid.lon",
        ),
    )


def _centroid_inside(centroid: Centroid, bbox: BoundingBox, label: str) -> None:
    if not bbox.min_lat <= centroid.lat <= bbox.max_lat:
        raise ConfigError(
            f"{label} centroid lat {centroid.lat} is outside bbox lat range "
            f"[{bbox.min_lat}, {bbox.max_lat}]"
        )
    if not bbox.min_lon <= centroid.lon <= bbox.max_lon:
        raise ConfigError(
            f"{label} centroid lon {centroid.lon} is outside bbox lon range "
            f"[{bbox.min_lon}, {bbox.max_lon}]"
        )


def _unique_slugs(slugs: list[str], kind: str) -> None:
    seen: set[str] = set()
    for slug in slugs:
        if slug in seen:
            raise ConfigError(f"Duplicate {kind} slug {slug!r}")
        seen.add(slug)


def _mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ConfigError(f"{label} must be a mapping")
    return value


def _sequence(value: object, label: str) -> list[object]:
    if not isinstance(value, list):
        raise ConfigError(f"{label} must be a list")
    return value


def _required(mapping: dict[str, object], key: str, label: str) -> object:
    if key not in mapping:
        raise ConfigError(f"{label} is missing {key}")
    return mapping[key]


def _text(value: object, label: str) -> str:
    if not isinstance(value, str) or value.strip() == "":
        raise ConfigError(f"{label} must be a non-empty string")
    return value


def _number(value: object, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{label} must be a number, got {value!r}")
    return float(value)


def _integer(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{label} must be an integer, got {value!r}")
    return value


def _latitude(value: object, label: str) -> float:
    number = _number(value, label)
    if not -90 <= number <= 90:
        raise ConfigError(f"{label} must be between -90 and 90, got {number}")
    return number


def _longitude(value: object, label: str) -> float:
    number = _number(value, label)
    if not -180 <= number <= 180:
        raise ConfigError(f"{label} must be between -180 and 180, got {number}")
    return number
