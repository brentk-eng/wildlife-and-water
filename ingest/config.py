"""Load project configuration from YAML.

Region boxes, species groups, and the study start year live in
``regions.yml`` (or another path passed to ``load_config``). This
module checks that the file is safe to use as a query window: boxes are
ordered, coordinates are on Earth, each centroid sits inside its box, and
slugs are unique.

The Unity Catalog volume that uploads write to lives in ``volume.yml``.
``load_volume_config`` checks those names. A non-empty environment
variable overrides the matching field.
"""

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import yaml

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "regions.yml"
DEFAULT_VOLUME_CONFIG_PATH = Path(__file__).resolve().parent / "volume.yml"

__all__ = [
    "BoundingBox",
    "Centroid",
    "ConfigError",
    "Region",
    "SpeciesGroup",
    "StudyConfig",
    "VolumeConfig",
    "load_config",
    "load_volume_config",
    "relative_volume_parts",
]

# Unity Catalog names: a letter or underscore, then letters, digits, underscores.
_UC_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# One path segment inside a volume. Dots are allowed for file names.
_VOLUME_PART = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


class ConfigError(ValueError):
    """A config file is missing or inconsistent."""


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


@dataclass(frozen=True)
class VolumeConfig:
    """Where uploaded files go inside Unity Catalog.

    ``base_path`` is a folder inside the volume. An empty string means the
    volume root.
    """

    catalog: str
    schema: str
    volume: str
    base_path: str


def load_config(path: Path | str | None = None) -> StudyConfig:
    """Load and validate the study configuration.

    ``path`` defaults to ``ingest/regions.yml`` next to this module.
    """
    config_path = DEFAULT_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "config root")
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


def load_volume_config(
    path: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> VolumeConfig:
    """Load the Unity Catalog volume that uploads write to.

    ``path`` defaults to ``ingest/volume.yml``. When ``environ`` is omitted,
    the process environment is used. A blank variable does not override the
    file. The names are ``DATABRICKS_CATALOG``, ``DATABRICKS_SCHEMA``,
    ``DATABRICKS_VOLUME``, and ``DATABRICKS_VOLUME_BASE_PATH``.
    """
    config_path = DEFAULT_VOLUME_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "volume config")
    catalog = _uc_name(_required(root, "catalog", "volume config"), "catalog")
    schema = _uc_name(_required(root, "schema", "volume config"), "schema")
    volume = _uc_name(_required(root, "volume", "volume config"), "volume")
    base_path = _base_path(_required(root, "base_path", "volume config"), "base_path")

    env = os.environ if environ is None else environ
    catalog = _override_uc_name(env, "DATABRICKS_CATALOG", catalog)
    schema = _override_uc_name(env, "DATABRICKS_SCHEMA", schema)
    volume = _override_uc_name(env, "DATABRICKS_VOLUME", volume)
    base_path = _override_base_path(env, base_path)
    return VolumeConfig(
        catalog=catalog,
        schema=schema,
        volume=volume,
        base_path=base_path,
    )


def relative_volume_parts(value: str, label: str) -> tuple[str, ...]:
    """Split a path inside a volume.

    Rejects absolute paths and ``.`` or ``..`` segments, so a relative name
    cannot step out of the volume folder.
    """
    if "\\" in value:
        raise ConfigError(f"{label} must use '/' as the separator")
    if value.startswith("/"):
        raise ConfigError(f"{label} must be a path inside the volume, not absolute")
    parts = tuple(value.split("/"))
    if any(part in ("", ".", "..") for part in parts):
        raise ConfigError(f"{label} must not contain empty, '.', or '..' segments")
    for part in parts:
        if _VOLUME_PART.fullmatch(part) is None:
            raise ConfigError(
                f"{label} segment {part!r} may contain only letters, digits, "
                "'.', '_', and '-'"
            )
    return parts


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


def _read_yaml(path: Path, label: str) -> dict[str, object]:
    if not path.is_file():
        raise ConfigError(f"Config file not found: {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigError(f"Could not parse {path}: {exc}") from exc
    return _mapping(raw, label)


def _uc_name(value: object, label: str) -> str:
    text = _text(value, label)
    if _UC_NAME.fullmatch(text) is None:
        raise ConfigError(
            f"{label} must be a Unity Catalog name (a letter or underscore, "
            f"then letters, digits, or underscores), got {text!r}"
        )
    return text


def _base_path(value: object, label: str) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ConfigError(f"{label} must be a string, got {value!r}")
    text = value.strip().strip("/")
    if text == "":
        return ""
    if text == "Volumes" or text.startswith("Volumes/"):
        raise ConfigError(f"{label} is a folder inside the volume, not a /Volumes path")
    relative_volume_parts(text, label)
    return text


def _env_override(environ: Mapping[str, str], name: str) -> str | None:
    raw = environ.get(name)
    if raw is None:
        return None
    text = raw.strip()
    if text == "":
        return None
    return text


def _override_uc_name(environ: Mapping[str, str], name: str, current: str) -> str:
    override = _env_override(environ, name)
    if override is None:
        return current
    return _uc_name(override, name)


def _override_base_path(environ: Mapping[str, str], current: str) -> str:
    override = _env_override(environ, "DATABRICKS_VOLUME_BASE_PATH")
    if override is None:
        return current
    return _base_path(override, "DATABRICKS_VOLUME_BASE_PATH")
