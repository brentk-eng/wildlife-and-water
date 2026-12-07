"""Load project configuration from YAML.

Region boxes, species groups, and the study start year live in
``regions.yml`` (or another path passed to ``load_config``). This
module checks that the file is safe to use as a query window: boxes are
ordered, coordinates are on Earth, each centroid sits inside its box, and
slugs are unique.

The Unity Catalog volume that uploads write to lives in ``volume.yml``.
``load_volume_config`` checks those names and the maximum file size. A
non-empty environment variable overrides the matching field.

GBIF download settings live in ``gbif.yml``. ``load_gbif_config`` checks
the URL, the format, the poll backoff, and the test slice. Credentials
are not in that file.

Open-Meteo rainfall settings live in ``open_meteo.yml``.
``load_open_meteo_config`` checks the archive URL, the ERA5 variable,
the timezone, and the retry and rate limits. There is no API key.

SPEIbase settings live in ``spei.yml``. ``load_spei_config`` checks the
version, the file URL, the time scales, and the test slice. There is
no API key.

CHIRPS monthly rainfall settings live in ``chirps.yml``.
``load_chirps_config`` checks the GeoTIFF URL, the file name pattern,
and the test slice. There is no API key.
"""

import os
import re
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import yaml

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "regions.yml"
DEFAULT_VOLUME_CONFIG_PATH = Path(__file__).resolve().parent / "volume.yml"
DEFAULT_GBIF_CONFIG_PATH = Path(__file__).resolve().parent / "gbif.yml"
DEFAULT_OPEN_METEO_CONFIG_PATH = Path(__file__).resolve().parent / "open_meteo.yml"
DEFAULT_SPEI_CONFIG_PATH = Path(__file__).resolve().parent / "spei.yml"
DEFAULT_CHIRPS_CONFIG_PATH = Path(__file__).resolve().parent / "chirps.yml"

__all__ = [
    "BoundingBox",
    "Centroid",
    "ChirpsConfig",
    "ConfigError",
    "GbifConfig",
    "OpenMeteoConfig",
    "Region",
    "SpeiConfig",
    "SpeciesGroup",
    "StudyConfig",
    "VolumeConfig",
    "load_chirps_config",
    "load_config",
    "load_gbif_config",
    "load_open_meteo_config",
    "load_spei_config",
    "load_volume_config",
    "relative_volume_parts",
]

# A download format name such as SIMPLE_CSV.
_GBIF_FORMAT = re.compile(r"[A-Z][A-Z0-9_]*")
# One directory segment of the local output path.
_OUTPUT_SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
# Region and taxon slugs. Dots are left out so a slug is a single path segment.
_SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
# One Open-Meteo token: era5, precipitation_sum, mm.
_API_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
# GMT, UTC, auto, or a zoneinfo name such as America/Chicago.
_TIMEZONE = re.compile(r"[A-Za-z0-9_+-][A-Za-z0-9_+./-]*")
# A dataset version such as 2.11 or 2.11.0.
_VERSION = re.compile(r"[0-9]+(?:\.[0-9]+)*")
_SCALE_PLACEHOLDER = "{scale}"
_YEAR_FIELD = "{year}"
_MONTH_FIELD = "{month}"
# GBIF's dataset-list endpoint rejects a page larger than this.
_MAX_DATASET_PAGE = 300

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
    volume root. ``max_file_bytes`` is the largest file the uploader will
    send.
    """

    catalog: str
    schema: str
    volume: str
    base_path: str
    max_file_bytes: int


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
    ``DATABRICKS_VOLUME``, ``DATABRICKS_VOLUME_BASE_PATH``, and
    ``DATABRICKS_VOLUME_MAX_FILE_BYTES``.
    """
    config_path = DEFAULT_VOLUME_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "volume config")
    catalog = _uc_name(_required(root, "catalog", "volume config"), "catalog")
    schema = _uc_name(_required(root, "schema", "volume config"), "schema")
    volume = _uc_name(_required(root, "volume", "volume config"), "volume")
    base_path = _base_path(_required(root, "base_path", "volume config"), "base_path")
    max_file_bytes = _positive_bytes(
        _required(root, "max_file_bytes", "volume config"),
        "max_file_bytes",
    )

    env = os.environ if environ is None else environ
    catalog = _override_uc_name(env, "DATABRICKS_CATALOG", catalog)
    schema = _override_uc_name(env, "DATABRICKS_SCHEMA", schema)
    volume = _override_uc_name(env, "DATABRICKS_VOLUME", volume)
    base_path = _override_base_path(env, base_path)
    max_file_bytes = _override_positive_bytes(
        env, "DATABRICKS_VOLUME_MAX_FILE_BYTES", max_file_bytes
    )
    return VolumeConfig(
        catalog=catalog,
        schema=schema,
        volume=volume,
        base_path=base_path,
        max_file_bytes=max_file_bytes,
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


def _finite(value: object, label: str) -> float:
    number = _number(value, label)
    if number != number or abs(number) == float("inf"):
        raise ConfigError(f"{label} must be a finite number, got {number}")
    return number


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


def _positive_bytes(value: object, label: str) -> int:
    if isinstance(value, str):
        text = value.strip()
        if re.fullmatch(r"[0-9]+", text) is None:
            raise ConfigError(
                f"{label} must be a positive integer number of bytes, got {value!r}"
            )
        number = int(text)
    else:
        number = _integer(value, label)
    return _at_least(number, 1, label)


def _override_positive_bytes(
    environ: Mapping[str, str], name: str, current: int
) -> int:
    override = _env_override(environ, name)
    if override is None:
        return current
    return _positive_bytes(override, name)


@dataclass(frozen=True)
class GbifConfig:
    """How to ask GBIF for occurrences. Secrets are not stored here."""

    api_base_url: str
    format: str
    output_dir: str
    user_agent: str
    poll_initial_seconds: int
    poll_max_seconds: int
    poll_multiplier: int
    poll_timeout_seconds: int
    pause_between_requests_seconds: int
    dataset_page_size: int
    request_timeout_seconds: int
    test_region: str
    test_taxon: str
    test_year: int


def load_gbif_config(path: Path | str | None = None) -> GbifConfig:
    """Load the GBIF download settings.

    ``path`` defaults to ``ingest/gbif.yml``. The file holds the API URL,
    the file format, where zips are written, how long to wait between
    status checks, and which single slice ``test`` downloads. It does not
    hold a username or a password.
    """
    config_path = DEFAULT_GBIF_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "gbif config")
    label = "gbif config"
    poll_initial = _at_least(
        _integer(
            _required(root, "poll_initial_seconds", label),
            "poll_initial_seconds",
        ),
        1,
        "poll_initial_seconds",
    )
    poll_max = _at_least(
        _integer(_required(root, "poll_max_seconds", label), "poll_max_seconds"),
        poll_initial,
        "poll_max_seconds",
        minimum_label=f"poll_initial_seconds ({poll_initial})",
    )
    poll_timeout = _at_least(
        _integer(
            _required(root, "poll_timeout_seconds", label),
            "poll_timeout_seconds",
        ),
        poll_initial,
        "poll_timeout_seconds",
        minimum_label=f"poll_initial_seconds ({poll_initial})",
    )
    return GbifConfig(
        api_base_url=_https_base(
            _required(root, "api_base_url", label), "api_base_url"
        ),
        format=_format_name(_required(root, "format", label), "format"),
        output_dir=_relative_output_dir(
            _required(root, "output_dir", label), "output_dir"
        ),
        user_agent=_single_line(_required(root, "user_agent", label), "user_agent"),
        poll_initial_seconds=poll_initial,
        poll_max_seconds=poll_max,
        poll_multiplier=_at_least(
            _integer(_required(root, "poll_multiplier", label), "poll_multiplier"),
            2,
            "poll_multiplier",
        ),
        poll_timeout_seconds=poll_timeout,
        pause_between_requests_seconds=_at_least(
            _integer(
                _required(root, "pause_between_requests_seconds", label),
                "pause_between_requests_seconds",
            ),
            0,
            "pause_between_requests_seconds",
        ),
        dataset_page_size=_at_most(
            _at_least(
                _integer(
                    _required(root, "dataset_page_size", label),
                    "dataset_page_size",
                ),
                1,
                "dataset_page_size",
            ),
            _MAX_DATASET_PAGE,
            "dataset_page_size",
        ),
        request_timeout_seconds=_at_least(
            _integer(
                _required(root, "request_timeout_seconds", label),
                "request_timeout_seconds",
            ),
            1,
            "request_timeout_seconds",
        ),
        test_region=_slug(_required(root, "test_region", label), "test_region"),
        test_taxon=_slug(_required(root, "test_taxon", label), "test_taxon"),
        test_year=_at_least(
            _integer(_required(root, "test_year", label), "test_year"),
            1,
            "test_year",
        ),
    )


@dataclass(frozen=True)
class OpenMeteoConfig:
    """How to ask Open-Meteo for ERA5 precipitation. There is no API key."""

    api_base_url: str
    daily_variable: str
    model: str
    timezone: str
    precipitation_unit: str
    output_dir: str
    user_agent: str
    pause_between_requests_seconds: int
    request_timeout_seconds: int
    retry_max_attempts: int
    retry_initial_seconds: int
    retry_max_seconds: int
    retry_multiplier: int
    weight_days: int
    weight_variables: int
    minimum_weighted_calls: float
    limit_per_minute: int
    limit_per_hour: int
    limit_per_day: int
    attribution: str
    test_region: str
    test_year: int


def load_open_meteo_config(path: Path | str | None = None) -> OpenMeteoConfig:
    """Load the Open-Meteo rainfall settings.

    ``path`` defaults to ``ingest/open_meteo.yml``. The file holds the
    archive URL, the daily variable, the reanalysis model, the timezone,
    and the retry and rate limits. It does not hold an API key.
    """
    config_path = DEFAULT_OPEN_METEO_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "open-meteo config")
    label = "open-meteo config"
    retry_initial = _at_least(
        _integer(
            _required(root, "retry_initial_seconds", label),
            "retry_initial_seconds",
        ),
        1,
        "retry_initial_seconds",
    )
    retry_max = _at_least(
        _integer(_required(root, "retry_max_seconds", label), "retry_max_seconds"),
        retry_initial,
        "retry_max_seconds",
        minimum_label=f"retry_initial_seconds ({retry_initial})",
    )
    limit_per_minute = _at_least(
        _integer(_required(root, "limit_per_minute", label), "limit_per_minute"),
        1,
        "limit_per_minute",
    )
    limit_per_hour = _at_least(
        _integer(_required(root, "limit_per_hour", label), "limit_per_hour"),
        limit_per_minute,
        "limit_per_hour",
        minimum_label=f"limit_per_minute ({limit_per_minute})",
    )
    limit_per_day = _at_least(
        _integer(_required(root, "limit_per_day", label), "limit_per_day"),
        limit_per_hour,
        "limit_per_day",
        minimum_label=f"limit_per_hour ({limit_per_hour})",
    )
    return OpenMeteoConfig(
        api_base_url=_https_base(
            _required(root, "api_base_url", label), "api_base_url"
        ),
        daily_variable=_api_token(
            _required(root, "daily_variable", label), "daily_variable"
        ),
        model=_api_token(_required(root, "model", label), "model"),
        timezone=_timezone_name(_required(root, "timezone", label), "timezone"),
        precipitation_unit=_api_token(
            _required(root, "precipitation_unit", label), "precipitation_unit"
        ),
        output_dir=_relative_output_dir(
            _required(root, "output_dir", label), "output_dir"
        ),
        user_agent=_single_line(_required(root, "user_agent", label), "user_agent"),
        pause_between_requests_seconds=_at_least(
            _integer(
                _required(root, "pause_between_requests_seconds", label),
                "pause_between_requests_seconds",
            ),
            0,
            "pause_between_requests_seconds",
        ),
        request_timeout_seconds=_at_least(
            _integer(
                _required(root, "request_timeout_seconds", label),
                "request_timeout_seconds",
            ),
            1,
            "request_timeout_seconds",
        ),
        retry_max_attempts=_at_least(
            _integer(
                _required(root, "retry_max_attempts", label),
                "retry_max_attempts",
            ),
            1,
            "retry_max_attempts",
        ),
        retry_initial_seconds=retry_initial,
        retry_max_seconds=retry_max,
        retry_multiplier=_at_least(
            _integer(_required(root, "retry_multiplier", label), "retry_multiplier"),
            2,
            "retry_multiplier",
        ),
        weight_days=_at_least(
            _integer(_required(root, "weight_days", label), "weight_days"),
            1,
            "weight_days",
        ),
        weight_variables=_at_least(
            _integer(_required(root, "weight_variables", label), "weight_variables"),
            1,
            "weight_variables",
        ),
        minimum_weighted_calls=_at_least_number(
            _required(root, "minimum_weighted_calls", label),
            0,
            "minimum_weighted_calls",
        ),
        limit_per_minute=limit_per_minute,
        limit_per_hour=limit_per_hour,
        limit_per_day=limit_per_day,
        attribution=_single_line(_required(root, "attribution", label), "attribution"),
        test_region=_slug(_required(root, "test_region", label), "test_region"),
        test_year=_at_least(
            _integer(_required(root, "test_year", label), "test_year"),
            1,
            "test_year",
        ),
    )


@dataclass(frozen=True)
class SpeiConfig:
    """How to read SPEIbase. There is no API key."""

    version: str
    url_template: str
    scale_width: int
    scales: tuple[int, ...]
    variable: str
    latitude_name: str
    longitude_name: str
    time_name: str
    output_dir: str
    user_agent: str
    request_timeout_seconds: int
    retry_max_attempts: int
    retry_initial_seconds: int
    retry_max_seconds: int
    retry_multiplier: int
    pause_between_downloads_seconds: int
    decimals: int
    test_region: str
    test_scale: int


def load_spei_config(path: Path | str | None = None) -> SpeiConfig:
    """Load the SPEIbase extract settings.

    ``path`` defaults to ``ingest/spei.yml``. The file holds the dataset
    version, the NetCDF URL, the time scales, and which slice ``test``
    extracts. It does not hold an API key.
    """
    config_path = DEFAULT_SPEI_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "spei config")
    label = "spei config"
    scale_width = _at_most(
        _at_least(
            _integer(_required(root, "scale_width", label), "scale_width"),
            1,
            "scale_width",
        ),
        4,
        "scale_width",
    )
    scales = _scales(_required(root, "scales", label), scale_width)
    retry_initial = _at_least(
        _integer(
            _required(root, "retry_initial_seconds", label),
            "retry_initial_seconds",
        ),
        1,
        "retry_initial_seconds",
    )
    names = (
        _api_token(_required(root, "variable", label), "variable"),
        _api_token(_required(root, "latitude_name", label), "latitude_name"),
        _api_token(_required(root, "longitude_name", label), "longitude_name"),
        _api_token(_required(root, "time_name", label), "time_name"),
    )
    if len(set(names)) != len(names):
        raise ConfigError(
            "variable, latitude_name, longitude_name, and time_name must differ"
        )
    test_scale = _integer(_required(root, "test_scale", label), "test_scale")
    if test_scale not in scales:
        raise ConfigError(f"test_scale {test_scale} is not listed in scales")
    return SpeiConfig(
        version=_version(_required(root, "version", label), "version"),
        url_template=_url_template(
            _required(root, "url_template", label), "url_template", scale_width
        ),
        scale_width=scale_width,
        scales=scales,
        variable=names[0],
        latitude_name=names[1],
        longitude_name=names[2],
        time_name=names[3],
        output_dir=_relative_output_dir(
            _required(root, "output_dir", label), "output_dir"
        ),
        user_agent=_single_line(_required(root, "user_agent", label), "user_agent"),
        request_timeout_seconds=_at_least(
            _integer(
                _required(root, "request_timeout_seconds", label),
                "request_timeout_seconds",
            ),
            1,
            "request_timeout_seconds",
        ),
        retry_max_attempts=_at_least(
            _integer(
                _required(root, "retry_max_attempts", label),
                "retry_max_attempts",
            ),
            1,
            "retry_max_attempts",
        ),
        retry_initial_seconds=retry_initial,
        retry_max_seconds=_at_least(
            _integer(
                _required(root, "retry_max_seconds", label),
                "retry_max_seconds",
            ),
            retry_initial,
            "retry_max_seconds",
            minimum_label=f"retry_initial_seconds ({retry_initial})",
        ),
        retry_multiplier=_at_least(
            _integer(
                _required(root, "retry_multiplier", label),
                "retry_multiplier",
            ),
            2,
            "retry_multiplier",
        ),
        pause_between_downloads_seconds=_at_least(
            _integer(
                _required(root, "pause_between_downloads_seconds", label),
                "pause_between_downloads_seconds",
            ),
            0,
            "pause_between_downloads_seconds",
        ),
        decimals=_at_most(
            _at_least(
                _integer(_required(root, "decimals", label), "decimals"),
                0,
                "decimals",
            ),
            8,
            "decimals",
        ),
        test_region=_slug(_required(root, "test_region", label), "test_region"),
        test_scale=test_scale,
    )


@dataclass(frozen=True)
class ChirpsConfig:
    """How to read CHIRPS monthly rainfall. There is no API key."""

    base_url: str
    filename_pattern: str
    output_dir: str
    output_filename: str
    user_agent: str
    decimals: int
    request_timeout_seconds: int
    retry_max_attempts: int
    retry_initial_seconds: int
    retry_max_seconds: int
    retry_multiplier: int
    pause_between_downloads_seconds: int
    lookback_months: int
    nodata: float
    test_region: str
    test_months: int


def load_chirps_config(path: Path | str | None = None) -> ChirpsConfig:
    """Load the CHIRPS monthly rainfall settings.

    ``path`` defaults to ``ingest/chirps.yml``. The file holds the
    GeoTIFF folder, the file name pattern, and which slice ``test``
    reads. It does not hold an API key.
    """
    config_path = DEFAULT_CHIRPS_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "chirps config")
    label = "chirps config"
    retry_initial = _at_least(
        _integer(
            _required(root, "retry_initial_seconds", label),
            "retry_initial_seconds",
        ),
        1,
        "retry_initial_seconds",
    )
    return ChirpsConfig(
        base_url=_https_base(_required(root, "base_url", label), "base_url"),
        filename_pattern=_filename_pattern(
            _required(root, "filename_pattern", label), "filename_pattern"
        ),
        output_dir=_relative_output_dir(
            _required(root, "output_dir", label), "output_dir"
        ),
        output_filename=_csv_name(
            _required(root, "output_filename", label), "output_filename"
        ),
        user_agent=_single_line(_required(root, "user_agent", label), "user_agent"),
        decimals=_at_most(
            _at_least(
                _integer(_required(root, "decimals", label), "decimals"),
                0,
                "decimals",
            ),
            8,
            "decimals",
        ),
        request_timeout_seconds=_at_least(
            _integer(
                _required(root, "request_timeout_seconds", label),
                "request_timeout_seconds",
            ),
            1,
            "request_timeout_seconds",
        ),
        retry_max_attempts=_at_least(
            _integer(
                _required(root, "retry_max_attempts", label),
                "retry_max_attempts",
            ),
            1,
            "retry_max_attempts",
        ),
        retry_initial_seconds=retry_initial,
        retry_max_seconds=_at_least(
            _integer(
                _required(root, "retry_max_seconds", label),
                "retry_max_seconds",
            ),
            retry_initial,
            "retry_max_seconds",
            minimum_label=f"retry_initial_seconds ({retry_initial})",
        ),
        retry_multiplier=_at_least(
            _integer(
                _required(root, "retry_multiplier", label),
                "retry_multiplier",
            ),
            2,
            "retry_multiplier",
        ),
        pause_between_downloads_seconds=_at_least(
            _integer(
                _required(root, "pause_between_downloads_seconds", label),
                "pause_between_downloads_seconds",
            ),
            0,
            "pause_between_downloads_seconds",
        ),
        lookback_months=_at_least(
            _integer(
                _required(root, "lookback_months", label),
                "lookback_months",
            ),
            1,
            "lookback_months",
        ),
        nodata=_finite(_required(root, "nodata", label), "nodata"),
        test_region=_slug(_required(root, "test_region", label), "test_region"),
        test_months=_at_least(
            _integer(_required(root, "test_months", label), "test_months"),
            1,
            "test_months",
        ),
    )


def _scales(value: object, width: int) -> tuple[int, ...]:
    raw = _sequence(value, "scales")
    if not raw:
        raise ConfigError("scales must list at least one time scale")
    scales: list[int] = []
    seen: set[int] = set()
    limit = 10**width
    for item in raw:
        scale = _at_least(_integer(item, "scale"), 1, "scale")
        if scale >= limit:
            raise ConfigError(f"scale {scale} does not fit in scale_width {width}")
        if scale in seen:
            raise ConfigError(f"Duplicate scale {scale}")
        seen.add(scale)
        scales.append(scale)
    return tuple(scales)


def _version(value: object, label: str) -> str:
    text = _text(value, label)
    if _VERSION.fullmatch(text) is None:
        raise ConfigError(f"{label} must be a version such as 2.11, got {text!r}")
    return text


def _filename_pattern(value: object, label: str) -> str:
    text = _text(value, label)
    if text.count(_YEAR_FIELD) != 1 or text.count(_MONTH_FIELD) != 1:
        raise ConfigError(
            f"{label} must contain {_YEAR_FIELD} and {_MONTH_FIELD} exactly "
            f"once, got {text!r}"
        )
    rest = text.replace(_YEAR_FIELD, "").replace(_MONTH_FIELD, "")
    if "{" in rest or "}" in rest or "/" in rest or "\\" in rest:
        raise ConfigError(f"{label} must be a file name, not a path, got {text!r}")
    try:
        sample = text.format(year="2000", month="01")
    except (IndexError, KeyError, ValueError) as exc:
        raise ConfigError(f"{label} is not a usable file name pattern") from exc
    if _OUTPUT_SEGMENT.fullmatch(sample) is None:
        raise ConfigError(
            f"{label} must build a file name of letters, digits, '.', '_' and '-'"
        )
    return text


def _csv_name(value: object, label: str) -> str:
    text = _text(value, label)
    if (
        "/" in text
        or "\\" in text
        or not text.endswith(".csv")
        or _OUTPUT_SEGMENT.fullmatch(text) is None
    ):
        raise ConfigError(
            f"{label} must be a .csv file name of letters, digits, '.', '_' and '-', "
            f"got {text!r}"
        )
    return text


def _url_template(value: object, label: str, scale_width: int) -> str:
    text = _text(value, label)
    if text.count(_SCALE_PLACEHOLDER) != 1:
        raise ConfigError(
            f"{label} must contain {_SCALE_PLACEHOLDER} exactly once, got {text!r}"
        )
    rest = text.replace(_SCALE_PLACEHOLDER, "")
    if "{" in rest or "}" in rest:
        raise ConfigError(f"{label} has a placeholder other than {_SCALE_PLACEHOLDER}")
    sample = text.format(scale="1".zfill(scale_width))
    _https_base(sample, label)
    return text


def _at_least(
    value: int,
    minimum: int,
    label: str,
    *,
    minimum_label: str | None = None,
) -> int:
    if value < minimum:
        floor = str(minimum) if minimum_label is None else minimum_label
        raise ConfigError(f"{label} must be at least {floor}, got {value}")
    return value


def _at_most(value: int, maximum: int, label: str) -> int:
    if value > maximum:
        raise ConfigError(f"{label} must be at most {maximum}, got {value}")
    return value


def _format_name(value: object, label: str) -> str:
    text = _text(value, label)
    if _GBIF_FORMAT.fullmatch(text) is None:
        raise ConfigError(
            f"{label} must be an uppercase format name such as SIMPLE_CSV, got {text!r}"
        )
    return text


def _slug(value: object, label: str) -> str:
    text = _text(value, label)
    if _SLUG.fullmatch(text) is None:
        raise ConfigError(
            f"{label} must be a slug of letters, digits, '_' and '-', got {text!r}"
        )
    return text


def _api_token(value: object, label: str) -> str:
    text = _text(value, label)
    if _API_TOKEN.fullmatch(text) is None:
        raise ConfigError(
            f"{label} must be a token of letters, digits, '_' and '-', got {text!r}"
        )
    return text


def _timezone_name(value: object, label: str) -> str:
    text = _text(value, label)
    if _TIMEZONE.fullmatch(text) is None:
        raise ConfigError(f"{label} must be a time zone name such as GMT, got {text!r}")
    return text


def _at_least_number(value: object, minimum: float, label: str) -> float:
    number = _number(value, label)
    if number < minimum:
        raise ConfigError(f"{label} must be at least {minimum}, got {number}")
    return number


def _single_line(value: object, label: str) -> str:
    text = _text(value, label)
    if any(char in text for char in "\r\n"):
        raise ConfigError(f"{label} must be a single line")
    return text


def _relative_output_dir(value: object, label: str) -> str:
    text = _text(value, label)
    if "\\" in text:
        raise ConfigError(f"{label} must use '/' as the separator")
    if text.startswith("/"):
        raise ConfigError(f"{label} must be a relative path, got {text!r}")
    parts = tuple(text.split("/"))
    if any(part in ("", ".", "..") for part in parts):
        raise ConfigError(f"{label} must not contain empty, '.', or '..' segments")
    for part in parts:
        if _OUTPUT_SEGMENT.fullmatch(part) is None:
            raise ConfigError(
                f"{label} segment {part!r} may contain only letters, digits, "
                "'.', '_', and '-'"
            )
    return text


def _https_base(value: object, label: str) -> str:
    text = _text(value, label).rstrip("/")
    parsed = urllib.parse.urlsplit(text)
    if (
        parsed.scheme != "https"
        or parsed.netloc == ""
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query != ""
        or parsed.fragment != ""
        or " " in text
    ):
        raise ConfigError(
            f"{label} must be an https URL without a user, query, or fragment, "
            f"got {text!r}"
        )
    return text
