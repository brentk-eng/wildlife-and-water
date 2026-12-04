"""Plan a bronze load from a Unity Catalog volume.

The notebook ``databricks/01_bronze.py`` is the caller. This module does
not import Spark. It reads ``databricks/bronze.yml``, builds the table
name and the volume path, and decides which files are not in the table
yet. CSV fields and JSON numbers stay text. A GBIF zip is unpacked to
the occurrence table only; citation files are left out.
"""

import hashlib
import re
import shutil
import zipfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

from ingest.config import ConfigError, relative_volume_parts

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "databricks" / "bronze.yml"

# Added to every bronze row. Direct reads take the file path from Spark.
INGESTED_AT = "_ingested_at"
SOURCE_FILE = "_source_file"
SOURCE_FILE_METADATA = "_metadata.file_path"

_FORMATS = frozenset({"csv", "json"})
_SKIP_BASENAMES = frozenset(
    {
        "citations.txt",
        "rights.txt",
        "meta.xml",
        "metadata.xml",
        "readme.txt",
    }
)
_ROOT_KEYS = frozenset(
    {
        "catalog",
        "schema",
        "volume_catalog",
        "volume_schema",
        "volume",
        "stage_folder",
        "sources",
    }
)
_SOURCE_KEYS = frozenset(
    {"name", "path", "format", "unpack_zip", "suffixes", "options"}
)
_OVERRIDE_KEYS = frozenset(
    {"catalog", "schema", "volume_catalog", "volume_schema", "volume"}
)
_UC_NAME_CHARS = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_OPTION_NAME = re.compile(r"[A-Za-z][A-Za-z0-9]*")


class BronzeError(ValueError):
    """The bronze config is unusable, or a zip has no occurrence table."""


@dataclass(frozen=True)
class Source:
    """One raw folder and the bronze table it lands in.

    ``path`` is a folder inside the volume. ``suffixes`` choose the data
    files. ``unpack_zip`` extracts the delimited table from a GBIF zip
    before Spark reads it.
    """

    name: str
    path: str
    format: str
    suffixes: tuple[str, ...]
    options: tuple[tuple[str, str], ...]
    unpack_zip: bool


@dataclass(frozen=True)
class BronzeConfig:
    """Catalog and schema for the tables, and the volume the files are in."""

    catalog: str
    schema: str
    volume_catalog: str
    volume_schema: str
    volume: str
    stage_folder: str
    sources: tuple[Source, ...]


@dataclass(frozen=True)
class SourcePlan:
    """What one source should append on this run."""

    name: str
    table: str
    directory: str
    stage_directory: str
    pending_direct: tuple[str, ...]
    pending_zips: tuple[str, ...]
    skipped: int


def load_bronze_config(path: Path | str | None = None) -> BronzeConfig:
    """Load and validate the bronze config.

    ``path`` defaults to ``databricks/bronze.yml``.
    """
    config_path = DEFAULT_CONFIG_PATH if path is None else Path(path)
    root = _read_yaml(config_path, "bronze config")
    _unknown(root, _ROOT_KEYS, "bronze config")
    label = "bronze config"
    stage_folder = _one_segment(_required(root, "stage_folder", label), "stage_folder")
    sources = _sources(_required(root, "sources", label), stage_folder)
    return BronzeConfig(
        catalog=_uc_name(_required(root, "catalog", label), "catalog"),
        schema=_uc_name(_required(root, "schema", label), "schema"),
        volume_catalog=_uc_name(
            _required(root, "volume_catalog", label), "volume_catalog"
        ),
        volume_schema=_uc_name(
            _required(root, "volume_schema", label), "volume_schema"
        ),
        volume=_uc_name(_required(root, "volume", label), "volume"),
        stage_folder=stage_folder,
        sources=tuple(sources),
    )


def apply_overrides(config: BronzeConfig, overrides: Mapping[str, str]) -> BronzeConfig:
    """Replace catalog or volume names. A blank value keeps the file.

    Unknown keys are an error, so a misspelled widget does not silently
    do nothing. Sources are not overridable.
    """
    _unknown(dict(overrides), _OVERRIDE_KEYS, "overrides")
    values = {
        "catalog": config.catalog,
        "schema": config.schema,
        "volume_catalog": config.volume_catalog,
        "volume_schema": config.volume_schema,
        "volume": config.volume,
    }
    for key in _OVERRIDE_KEYS:
        raw = overrides.get(key)
        if raw is None or raw.strip() == "":
            continue
        values[key] = _uc_name(raw.strip(), key)
    return replace(config, **values)


def qualified_table(config: BronzeConfig, source: Source) -> str:
    """Three-part Unity Catalog name for one source."""
    return f"{config.catalog}.{config.schema}.{source.name}"


def volume_root(config: BronzeConfig) -> str:
    """``/Volumes/<catalog>/<schema>/<volume>``."""
    return f"/Volumes/{config.volume_catalog}/{config.volume_schema}/{config.volume}"


def source_directory(config: BronzeConfig, source: Source) -> str:
    """Folder Spark lists for one source."""
    return f"{volume_root(config)}/{source.path}"


def stage_directory(config: BronzeConfig, source: Source) -> str:
    """Where a zip's table is extracted so every executor can read it."""
    return f"{volume_root(config)}/{config.stage_folder}/{source.name}"


def stage_token(volume_file: str) -> str:
    """Stable short name for one source file's extract directory."""
    normalized = normalize_source_path(volume_file)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:20]


def repo_root_from_notebook(notebook_path: str) -> Path:
    """Repo root for a notebook that lives in ``databricks/``.

    ``notebook_path`` is the workspace path Databricks reports. It may
    start with ``/Workspace``. The notebook file is two levels down from
    the repo root.
    """
    text = notebook_path.strip()
    if text == "":
        raise BronzeError("Notebook path is empty.")
    if text.startswith("/Workspace/") or text == "/Workspace":
        text = text[len("/Workspace") :]
    path = Path("/Workspace") / text.lstrip("/")
    return path.parent.parent


def reader_options(source: Source) -> tuple[tuple[str, str], ...]:
    """Options passed to the Spark reader.

    CSV is not schema-inferred, and JSON primitives stay strings, so
    bronze does not turn a field into a number or a date. ``mode`` is
    FAILFAST: a row the reader cannot parse stops the load.
    """
    options = dict(source.options)
    options["mode"] = "FAILFAST"
    if source.format == "csv":
        options["inferSchema"] = "false"
    elif source.format == "json":
        options["primitivesAsString"] = "true"
    return tuple(options.items())


def data_files(paths: Sequence[str], source: Source) -> tuple[str, ...]:
    """Keep the paths whose file name matches the source suffixes."""
    kept: list[str] = []
    for path in paths:
        name = path.rstrip("/").rsplit("/", 1)[-1].lower()
        if any(name.endswith(suffix) for suffix in source.suffixes):
            kept.append(path)
    return tuple(kept)


def normalize_source_path(path: str) -> str:
    """Drop a ``dbfs:`` or ``file:`` scheme so two listings of one file match.

    Spark and ``dbutils.fs.ls`` do not always report the same spelling of
    a volume path. The comparison uses this form. A direct read still
    stores ``_metadata.file_path`` as Spark reported it.
    """
    text = path.strip()
    lower = text.lower()
    for prefix in ("dbfs:", "file:"):
        if lower.startswith(prefix):
            text = text[len(prefix) :]
            break
    while text.startswith("//"):
        text = text[1:]
    return text


def files_not_yet_loaded(
    discovered: Sequence[str], loaded: Sequence[str]
) -> tuple[str, ...]:
    """Return discovered paths that are not already in ``loaded``.

    The result keeps the discovered spelling and is sorted by the
    normalized path. A repeated path is returned once.
    """
    seen = {normalize_source_path(path) for path in loaded}
    pending: list[str] = []
    emitted: set[str] = set()
    for path in discovered:
        key = normalize_source_path(path)
        if key in seen or key in emitted:
            continue
        emitted.add(key)
        pending.append(path)
    pending.sort(key=normalize_source_path)
    return tuple(pending)


def columns_clash(columns: Sequence[str]) -> tuple[str, ...]:
    """Raw column names that bronze would also add."""
    banned = {INGESTED_AT, SOURCE_FILE}
    return tuple(name for name in columns if name in banned)


def plan_source(
    config: BronzeConfig,
    source: Source,
    listed_files: Sequence[str],
    loaded_files: Sequence[str],
) -> SourcePlan:
    """Choose the table, the folders, and the files still to append."""
    discovered = data_files(listed_files, source)
    pending = files_not_yet_loaded(discovered, loaded_files)
    direct: list[str] = []
    zips: list[str] = []
    for path in pending:
        if source.unpack_zip and normalize_source_path(path).lower().endswith(".zip"):
            zips.append(path)
        else:
            direct.append(path)
    return SourcePlan(
        name=source.name,
        table=qualified_table(config, source),
        directory=source_directory(config, source),
        stage_directory=stage_directory(config, source),
        pending_direct=tuple(direct),
        pending_zips=tuple(zips),
        skipped=len(discovered) - len(pending),
    )


def occurrence_member(names: Sequence[str]) -> str:
    """Return the delimited member of a GBIF SIMPLE_CSV zip.

    Citation, rights, and macOS metadata are ignored. Zero matches, or
    more than one, is an error.
    """
    candidates: list[str] = []
    for name in names:
        if name.endswith("/"):
            continue
        base = name.rsplit("/", 1)[-1]
        if base == "" or base.startswith("._"):
            continue
        lowered = name.lower()
        if lowered.startswith("__macosx/") or "/__macosx/" in lowered:
            continue
        if base.lower() in _SKIP_BASENAMES:
            continue
        if base.lower().endswith((".csv", ".tsv", ".txt")):
            candidates.append(name)
    if len(candidates) == 1:
        return candidates[0]
    if not candidates:
        found = ", ".join(names) if names else "(empty)"
        raise BronzeError(f"No occurrence table in the zip. Found: {found}")
    listed = ", ".join(candidates)
    raise BronzeError(f"More than one occurrence table in the zip: {listed}")


def extract_occurrence_table(zip_path: Path, dest_dir: Path) -> Path:
    """Write the occurrence table from ``zip_path`` into ``dest_dir``.

    The file name is the member's base name, so a member path cannot
    step out of ``dest_dir``.
    """
    if not zip_path.is_file():
        raise BronzeError(f"Zip not found: {zip_path}")
    dest_dir.mkdir(parents=True, exist_ok=True)
    try:
        archive = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise BronzeError(f"{zip_path} is not a zip file.") from exc
    with archive:
        member = occurrence_member(archive.namelist())
        target = dest_dir / Path(member).name
        if not target.resolve().is_relative_to(dest_dir.resolve()):
            raise BronzeError(f"Refusing to extract {member} outside {dest_dir}.")
        try:
            with archive.open(member, "r") as source, target.open("wb") as sink:
                shutil.copyfileobj(source, sink)
        except Exception:
            target.unlink(missing_ok=True)
            raise
    return target


def _sources(raw: object, stage_folder: str) -> list[Source]:
    items = [
        _source(item, index, stage_folder)
        for index, item in enumerate(_sequence(raw, "sources"))
    ]
    if not items:
        raise BronzeError("sources must list at least one source")
    seen: set[str] = set()
    for source in items:
        if source.name in seen:
            raise BronzeError(f"Duplicate source name {source.name!r}")
        seen.add(source.name)
    return items


def _source(raw: object, index: int, stage_folder: str) -> Source:
    label = f"sources[{index}]"
    mapping = _mapping(raw, label)
    _unknown(mapping, _SOURCE_KEYS, label)
    name = _uc_name(_required(mapping, "name", label), f"{label} name")
    label = f"source {name!r}"
    path = _volume_folder(_required(mapping, "path", label), f"{label} path")
    if path == stage_folder or path.startswith(stage_folder + "/"):
        raise BronzeError(
            f"{label} path {path!r} is inside the stage folder {stage_folder!r}"
        )
    fmt = _format(_required(mapping, "format", label), f"{label} format")
    suffixes = _suffixes(_required(mapping, "suffixes", label), label)
    unpack = _bool(mapping.get("unpack_zip", False), f"{label} unpack_zip")
    if unpack and fmt != "csv":
        raise BronzeError(f"{label} unpacks a delimited table, so format must be csv")
    has_zip = ".zip" in suffixes
    if unpack and not has_zip:
        raise BronzeError(f"{label} sets unpack_zip but suffixes omit .zip")
    if has_zip and not unpack:
        raise BronzeError(f"{label} lists .zip but unpack_zip is false")
    options_raw = mapping.get("options", {})
    return Source(
        name=name,
        path=path,
        format=fmt,
        suffixes=suffixes,
        options=_options(options_raw, label),
        unpack_zip=unpack,
    )


def _options(raw: object, label: str) -> tuple[tuple[str, str], ...]:
    mapping = _mapping(raw, f"{label} options")
    items: list[tuple[str, str]] = []
    for key, value in mapping.items():
        if not isinstance(key, str) or _OPTION_NAME.fullmatch(key) is None:
            raise BronzeError(f"{label} option name {key!r} is not a Spark option")
        items.append((key, _option_value(value, f"{label} option {key}")))
    return tuple(items)


def _option_value(value: object, label: str) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        if value == "":
            raise BronzeError(f"{label} must be a non-empty string")
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    raise BronzeError(f"{label} must be a string or boolean, got {value!r}")


def _suffixes(raw: object, label: str) -> tuple[str, ...]:
    items = _sequence(raw, f"{label} suffixes")
    if not items:
        raise BronzeError(f"{label} suffixes must list at least one suffix")
    suffixes: list[str] = []
    for item in items:
        text = _text(item, f"{label} suffix").lower()
        if not text.startswith(".") or text in {".", ".."} or "/" in text:
            raise BronzeError(f"{label} suffix {text!r} must look like .csv")
        suffixes.append(text)
    if len(set(suffixes)) != len(suffixes):
        raise BronzeError(f"{label} repeats a suffix")
    return tuple(suffixes)


def _format(value: object, label: str) -> str:
    text = _text(value, label).lower()
    if text not in _FORMATS:
        allowed = ", ".join(sorted(_FORMATS))
        raise BronzeError(f"{label} must be one of {allowed}, got {text!r}")
    return text


def _bool(value: object, label: str) -> bool:
    if isinstance(value, bool):
        return value
    raise BronzeError(f"{label} must be true or false, got {value!r}")


def _one_segment(value: object, label: str) -> str:
    text = _volume_folder(value, label)
    if "/" in text:
        raise BronzeError(f"{label} must be a single folder name, got {text!r}")
    return text


def _volume_folder(value: object, label: str) -> str:
    if not isinstance(value, str):
        raise BronzeError(f"{label} must be a string, got {value!r}")
    text = value.strip().strip("/")
    if text == "":
        raise BronzeError(f"{label} must be a folder inside the volume")
    try:
        relative_volume_parts(text, label)
    except ConfigError as exc:
        raise BronzeError(str(exc)) from exc
    return text


def _uc_name(value: object, label: str) -> str:
    text = _text(value, label)
    if _UC_NAME_CHARS.fullmatch(text) is None:
        raise BronzeError(
            f"{label} must be a Unity Catalog name (a letter or underscore, "
            f"then letters, digits, or underscores), got {text!r}"
        )
    return text


def _unknown(
    mapping: Mapping[str, object], allowed: frozenset[str], label: str
) -> None:
    extra = [str(key) for key in mapping if key not in allowed]
    if extra:
        raise BronzeError(f"{label} has unknown field(s): {', '.join(extra)}")


def _read_yaml(path: Path, label: str) -> dict[str, object]:
    if not path.is_file():
        raise BronzeError(f"Config file not found: {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise BronzeError(f"Could not parse {path}: {exc}") from exc
    return _mapping(raw, label)


def _mapping(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise BronzeError(f"{label} must be a mapping")
    return value


def _sequence(value: object, label: str) -> list[object]:
    if not isinstance(value, list):
        raise BronzeError(f"{label} must be a list")
    return value


def _required(mapping: Mapping[str, object], key: str, label: str) -> object:
    if key not in mapping:
        raise BronzeError(f"{label} is missing {key}")
    return mapping[key]


def _text(value: object, label: str) -> str:
    if not isinstance(value, str) or value.strip() == "":
        raise BronzeError(f"{label} must be a non-empty string")
    return value
