# Databricks notebook source
"""Load raw volume files into bronze Delta tables.

Run this on Databricks Free Edition with serverless compute. It does not
use a cluster and it does not use the DBFS root. Names come from
``databricks/bronze.yml``. A blank widget keeps the value in that file.

Each source is one append-only table. Rows keep every column in the file.
The load adds ``_ingested_at`` and ``_source_file``. A file already listed
in ``_source_file`` is skipped. Nothing is cleaned or cast. That is silver.
"""

# COMMAND ----------

import sys
from pathlib import Path

# COMMAND ----------


def _runtime(name: str):
    found = globals().get(name)
    if found is None:
        raise RuntimeError(
            "Run databricks/01_bronze in a Databricks workspace on serverless "
            "compute. " + name + " is not available in this process."
        )
    return found


dbutils = _runtime("dbutils")
spark = _runtime("spark")

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("volume_catalog", "")
dbutils.widgets.text("volume_schema", "")
dbutils.widgets.text("volume", "")
dbutils.widgets.text("config_path", "")
dbutils.widgets.text(
    "project_root",
    "",
)

# COMMAND ----------


def _candidate_root(notebook_path: str) -> Path:
    """Same rule as ``repo_root_from_notebook``, used before that import."""
    text = notebook_path.strip()
    if text.startswith("/Workspace/") or text == "/Workspace":
        text = text[len("/Workspace") :]
    return (Path("/Workspace") / text.lstrip("/")).parent.parent


def _notebook_path() -> str:
    return (
        dbutils.notebook.entry_point.getDbutils()
        .notebook()
        .getContext()
        .notebookPath()
        .get()
    )


_override_root = dbutils.widgets.get("project_root").strip()
if _override_root:
    _root = Path(_override_root)
else:
    _root = _candidate_root(_notebook_path())
if str(_root) not in sys.path:
    sys.path.insert(0, str(_root))

from ingest.bronze import (  # noqa: E402
    INGESTED_AT,
    SOURCE_FILE,
    SOURCE_FILE_METADATA,
    BronzeError,
    apply_overrides,
    columns_clash,
    extract_occurrence_table,
    load_bronze_config,
    normalize_source_path,
    plan_source,
    qualified_table,
    reader_options,
    source_directory,
    stage_token,
)

# COMMAND ----------


def _is_dir(entry: object) -> bool:
    flag = getattr(entry, "isDir", False)
    if callable(flag):
        return bool(flag())
    return bool(flag)


def _missing(exc: BaseException) -> bool:
    name = type(exc).__name__.lower()
    text = str(exc).lower()
    return (
        "notfound" in name
        or "not found" in text
        or "does not exist" in text
        or "no such file" in text
    )


def _list_files(directory: str) -> list[str] | None:
    """Files under ``directory``, or None when the folder is not there."""
    found: list[str] = []
    pending = [directory]
    first = True
    while pending:
        current = pending.pop()
        try:
            entries = dbutils.fs.ls(current)
        except Exception as exc:
            if first and _missing(exc):
                return None
            raise
        first = False
        for entry in entries:
            path = entry.path
            if _is_dir(entry):
                pending.append(path.rstrip("/"))
            else:
                found.append(path)
    return found


def _loaded(table: str) -> list[str]:
    if not spark.catalog.tableExists(table):
        return []
    rows = spark.table(table).select(SOURCE_FILE).distinct().collect()
    values: list[str] = []
    for row in rows:
        value = row[0]
        if isinstance(value, str) and value != "":
            values.append(value)
    return values


def _read(source, paths: list[str]):
    reader = spark.read.format(source.format)
    for key, value in reader_options(source):
        reader = reader.option(key, value)
    return reader.load(paths)


def _with_metadata(frame, source_file: str | None):
    from pyspark.sql import functions as F

    clash = columns_clash(frame.columns)
    if clash:
        names = ", ".join(clash)
        raise BronzeError(
            "A source file already has "
            + names
            + ". Bronze adds that column and will not rename the raw one."
        )
    if source_file is None:
        origin = F.col(SOURCE_FILE_METADATA).alias(SOURCE_FILE)
    else:
        origin = F.lit(source_file).alias(SOURCE_FILE)
    return frame.select("*", F.current_timestamp().alias(INGESTED_AT), origin)


def _append(source, plan) -> None:
    frames = []
    stage_dirs: list[str] = []
    try:
        if plan.pending_direct:
            raw = _read(source, list(plan.pending_direct))
            frames.append(_with_metadata(raw, None))
        for zip_path in plan.pending_zips:
            token_dir = f"{plan.stage_directory}/{stage_token(zip_path)}"
            dbutils.fs.mkdirs(token_dir)
            stage_dirs.append(token_dir)
            extracted = extract_occurrence_table(
                Path(normalize_source_path(zip_path)),
                Path(token_dir),
            )
            raw = _read(source, [extracted.as_posix()])
            frames.append(_with_metadata(raw, normalize_source_path(zip_path)))
        frame = frames[0]
        for extra in frames[1:]:
            frame = frame.unionByName(extra, allowMissingColumns=True)
        (
            frame.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(plan.table)
        )
    finally:
        for directory in stage_dirs:
            try:
                dbutils.fs.rm(directory, True)
            except Exception as exc:
                print(f"warning: could not remove {directory}: {exc}")


config_path = dbutils.widgets.get("config_path").strip()
config = load_bronze_config(config_path or None)
config = apply_overrides(
    config,
    {
        "catalog": dbutils.widgets.get("catalog"),
        "schema": dbutils.widgets.get("schema"),
        "volume_catalog": dbutils.widgets.get("volume_catalog"),
        "volume_schema": dbutils.widgets.get("volume_schema"),
        "volume": dbutils.widgets.get("volume"),
    },
)

for source in config.sources:
    directory = source_directory(config, source)
    listed = _list_files(directory)
    if listed is None:
        print(f"{source.name}: no folder at {directory}")
        continue
    plan = plan_source(
        config,
        source,
        listed,
        _loaded(qualified_table(config, source)),
    )
    pending = len(plan.pending_direct) + len(plan.pending_zips)
    if pending == 0:
        print(f"{source.name}: no new files ({plan.skipped} already loaded)")
        continue
    _append(source, plan)
    print(f"{source.name}: appended {pending} file(s) to {plan.table}")
