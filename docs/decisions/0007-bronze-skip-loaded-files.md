# 0007. Bronze skips files it has already loaded

## Status

Accepted

## Context

The volume holds the raw files: a GBIF zip of a tab-separated occurrence
table, one Open-Meteo JSON file per region-year, one CHIRPS CSV per
region (`region`, `month`, `precip_mm`, `n_cells`), and one SPEI CSV per
region and scale. Bronze should land each source in its own Delta table,
with the columns as delivered, plus when the row was loaded and which
file it came from. Cleaning, casts, and duplicates are silver.

The load will be run more than once, from a notebook, on Databricks Free
Edition serverless. There is no cluster and no DBFS root. A second run
must not append the same file again.

`COPY INTO` remembers files in the Delta log. It does not read a zip of
a delimited table, so the GBIF columns would not land. Which files are
new is ordinary Python, and the tests can run without Spark.

## Decision

`databricks/01_bronze.py` reads `databricks/bronze.yml` and appends each
source to `{catalog}.{schema}.{name}`. Those names live in the file.
Widgets override the catalog, the schema, and the volume names. A blank
widget keeps the file. The helpers in `ingest/bronze.py` build the table
name, the volume path, and the list of files not yet loaded. The
notebook does the read and the append.

CSV is read with schema inference off, so every field stays text. JSON
is read with `primitivesAsString`, so numbers and booleans stay text.
Nested JSON stays nested. `license` and `datasetKey` are columns in the
GBIF table and are kept under those names.

A GBIF download is a zip. Spark cannot read the table inside it. The
notebook extracts that one member (not the citation or rights file) to
`bronze-stage/` on the same volume, so the executors can read it, then
deletes the extract after the append. A local temp file would not be
visible to them. Manifests and pending JSON are not data files.

`_ingested_at` is `current_timestamp()`. For a file Spark reads in
place, `_source_file` is `_metadata.file_path`. For an unpacked zip it
is the volume path of the zip. `_metadata.file_path` would be the stage
file, and that file is gone on the next run, so the zip would be loaded
again.

Before the append, the notebook reads the `_source_file` values already
in the table and skips those paths. A `dbfs:` or `file:` prefix does not
make the same path look new. The write is `append` with `mergeSchema`,
so a new column in a later file is added and older rows leave it null.
The notebook does not overwrite and does not delete rows.

## Consequences

- A second run adds nothing when every data file is already in the table.
- Replacing a file at the same path does not refresh the rows. The open
  rainfall year is like that. A new path would be loaded.
- A failed GBIF extract can leave a file in `bronze-stage`. That folder
  is not a source, so the next run does not read it as data.
- The schema named in the config has to exist. The notebook does not
  create the catalog or the schema.
- The tests cover the config, the paths, and which files are still to
  load. They do not start Spark.
- This step does not add a job and does not build silver.
