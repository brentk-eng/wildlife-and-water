# 0002. Upload via the SDK Files API

## Status

Accepted

## Context

The study frame is in config. The next thing to prove is that a file can
leave this repo and land in the warehouse, both from a laptop and from
GitHub Actions. Unity Catalog volumes are the file location Databricks
expects now. The older DBFS paths are not where later ingests will write.

The check has to be safe to run twice. Actions should not receive the
Databricks token on every pull request, and the tests should not call the
workspace.

## Decision

`ingest/upload.py` uploads with the Databricks SDK for Python, through
`WorkspaceClient.files` (the Files API). The remote path is

`/Volumes/<catalog>/<schema>/<volume>/<base_path>/<file>`

and those four names come from `ingest/volume.yml`. `DATABRICKS_CATALOG`,
`DATABRICKS_SCHEMA`, `DATABRICKS_VOLUME`, and
`DATABRICKS_VOLUME_BASE_PATH` override the file when they are non-empty.
The host and token come only from `DATABRICKS_HOST` and
`DATABRICKS_TOKEN`.

The SDK replaces an existing file when `overwrite` is omitted. This
uploader always passes the flag. The default is to leave an existing file
in place and exit successfully. `--overwrite` replaces it. A second run
of either mode succeeds.

`.github/workflows/plumbing.yml` is `workflow_dispatch` only. It installs
the project and runs `python -m ingest.upload` on
`fixtures/sample/plumbing_smoke.csv`. That file is a test file, not study
data. Pull-request CI stays the lint and unit tests, which mock the client.

## Consequences

- Re-running the workflow after the sample file is already there skips the
  upload instead of failing or silently replacing it.
- The unit tests never open a network connection to Databricks.
- A real upload still needs a volume and a personal access token. Those
  stay in Databricks and in GitHub Actions secrets, not in the repo.
- Large files are covered in
  `docs/decisions/0008-stream-large-uploads.md`. The size cap lives in
  `ingest/volume.yml`, and the open file is streamed to the Files API.
- This step does not create tables and does not run dbt.
