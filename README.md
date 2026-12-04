# Wildlife and Water

This project looks at frogs and waterbirds (the duck family, Anatidae) across six wetland regions from 2015 to now, set against rainfall and drought. It uses GBIF occurrence records together with rainfall anomalies and SPEI drought measures, and looks for correlation, not cause.

Each question below is a dashboard page:

1. How have recorded occurrences of frogs and waterbirds changed by region, year, and season, after allowing for observer effort?
2. In each region, do wetter or drier than normal months (measured as a rainfall anomaly and as SPEI drought) coincide with more or fewer records, and is there a lag of a month or two?
3. Do waterbird seasonal peaks line up with wet-season rainfall or wetland filling?
4. Are amphibian records more tightly coupled to rainfall and drought than waterbird records?
5. How good is the data: licence mix, coordinate uncertainty, basis of record, and changing observer effort?

## Project layout so far

```
ingest/regions.yml    six wetland regions, two species groups, study start year
ingest/volume.yml     Unity Catalog catalog, schema, volume, and folder
ingest/config.py      loads those files into typed objects and validates them
ingest/upload.py      uploads a local file or a small directory to the volume
fixtures/sample/plumbing_smoke.csv
                      a test file for the upload, not study data
tests/test_config.py  loader tests, including bad boxes and duplicate slugs
tests/test_upload.py  upload tests; the Databricks client is mocked
pyproject.toml        Python 3.11+ metadata, ruff, and pytest
.github/workflows/ci.yml
.github/workflows/plumbing.yml
docs/decisions/0001-config-driven-regions.md
docs/decisions/0002-upload-via-files-api.md
```

Regions, taxon keys, and the start year are not hardcoded in Python. The
loader reads `ingest/regions.yml` unless you pass another path. The volume
the uploader writes to is `ingest/volume.yml`. Change the names in that
file, or override them with the environment variables in `.env.example`.
Why the boxes live in config is written up in
`docs/decisions/0001-config-driven-regions.md`. Why the upload uses the SDK
Files API is `docs/decisions/0002-upload-via-files-api.md`.

## Run checks locally

Python 3.11 or newer.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev]"
ruff check .
ruff format --check .
pytest
```

## Databricks setup

This step checks that a small file can be uploaded into a Unity Catalog
volume, from your machine and from GitHub Actions. The file is
`fixtures/sample/plumbing_smoke.csv`. It is a test file, not study data.
Use the virtualenv from the section above.

### Create the volume

In Databricks Free Edition, create these three objects. The names match
`ingest/volume.yml`.

1. Log in, then click Catalog in the sidebar.
2. Create a catalog named `wildlife_water`.
3. Open that catalog and create a schema named `ingest`.
4. Open that schema, choose Create, then Volume. Name the volume `landing`
   and leave it as a managed volume.

The upload writes the sample file to:

`/Volumes/wildlife_water/ingest/landing/plumbing/plumbing_smoke.csv`

`plumbing` is a folder inside the volume. You do not create it by hand.
The uploader creates the folder.

If Catalog will not let you create a catalog, create the schema and the
volume under a catalog you already have, and set the override variables
below to those names. Free Edition already has a workspace catalog and a
`default` schema, and you can create the volume there.

### Create the GitHub Actions secrets

On GitHub, open this repository's Settings, then Secrets and variables,
then Actions, then New repository secret. Create these two. Type the
values only there. Do not put them in the repo, in a workflow file, or in
a commit.

- `DATABRICKS_HOST`, the workspace URL, starting with `https://`.
- `DATABRICKS_TOKEN`, a personal access token. In Databricks: your profile
  picture, then Settings, then Developer, then Access tokens. Give the
  token an expiry date.

The volume names usually do not need secrets. They live in
`ingest/volume.yml`. Set repository variables on the same Actions page,
under Variables, or export them in your shell, only when the names differ:

- `DATABRICKS_CATALOG`
- `DATABRICKS_SCHEMA`
- `DATABRICKS_VOLUME`
- `DATABRICKS_VOLUME_BASE_PATH`

Leave a variable unset to keep the value from the file. An empty value
does the same.

### Run the workflow

Open the Actions tab, choose Plumbing, then Run workflow. Pick the branch
that contains this workflow (`main` once it is merged). It does not run on
push, and it has no timer. When it finishes, open Catalog, then
`wildlife_water`, then `ingest`, then the `landing` volume, then the
`plumbing` folder. The sample file is there. Run the workflow again and
the upload is skipped, because the file is already there.

### Run the same upload locally

```bash
cp .env.example .env
# Fill in DATABRICKS_HOST and DATABRICKS_TOKEN. Leave the other names blank
# unless the volume you created uses different names.
set -a
source .env
set +a
python -m ingest.upload fixtures/sample/plumbing_smoke.csv
```

Add `--overwrite` to replace the file. Without that flag, a second run
skips it and still exits successfully.

To upload every file in a folder:

```bash
python -m ingest.upload fixtures/sample
```
