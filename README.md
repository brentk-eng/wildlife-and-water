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
ingest/gbif.yml       GBIF download URL, format, poll waits, and the test slice
ingest/gbif.py        downloads occurrences and writes a zip plus a DOI manifest
ingest/volume.yml     Unity Catalog catalog, schema, volume, and folder
ingest/config.py      loads those files into typed objects and validates them
ingest/upload.py      uploads a local file or a small directory to the volume
fixtures/sample/plumbing_smoke.csv
                      a test file for the upload, not study data
tests/test_config.py  loader tests, including bad boxes and duplicate slugs
tests/test_upload.py  upload tests; the Databricks client is mocked
tests/test_gbif.py    download tests; GBIF HTTP is mocked
pyproject.toml        Python 3.11+ metadata, ruff, and pytest
.github/workflows/ci.yml
.github/workflows/plumbing.yml
docs/decisions/0001-config-driven-regions.md
docs/decisions/0002-upload-via-files-api.md
docs/decisions/0003-gbif-download-api.md
```

Regions, taxon keys, and the start year are not hardcoded in Python. The
loader reads `ingest/regions.yml` unless you pass another path. The volume
the uploader writes to is `ingest/volume.yml`. Change the names in that
file, or override them with the environment variables in `.env.example`.
The GBIF client reads `ingest/gbif.yml` for the URL, the format, and how
long to wait. Why the boxes live in config is written up in
`docs/decisions/0001-config-driven-regions.md`. Why the upload uses the SDK
Files API is `docs/decisions/0002-upload-via-files-api.md`. Why the download
uses the occurrence download API is
`docs/decisions/0003-gbif-download-api.md`.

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

## GBIF ingest

This step downloads occurrence records from GBIF into `data/gbif/`. The
files stay on the machine that runs the command. Nothing here uploads them
to the volume, and nothing here runs on a schedule.

GBIF's occurrence search stops paging once `offset + limit` passes 100,001
records. The client uses the download API instead, which builds a zip in
the background and assigns it a DOI. The reason is written up in
`docs/decisions/0003-gbif-download-api.md`.

The zip format is `SIMPLE_CSV` (`ingest/gbif.yml`). It is the interpreted
occurrence table, with coordinates, date, taxon, dataset, basis of record,
and the record licence. GBIF writes that table as tab-separated text inside
the zip. The file is kept as GBIF issued it, because the DOI refers to that
zip.

### What you need

Create a free account at gbif.org. The download API signs in with the
username and the password of that account. The username is not your email.

Copy the names from `.env.example` into `.env` and fill in the two GBIF
values. The names are:

- `GBIF_USER`
- `GBIF_PASSWORD`

The client does not send a notification email, so there is no email
variable to set. Do not commit `.env`.

### Test download

From the repo root, with the virtualenv from "Run checks locally":

```bash
set -a
source .env
set +a
python -m ingest.gbif test
```

`test` reads one slice from `ingest/gbif.yml`: the Okavango box
(`southern-african-wetlands`), Anura (taxonKey 952), and the year 2023.
That is one GBIF request. When it finishes, the files are:

```
data/gbif/southern-african-wetlands/anura/2023-2023.zip
data/gbif/southern-african-wetlands/anura/2023-2023.manifest.json
```

`data/` is listed in `.gitignore`. The manifest holds the download key, the
DOI, the citation sentence, and each source dataset's title, DOI, and
citation. Cite the DOI in the manifest (`doi` and `citation`) whenever the
download is used.

Run the same command again. The zip is already there, so the client does
not ask GBIF for another one and does not write a second file.

### Full backfill

```bash
python -m ingest.gbif backfill
```

`backfill` is every region and every taxon in `ingest/regions.yml`, from
the study start year (2015) through the latest full calendar year. The end
year is the year before the day you run the command, so the year still in
progress stays out of the extract.

That is 6 regions × 2 taxa = 12 downloads. Each download covers the whole
year range, so the backfill stays at 12 requests. They run one at a time.
While fewer than 100 downloads are incomplete on the platform, GBIF allows
one user three of them. One request in flight stays inside that cap.
`pause_between_requests_seconds` in `ingest/gbif.yml` is the gap between
requests. The status check starts at `poll_initial_seconds` and doubles
until `poll_max_seconds`. A download that is still running at
`poll_timeout_seconds` stops this command and leaves a `.pending.json`
beside the path. The next run continues that same GBIF request instead of
asking for a new DOI.

A request that fails leaves no zip. Delete a finished zip if you want a
fresh download. That new download gets a new DOI. Write the new DOI into
anything that cited the old one.

### Licence

Each record keeps the licence of the dataset that published it. GBIF
datasets use CC0, CC BY, or CC BY-NC. The licence is a column in the
downloaded table. CC BY-NC records are not for commercial use. The download
as a whole has its own DOI, and that DOI has to be cited. The manifest
stores the citation GBIF returned for the download and the citation for
each dataset in it.
