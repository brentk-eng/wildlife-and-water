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
ingest/open_meteo.yml Open-Meteo archive URL, ERA5 variable, timezone, rate limits
ingest/open_meteo.py  daily precipitation at each region centroid, one year at a time
ingest/spei.yml       SPEIbase version, file URL, scales, and the test slice
ingest/spei.py        monthly SPEI at each region centroid
ingest/chirps.yml     CHIRPS v3 monthly GeoTIFF URL, file name, test slice
ingest/chirps.py      monthly rainfall mean inside each region box
ingest/volume.yml     Unity Catalog catalog, schema, volume, folder, size cap
ingest/config.py      loads those files into typed objects and validates them
ingest/upload.py      uploads a local file or directory to the volume
ingest/bronze.py      table names, volume paths, and which files are not loaded
databricks/bronze.yml catalog, schema, volume, and one source per table
databricks/01_bronze.py
                      notebook that appends those files to bronze tables
fixtures/sample/plumbing_smoke.csv
                      a test file for the upload, not study data
tests/test_config.py  loader tests, including bad boxes and duplicate slugs
tests/test_upload.py  upload tests; the Databricks client is mocked
tests/test_gbif.py    download tests; GBIF HTTP is mocked
tests/test_open_meteo.py
                      rainfall tests; Open-Meteo HTTP is mocked
tests/test_spei.py    drought tests; SPEI HTTP is mocked, NetCDF is synthetic
tests/test_chirps.py  rainfall-mean tests; CHIRPS HTTP is mocked, GeoTIFF is synthetic
tests/test_bronze.py  bronze helper tests; Spark is not started
pyproject.toml        Python 3.11+ metadata, ruff, and pytest
.github/workflows/ci.yml
.github/workflows/plumbing.yml
docs/decisions/0001-config-driven-regions.md
docs/decisions/0002-upload-via-files-api.md
docs/decisions/0003-gbif-download-api.md
docs/decisions/0004-centroid-points-per-year.md
docs/decisions/0005-spei-nearest-cell.md
docs/decisions/0006-chirps-regional-mean.md
docs/decisions/0007-bronze-skip-loaded-files.md
docs/decisions/0008-stream-large-uploads.md
docs/licences.md      SPEI, GBIF, Open-Meteo, and CHIRPS credits
```

Regions, taxon keys, and the start year are not hardcoded in Python. The
loader reads `ingest/regions.yml` unless you pass another path. The volume
the uploader writes to is `ingest/volume.yml`. Change the names in that
file, or override them with the environment variables in `.env.example`.
The GBIF client reads `ingest/gbif.yml` for the URL, the format, and how
long to wait. The rainfall client reads `ingest/open_meteo.yml` for the
archive URL, the ERA5 variable, the timezone, and the rate limits. The
drought client reads `ingest/spei.yml` for the SPEIbase URL and the time
scales. The CHIRPS client reads `ingest/chirps.yml` for the monthly
GeoTIFF URL and the file name. Why the boxes live in config is written
up in `docs/decisions/0001-config-driven-regions.md`. Why the upload uses
the SDK Files API is `docs/decisions/0002-upload-via-files-api.md`. Why a
large file is streamed is `docs/decisions/0008-stream-large-uploads.md`.
Why the download uses the occurrence download API is
`docs/decisions/0003-gbif-download-api.md`. Why rainfall is the centroid,
one year at a time, is `docs/decisions/0004-centroid-points-per-year.md`.
Why SPEI is the nearest cell, and why the NetCDF is deleted, is
`docs/decisions/0005-spei-nearest-cell.md`. Why CHIRPS is the mean of the
box, and why the GeoTIFF is deleted, is
`docs/decisions/0006-chirps-regional-mean.md`. Why bronze skips a file it
has already loaded is `docs/decisions/0007-bronze-skip-loaded-files.md`.
The citations are in `docs/licences.md`.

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

## Rainfall ingest

This step downloads ERA5 daily precipitation for each region centroid
into `data/open_meteo/`. The files stay on the machine that runs the
command. Nothing here uploads them, and nothing here runs on a schedule.
The CHIRPS regional mean is a separate step, below. The 1991-2020
normal, which the rainfall anomaly will need, is not requested here.

The series is one point, not the average of the wetland box. Open-Meteo's
archive API returns a point, and ERA5's grid is about 25 km, while the
boxes are much larger. The point is the centroid in `ingest/regions.yml`.
Each request is one region and one calendar year, so a finished year can
be skipped and the open year can be fetched again. The reason is written
up in `docs/decisions/0004-centroid-points-per-year.md`.

The variable is `precipitation_sum`, the model is `era5`, and the
timezone is GMT, all set in `ingest/open_meteo.yml`. GMT makes a date
the same UTC day in every region. There is no API key. The free tier is
non-commercial.

### Test download

From the repo root, with the virtualenv from "Run checks locally":

```bash
python -m ingest.open_meteo test
```

`test` reads one slice from `ingest/open_meteo.yml`: the Okavango box
(`southern-african-wetlands`) and the year 2023. That is one request.
2023 is a finished year, so the file has one row per day (365 rows).
When it finishes, the file is:

```
data/open_meteo/southern-african-wetlands/2023.json
```

`data/` is listed in `.gitignore`. Run the same command again. The file
already ends on 31 December, so the client does not call Open-Meteo and
does not write a second file.

### Full backfill

```bash
python -m ingest.open_meteo backfill
```

`backfill` is every region in `ingest/regions.yml`, from the study start
year (2015) through the end of the latest full month. On 4 December 2026
that window is 1 January 2015 through 30 November 2026. Years 2015-2025
are whole calendar years. 2026 stops at 30 November, because December is
not over.

That is 6 regions × 12 years = 72 requests. They run one at a time, with
`pause_between_requests_seconds` (one second) between them.

Open-Meteo counts a long request as several calls. For one location and
one variable the weight is `max(1, days / 14 / 10)`. A request shorter
than 140 days still counts as 1. Every window in this backfill is longer
than that, so the floor does not change the total. Day counts from 2015
through November 2026 sum to 4,352 per region (eight 365-day years, three
366-day years, and 334 days in 2026). The backfill is:

`4,352 × 6 / 140 = 26,112 / 140`

which is 186.51 calls. The free caps, set in `ingest/open_meteo.yml`, are
600 calls per minute, 5,000 per hour, and 10,000 per day. 186.51 is under
all three. The one-second pause keeps the run near 60 requests a minute,
about 156 weighted calls a minute. A run that would pass a cap stops
before any request. The client does not spread a run across hours.

On HTTP 429 or 5xx the client sleeps `retry_initial_seconds` (2 seconds)
and doubles the wait up to `retry_max_seconds`, for `retry_max_attempts`
tries including the first. A `Retry-After` header on a 429 is used when
it asks for longer, and it is capped at `retry_max_seconds`.

A finished year is skipped when `{region}/{year}.json` exists and its
`end_date` is 31 December of that year. The open year is always
downloaded again, even if the file is already there. A new month extends
the window, and ERA5's delay of about five days can leave the last days
null until a later run fills them. Nulls are stored as null, not as zero.
A file written while the year was still open does not block the full
year: its `end_date` is not 31 December, so the next run replaces it.
Running the command twice without a change in the window writes the same
bytes. Delete a file if you want that year fetched again.

### File format

Each region-year is one JSON file. A row is `date` and
`precipitation_sum`. The same file holds the unit (`mm`), the centroid
that was requested, the ERA5 grid cell Open-Meteo returned, the model,
the timezone, and the attribution. A CSV would repeat that credit on
every row or need a second file, and the skip rule is one file per year.
The series is at most 366 rows. Keys are sorted and the API's generation
time is left out, so a second download of the same days is the same file.

### Attribution

Open-Meteo offers the archive under CC BY 4.0. ERA5 is the ECMWF
reanalysis produced for the Copernicus Climate Change Service. The same
text is copied into every file from `ingest/open_meteo.yml`:

> Weather data by Open-Meteo.com (https://open-meteo.com/), CC BY 4.0
> (https://creativecommons.org/licenses/by/4.0/). ERA5 is the ECMWF
> reanalysis for the Copernicus Climate Change Service (Hersbach et al.
> 2023, https://doi.org/10.24381/cds.adbb2d47). Daily precipitation at
> the region centroid, taken from the grid cell the API returns.
> Contains modified Copernicus Climate Change Service information.
> Neither the European Commission nor ECMWF is responsible for any use
> that may be made of the Copernicus information or data it contains.

Put that credit next to any figure drawn from these files. The daily
values are the grid cell at the centroid, not the mean of the wetland.

## SPEI ingest

This step downloads SPEIbase v2.11 and writes a monthly drought series
for each region centroid into `data/spei/`. SPEI-03 is the seasonal
scale. SPEI-12 is the longer drought. The files on the server are global
NetCDF, about 381 MB each. The client streams each one to a temporary
file, reads the nearest grid cell to the centroid, writes a CSV, and
deletes the NetCDF. Nothing here creates a table, and nothing here runs
on a schedule.

The point is the centroid in `ingest/regions.yml`, the same point as the
rainfall series. It is not the average of the wetland box. The grid is
0.5 degree. When two cells are the same distance away, the more southern
or more western cell is used. A fill value or a non-finite value is an
empty `spei` field, not a zero. Months before the study start year are
left out. The reason is written up in
`docs/decisions/0005-spei-nearest-cell.md`.

There is no API key. The URL, the scales, and the test slice are
`ingest/spei.yml`. The licence is the Open Database License 1.0. The
citation and the share-alike note for a published extract are in
`docs/licences.md`.

The published v2.11 files are the ones this step downloads. The SPEIbase
code repository says versions 2.6 through 2.12 converted potential
evapotranspiration from a daily rate to a monthly total incorrectly, and
that a corrected dataset will be published separately. Switching to that
file is a change to the URL in the config.

### Test extract

From the repo root, with the virtualenv from "Run checks locally":

```bash
python -m ingest.spei test
```

`test` reads one slice from `ingest/spei.yml`: the Okavango box
(`southern-african-wetlands`) and SPEI-03. That still downloads the
global SPEI-03 file, then keeps one region. When it finishes, the file is:

```
data/spei/southern-african-wetlands/spei03.csv
```

`data/` is listed in `.gitignore`, and so is `*.nc`. The CSV columns are
`region`, `month`, `scale`, and `spei`. `month` is `YYYY-MM`. `scale` is
`3` or `12`. Run the same command again. The CSV is already there, so
the client does not download the NetCDF again.

### Full extract

```bash
python -m ingest.spei backfill
```

`backfill` is every region in `ingest/regions.yml` and every scale in
`ingest/spei.yml`, from the study start year (2015) through the last
month in the file. SPEIbase v2.11 runs from January 1901 through
December 2024, so the extract is January 2015 through December 2024.

That is two downloads, one per scale. Each download is read once, for
every region that does not already have a CSV. The NetCDF is deleted
before the next scale starts. A second run downloads nothing.

Add `--force` to replace the CSVs. Delete a CSV, or pass `--force`,
after changing the start year or the SPEIbase URL.

### Upload the CSV

The CSVs are what this step keeps. The NetCDF is already gone, so the
upload sends the CSVs. To put them in the volume, set the folder and run
the same command as the plumbing check:

```bash
DATABRICKS_VOLUME_BASE_PATH=spei python -m ingest.upload data/spei
```

That needs the Databricks host and token from the setup section above.
A second run skips files that are already in the volume. This does not
create a table. The bronze notebook below reads the folder.

## CHIRPS ingest

This step downloads CHIRPS v3.0 monthly rainfall and writes the mean
inside each region box to `data/chirps/{region}/monthly.csv`. The files
on the server are global GeoTIFFs, about 22 MB each. The client writes
each one to a temporary file, reads the cells inside the box, writes
the means, and deletes the GeoTIFF. Nothing here creates a table, and
nothing here runs on a schedule.

The value is the mean of the cells whose centres sit inside the
bounding box in `ingest/regions.yml`. It is not the centroid. SPEI
stays the nearest cell; that choice is separate. The GeoTIFF does not
tag its missing value. Ocean cells are the `nodata` number in
`ingest/chirps.yml`, and that number is left out of the mean and out
of `n_cells`. A cell that only overlaps the edge of the box is left
out. The reason is
`docs/decisions/0006-chirps-regional-mean.md`.

There is no account. The URL and the file name are `ingest/chirps.yml`.
The data are in the public domain. The citation is in
`docs/licences.md`. The 1991-2020 normal is not part of this step.

### Test download

From the repo root, with the virtualenv from "Run checks locally":

```bash
python -m ingest.chirps test
```

`test` reads `ingest/chirps.yml`: the Okavango box
(`southern-african-wetlands`) and the newest `test_months` published
months (two). Each month is still a global file. When it finishes, the
file is:

```
data/chirps/southern-african-wetlands/monthly.csv
```

`data/` is listed in `.gitignore`, and so is `*.tif`. The CSV columns
are `region`, `month`, `precip_mm`, and `n_cells`. `month` is
`YYYY-MM`. `precip_mm` is millimetres. Run the same command again. Those
months are already in the CSV, so the client does not download them
again.

### Full backfill

```bash
python -m ingest.chirps backfill
```

`backfill` is every region in `ingest/regions.yml`, from January of the
study start year (2015) through the latest published month. The client
starts at the latest full month and walks back until a file answers,
at most `lookback_months` (six). On 4 December 2026 the newest file was
October 2026. November returned 404. January 2015 through October 2026
is 142 months.

That is one download per month, shared by every region that does not
already have the month. A region that already has it is not rewritten.
About 22 MB each, so a full backfill moves about 3 GB and does not keep
it. `pause_between_downloads_seconds` (one second) sits between files.
A second run downloads nothing.

Add `--force` to fetch the planned months again and replace those rows.
Delete a CSV, or pass `--force`, after changing the start year or the
CHIRPS URL.

### Upload the CSV

The CSVs are what this step keeps. The GeoTIFF is already gone, so the
upload sends the CSVs. To put them in the volume, set the folder and run
the same command as the plumbing check:

```bash
DATABRICKS_VOLUME_BASE_PATH=chirps python -m ingest.upload data/chirps
```

That needs the Databricks host and token from the setup section above.
A second run skips files that are already in the volume. This does not
create a table. The bronze notebook below reads the folder.

## Bronze tables

This step reads the files already in the volume and appends them to
Delta tables, one table per source. It does not download anything, and
it does not clean or cast the columns. Duplicates are left for silver.

The notebook is `databricks/01_bronze.py`. The names it uses are in
`databricks/bronze.yml`. A re-run skips a file whose path is already in
the table. That choice is written up in
`docs/decisions/0007-bronze-skip-loaded-files.md`.

### Create the schema

In Catalog, open the catalog from the setup section (`wildlife_water`
unless you overrode it) and create a schema named `bronze`. The notebook
does not create the catalog or the schema. The volume is the `landing`
volume from that same setup. The notebook creates `bronze-stage` on that
volume while it unpacks a GBIF zip, then removes the extract.

### Put the files in the volume

From the machine that has the downloads, with `DATABRICKS_HOST` and
`DATABRICKS_TOKEN` set as in the setup section:

```bash
DATABRICKS_VOLUME_BASE_PATH=spei python -m ingest.upload data/spei
DATABRICKS_VOLUME_BASE_PATH=open_meteo python -m ingest.upload data/open_meteo
DATABRICKS_VOLUME_BASE_PATH=chirps python -m ingest.upload data/chirps
DATABRICKS_VOLUME_BASE_PATH=gbif python -m ingest.upload data/gbif
```

The uploader skips a file that is already there. A large file prints its
size before the transfer. The cap is `max_file_bytes` in
`ingest/volume.yml` (5 GiB). A file over that cap stops the run.
`DATABRICKS_VOLUME_MAX_FILE_BYTES` overrides the cap when it is set. The
GBIF folder also holds a manifest JSON and, while a download is still
running, a pending JSON. Bronze does not load those.

Open-Meteo writes JSON. SPEI and CHIRPS write CSV. GBIF writes a zip; the
table inside it is tab-separated. The bronze load keeps every column,
including GBIF `license` and `datasetKey`.

### Run the notebook

Add this repo as a Git folder in the workspace, or import the repo files
and keep the same folders. Open `databricks/01_bronze` and run it on
serverless compute.

Leave the widgets blank to use `databricks/bronze.yml`. Set one only when
a name in that file is not the name you created. Leave `project_root`
blank when the notebook runs from the repo. Set it to the workspace path
of the repo root if the notebook cannot see `ingest/`. Leave `config_path`
blank to use `databricks/bronze.yml`.

The tables are `wildlife_water.bronze.gbif`,
`wildlife_water.bronze.open_meteo`, `wildlife_water.bronze.chirps`, and
`wildlife_water.bronze.spei`. Each row has the file's own columns, plus
`_ingested_at` and `_source_file`. For a CSV or a JSON file,
`_source_file` is the path Spark read. For a GBIF zip, it is the path of
the zip.

Run the notebook again. Files already listed in `_source_file` are
skipped. The tables are append-only. Uploading a new file and running
the notebook again appends that file only. Replacing a file at the same
path does not change the rows already loaded.
