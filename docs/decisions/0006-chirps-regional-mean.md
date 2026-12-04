# 0006. CHIRPS as a regional mean

## Status

Accepted

## Context

The study compares frog and waterbird records with wetter or drier than
normal months, and asks whether waterbird peaks line up with wet-season
rainfall over the wetland. Two rainfall series are easy to confuse.

ERA5, from Open-Meteo, is one point: the centroid in `ingest/regions.yml`.
The archive API returns a point, and that choice is
`docs/decisions/0004-centroid-points-per-year.md`. SPEI is the nearest
cell to the same point, not a mean of the box. A mean of a standardised
index is not the index of the area, and coastal boxes include ocean
cells where SPEI is missing. That choice is
`docs/decisions/0005-spei-nearest-cell.md`.

CHIRPS v3.0 is different. It is rainfall in millimetres on a 0.05 degree
land grid, from 1981 to near the present, published as one global
GeoTIFF a month. The file is about 22 MB. There is no account. A
centroid would throw away the field and would not match the ERA5 point
anyway: the grids differ, and the centroid was picked as a wetland
location, not as the centre of the box. The boxes are the study regions.
A mean of the cells inside the box is the rainfall of that region.

## Decision

`ingest/chirps.py` downloads the monthly global GeoTIFF named by
`ingest/chirps.yml`, from January of `study_start_year` through the
latest published month. The newest month is found by a HEAD request,
walking back from the latest full month, at most `lookback_months`.
The body is written to a temporary file and deleted after the means,
including when a mean fails. `*.tif` and `data/` are gitignored. The
raster is not uploaded.

The reader is rasterio, which can read a window of a GeoTIFF without
loading the globe. A cell counts when its centre lies inside the closed
bounding box. A cell that only overlaps the edge does not. The
GeoTIFF does not tag a missing value. Cells equal to `nodata` in the
config, and non-finite values, are ignored, not stored as zero.
`n_cells` is the
count that entered the mean. If none remain, that region gets no row
for the month.

One file is one month for every region that still needs it. The CSV is
`data/chirps/{region}/monthly.csv` with columns `region`, `month`,
`precip_mm`, and `n_cells`. `month` is `YYYY-MM`. A month already in
the file is left alone, so a second run only fetches months that are
new. `--force` fetches the planned months again and replaces those
rows. `test` is the one region and the newest `test_months` in the
config. `backfill` is every region and every month in the window.

The CSV is small enough for `ingest/upload.py`. Set
`DATABRICKS_VOLUME_BASE_PATH` to `chirps` and upload `data/chirps`.
This step does not create a table.

CHIRPS3 is in the public domain. The citation is in `docs/licences.md`.

## Consequences

- The number is the mean of the land cells inside the box, not the
  centroid and not the ERA5 series. Write-ups should not treat them as
  the same rainfall.
- Ocean and missing cells drop out, so a coastal box is wetter or drier
  than a mean that filled those cells with zero. `n_cells` says how
  many cells were used.
- A finished month stays put. Changing the start year needs `--force`,
  or the old rows deleted.
- A full backfill downloads one GeoTIFF per month. A second run
  downloads none. The rasters are not in git and are not what the
  uploader sends.
- This step does not add a workflow and does not build the rainfall
  anomaly.
