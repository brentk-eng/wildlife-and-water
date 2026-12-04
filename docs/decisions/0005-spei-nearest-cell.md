# 0005. SPEI at the nearest cell

## Status

Accepted

## Context

The study compares frog and waterbird records with wetter or drier than
normal months. SPEI is the drought half of that comparison. SPEI-03 is
the seasonal scale. SPEI-12 is the longer drought. Both come from
SPEIbase, one global NetCDF per time scale, at 0.5 degree and one month.
Version 2.11 covers January 1901 through December 2024. Each file is
about 381 MB. There is no API key.

The rainfall series is already one point: the centroid in
`ingest/regions.yml`. Those centroids are wetland locations. They are
not the centre of the box. An area mean of SPEI would not line up with
that rainfall point. The boxes are hundreds of kilometres across, so a
mean would mix a lot of land, and coastal boxes include ocean cells
where SPEI is missing. The mean of a standardised index is also not the
index of the area.

Interpolating between cells would have the same problem at the coast,
and it would no longer be the number SPEIbase published.

## Decision

`ingest/spei.py` downloads the scales listed in `ingest/spei.yml` from
the URL template in that file. The shipped file is SPEIbase v2.11,
SPEI-03 and SPEI-12. The body is streamed to a temporary NetCDF in
chunks. It is not held in memory, and it is deleted after the extract,
including when the extract fails. A second scale is not downloaded until
the first file is gone. `*.nc` and `data/` are gitignored. The raw file
is not uploaded.

The reader is xarray with the h5netcdf engine. SPEIbase v2.11 is
NetCDF4, which is HDF5 with compression. The scipy NetCDF reader cannot
open that. The netCDF4 Python package needs the libnetcdf C library.
h5netcdf reads these files through h5py, which ships wheels. h5py is
a direct dependency because h5netcdf does not install it on its own.
xarray decodes the CF time axis (days since 1900-1-1 on the CRU
calendar) and selects one cell by name. The global cube is not loaded.

The cell is the nearest latitude and the nearest longitude on the axes
in the file. Distance on longitude folds into -180 to 180 and wraps at
the date line. When two cells are equally close, the lower coordinate
wins: the more southern cell, or the more western cell. A centroid
farther than half a grid step from every cell is an error, so a miss
does not silently stick to the edge of a wrong grid. The chosen cell is
printed with the CSV path.

Months before `study_start_year` are dropped. Later months are kept
through the last month in the file. v2.11 ends in December 2024, which
is before the current month, so the file's end is the end of the
extract. The month label is the calendar month of the file's time
coordinate.

The file's `_FillValue` and `missing_value`, and any non-finite value,
are written as an empty `spei` field. They are not stored as zero. If
the whole series at that cell is missing, no CSV is written.

The CSV is `data/spei/{region}/spei{scale}.csv` with columns `region`,
`month`, `scale`, and `spei`. One file is one region and one scale, so
`test` and `backfill` share a path. A file that is already there is
left alone. `--force` downloads that scale again and replaces it.
`test` is the one region and scale in the config. `backfill` is every
region and every configured scale. A scale whose files are all present
does not download.

The CSV is small enough for `ingest/upload.py`. Set
`DATABRICKS_VOLUME_BASE_PATH` to a folder such as `spei` and upload
`data/spei`. This step does not create a table.

SPEIbase is published under the Open Database License 1.0. The citation
and the share-alike note for a published extract are in
`docs/licences.md`.

## Consequences

- The number is the 0.5 degree cell at the centroid, not the mean of
  the wetland. Write-ups should not call it the region's average SPEI.
- A finished CSV stays put. Changing the start year or the SPEIbase URL
  needs `--force`, or the old file deleted.
- A full backfill downloads two files. A second run downloads none.
- The NetCDF is not in git and is not what the uploader sends.
- A published extract should stay under the ODbL, with the SPEIbase
  citation.
- The SPEIbase code repository says versions 2.6 through 2.12 converted
  potential evapotranspiration from a daily rate to a monthly total
  incorrectly, and that a corrected dataset will be published
  separately. This step uses the published v2.11 files. Pointing the
  URL at a later file is a config change.
- This step does not add a workflow and does not build the rainfall
  anomaly.
