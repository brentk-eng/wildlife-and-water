# 0004. Rainfall at the centroid, one year at a time

## Status

Accepted

## Context

The study compares frog and waterbird records with wetter or drier than
normal months. That needs a precipitation series for each of the six
wetland boxes, from 2015 through the latest full month. Two ways to get
it from ERA5 are on the table.

An area average would summarise the whole box. The boxes are hundreds of
kilometres across, and ERA5's grid is 0.25° (about 25 km), so a box is
many cells. Open-Meteo's archive API is a point API. Averaging the box
would mean a grid of points, or a different dataset (CHIRPS, or a CDS
field). SPEI and CHIRPS are later pulls. This pull is the Open-Meteo
ERA5 series only.

The other choice is one point. `ingest/regions.yml` already has a
centroid inside each box, checked by the loader.

A second choice is how to slice time. One request from 2015 through
today is a single file that changes every month. A closed year and the
open year would live in the same file, so a re-run could not leave the
closed years alone.

## Decision

`ingest/open_meteo.py` requests ERA5 daily `precipitation_sum` from
`https://archive-api.open-meteo.com/v1/archive`, one request per region
per year, at that region's centroid. The endpoint, the variable,
`model: era5`, the timezone, and the rate settings are
`ingest/open_meteo.yml`. There is no API key.

The model is ERA5, not the default best-match blend. Best match uses
ERA5 for older days and ECMWF IFS for recent ones, so the open year
would mix two systems. ERA5 is one reanalysis from 1940. It is published
with about a five-day delay. The client stops at the end of the last
full month. The last days of that month can still be null until ERA5
catches up. Nulls are stored as null, not as zero.

The timezone is GMT. A daily sum is the total over that timezone's day.
Local midnights differ by region, so "1 January" would not be the same
24 hours in the Amazon and in Doñana. GMT is one clock, and it does not
observe daylight saving. It is not the hydrological day of each wetland.

On 4 December 2026 a five-day request for the Okavango centroid returned
`X-RateLimit-Cost: 1`. A 365-day request returned `2.607143`, which is
`365 / 14 / 10`. A 100-day request still cost 1, so a request counts as
at least one call, and otherwise as `days / 14 / 10` for one location
and one variable. The free caps are 600 calls per minute, 5,000 per
hour, and 10,000 per day. The client waits one second between requests,
retries HTTP 429 and 5xx with backoff (and honours `Retry-After` up to
the configured cap), and refuses a run that would pass a cap before it
sends anything. It does not spread one run across hours.

Files are `data/open_meteo/{region}/{year}.json`. `data/` is gitignored.
A year whose window ends on 31 December is skipped when the file exists
and its `end_date` is that 31 December. The open year is always
requested again, even when a file is already there: a new month extends
the window, and a null at the tail can fill in without the end date
moving. A file written while the year was open does not block the full
year later, because its `end_date` is not 31 December. The next run
replaces it. A second run with the same window and the same API body
writes the same bytes. The file does not store the API's generation
time.

On 4 December 2026 the Okavango centroid (`-19.28`, `22.9`) came back as
the grid cell `-19.25`, `23.0`, elevation 960 m. The file records both
the requested point and that cell.

The 1991-2020 normal is not part of this pull. The anomaly needs it, and
it is a later change. This step does not upload the files and does not
add a workflow.

## Consequences

- The number is the ERA5 cell at the centroid, not the mean of the
  wetland. Write-ups should not call it the region's rainfall. A later
  CHIRPS pull can be the area field.
- A closed year stays put. The open year changes when the command runs
  again. Running it twice in the same month re-downloads only that open
  year, six requests on a full backfill.
- On 4 December 2026 the backfill is 6 regions × 12 years = 72 requests.
  The day counts sum to 4,352 per region, and `4,352 × 6 / 140 = 26,112
  / 140`, about 186.51 calls. That is under the daily cap. A repeat run
  in that same month re-fetches the six open years, about 14.31 calls.
- The JSON file holds the daily rows, the unit, and the attribution.
  The README has the credit to put next to any figure drawn from it.
