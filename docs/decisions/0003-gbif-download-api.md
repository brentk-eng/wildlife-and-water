# 0003. Download occurrences, don't page the search API

## Status

Accepted

## Context

The study needs every georeferenced Anura and Anatidae record inside the six
boxes, from 2015 through the last full calendar year. The occurrence search
API answers "how many?" without an account. It does not answer "give me the
rows."

On 4 December 2026, `GET /v1/occurrence/search` with `limit=1` and
`offset=100000` returned a record. The same call with `offset=100001`
returned HTTP 400: `Max offset of 100001 exceeded: 100001 + 1`. Paging stops
once `offset + limit` passes 100,001. Two of the backfill slices are already
past that, using the same filters this client sends (taxon, box, year,
`hasCoordinate=true`, `hasGeospatialIssue=false`):

| Region | Anura 2015–2025 | Anatidae 2015–2025 |
| --- | ---: | ---: |
| Amazon basin | 5,029 | 3,121 |
| Mediterranean wetlands | 1,926 | 109,753 |
| Southern African wetlands | 505 | 32,129 |
| Eastern Australia | 7,562 | 9,635 |
| Prairie Potholes | 15,077 | 1,267,407 |
| Lower Mekong and Tonle Sap | 1,216 | 7,322 |

Those counts came from the public search API with `limit=0`. They will move
as GBIF indexes more records. The cap will not. A paged extract of the
Prairie Pothole ducks would be incomplete, and it would not come with a DOI.

The Okavango test slice (southern-african-wetlands, Anura, 2023) was 33
records both as a polygon and as a latitude/longitude range.

## Decision

`ingest/gbif.py` submits `POST /occurrence/download/request` and polls
`GET /occurrence/download/{key}`. The predicate is an AND of:

- `TAXON_KEY` from `ingest/regions.yml`
- `within`, an anti-clockwise WKT polygon of the region box
- `YEAR` from `greaterThanOrEquals` the start year through `lessThanOrEquals`
  the end year
- `HAS_COORDINATE` true
- `HAS_GEOSPATIAL_ISSUE` false

The polygon is one spatial predicate, which is the download API's spatial
filter. A clockwise ring would mean the outside of the box. The four
decimal-latitude and decimal-longitude comparisons are the search API's
shape; on the Okavango slice they returned the same count, and the download
uses the polygon.

The format is `SIMPLE_CSV`, set in `ingest/gbif.yml`. It is one zip of the
interpreted table (coordinates, date, taxon, dataset, basis of record,
licence). GBIF writes that table as tab-separated text. The zip is stored as
GBIF issued it, because the DOI refers to that file. A Darwin Core Archive
adds the verbatim table and multimedia, which these questions do not use.
`SIMPLE_PARQUET` has the same columns and can wait for a later warehouse
step. This step keeps the citable file.

`checklistKey` is omitted. The study frame stores backbone integer keys
(Anura 952, Anatidae 2986). Leaving the checklist unset is how the download
API selects that backbone. The Catalogue of Life checklist uses different
identifiers.

`sendNotification` is false. The body has no email address, and the client
does not read `GBIF_EMAIL`. Authentication is HTTP Basic from `GBIF_USER`
and `GBIF_PASSWORD`. The password is sent only to the API host. A redirect
to another host does not carry it.

Polling follows the waits in `ingest/gbif.yml`. `PREPARING`, `RUNNING`, and
`SUSPENDED` keep waiting. `SUCCEEDED` saves the zip and a manifest.
`FAILED`, `KILLED`, `CANCELLED`, and `FILE_ERASED` stop with an error and
save no zip. The manifest holds the download key, the DOI, the citation from
`GET /occurrence/download/{key}/citation`, and each dataset's title, DOI,
citation, and record count from
`GET /occurrence/download/{key}/datasets`.

Local names are `{output_dir}/{region}/{taxon}/{start}-{end}.zip` and a
sibling `.manifest.json`. The shipped output directory is `data/gbif`, and
`data/` is gitignored. A zip that is already there is left alone, and GBIF
is not called. After a request is accepted, a `.pending.json` holds the
download key. A later run keeps polling that key instead of asking for a
second DOI. `test` is the one slice in `gbif.yml` (the Okavango box, Anura,
2023). `backfill` is 6 regions × 2 taxa = 12 downloads, each covering the
whole year range, run one at a time with the pause in `gbif.yml`. While
fewer than 100 downloads are incomplete on the platform, GBIF allows one
user three of them. This client never has more than one in flight.

## Consequences

- A write-up cites the DOI in the manifest. Each row in the file keeps the
  licence of its source dataset. That licence is a column in the table.
- Running the command again after a zip is in place does not create another
  file or another GBIF request.
- An authenticated download was not run for this decision. It needs a GBIF
  username and password, and those are not in the repo.
- This step does not upload the zip to the volume and does not add a
  schedule.
- The search API with `limit=0` remains the way to preview a count. It is
  not the extract.
