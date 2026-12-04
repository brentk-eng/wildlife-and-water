# 0001. Regions live in config

## Status

Accepted

## Context

Later jobs will all use the same six wetland regions: GBIF occurrence
downloads for Anura and Anatidae, rainfall and SPEI extracts, and the
warehouse models that join them. The boxes are a judgment. They are tighter
than the biome or basin names, because a full Mediterranean rim or a full
Amazon basin would pull in far more Anatidae records than the wetlands we
want to study. Those judgments will be revised as download sizes become
clear, and they should change in one place.

## Decision

The study frame lives in `ingest/regions.yml`: region slug, display name,
bounding box, and centroid; the two species groups (Anura taxonKey 952,
Anatidae taxonKey 2986); and the study start year, 2015. `ingest/config.py`
loads that file into dataclasses and rejects a box whose edges are reversed,
a coordinate off the Earth, a centroid outside its box, or a repeated slug.
Callers pass a path when they want a different file. Python code does not
contain the coordinates, taxon keys, or start year.

## Consequences

- A bad box fails in the loader, before a download or an extract is built.
- Changing a region does not require a code change. It does require the
  loader tests to keep passing, including the check that the shipped file
  has six regions and two species groups.
- A rectangle cannot hug an irregular wetland. The comments in
  `regions.yml` record what each box includes and what it leaves out.
- SQL linting is not part of this decision. sqlfluff and `dbt parse` wait
  until there is SQL.
