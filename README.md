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
ingest/config.py      loads that file into typed objects and validates it
tests/test_config.py  loader tests, including bad boxes and duplicate slugs
pyproject.toml        Python 3.11+ metadata, ruff, and pytest
.github/workflows/ci.yml
docs/decisions/0001-config-driven-regions.md
```

Regions, taxon keys, and the start year are not hardcoded in Python. The
loader reads `ingest/regions.yml` unless you pass another path. Why the boxes
live in config is written up in the decision record above.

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
