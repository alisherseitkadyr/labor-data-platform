# Labor Market Data Platform

A batch data platform that ingests job postings from the trudvsem.ru open data
API and daily FX rates from the National Bank of Kazakhstan into MinIO, models
them in ClickHouse with dbt, and serves the marts through Metabase —
orchestrated by Airflow.

## Quickstart

```bash
make install    # create the venv and install dependencies with uv
make up         # MinIO + ClickHouse (the kz-labor bucket is created on start)
make check      # lint + mypy --strict + tests
```

MinIO Console — http://localhost:9001, ClickHouse HTTP — http://localhost:8123.
Run `make help` for the remaining targets. Airflow and Metabase land in later phases.

## Ingestion

```bash
make ingest DATE=2026-08-27     # writes JSON Lines to ./data/<dataset>/dt=<date>/
```

Two datasets are produced: `vacancies` (the full record — trudvsem returns
descriptions, requirements and addresses inline, so there is no per-vacancy
request) and `reference` (the region dictionary, used for dimension tables later).

### Working around the source

The API reports `meta.total` in full but serves at most 10 000 records:
`offset` is a page number and the request fails once `offset * limit >= 10_000`.
A day window that exceeds that is split by region first — `region_code` accepts
exactly one value, so this is a fan-out rather than a binary split — and then in
half by time, down to one hour. Whatever still does not fit is reported as an
explicit loss in the run statistics rather than silently dropped.

Two source behaviours are worth knowing:

- **Errors arrive as HTTP 200** with `"status":"500"` in the body. The client
  inspects the body, and retries are triggered by its content, not by the status
  code. Without this a request past the ceiling looks like a successful empty page.
- **There is no region dictionary endpoint.** Region codes are `NN` followed by
  eleven zeros, so `data/regions.csv` is generated once by probing that code
  space (`labor-market bootstrap-regions`) and committed. Every run compares the
  sum of per-region totals against the global total; a mismatch means a region
  appeared outside the seed file and it needs regenerating.

### Known source limitation: backfill is not a market snapshot

The API serves the current state of each vacancy. A run for a past date therefore
returns the vacancies modified on that date **and still present today**, not the
market as it looked back then. Records keep both dates so downstream models can
tell them apart: `date_modify` (from the source), `_observed_date` (when we saw
it) and `_is_backfill`. Treat only same-day runs as true daily snapshots.

## Decisions

Why hh.ru was dropped, why not enbek.kz, and the source quirks that shaped the
code: [docs/decisions.md](docs/decisions.md).
