# Kazakhstan Labor Market Data Platform

A batch data platform that ingests job postings from the hh.ru API and daily FX
rates from the National Bank of Kazakhstan into MinIO, models them in ClickHouse
with dbt, and serves the marts through Metabase — orchestrated by Airflow.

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

Three datasets are produced: `hh_vacancies` (search results), `hh_vacancy_details`
(descriptions and key skills, one request per new vacancy) and `hh_reference`
(professional roles and areas, used for dimension tables later).

The hh search API reports `found` in full but serves at most 2000 records per
query. A day window that exceeds that is split in half by time, then — once the
window is down to an hour — by halves of the professional-role set, then by
halves of the area set. Whatever still does not fit is reported as an explicit
loss in the run statistics rather than silently dropped.

### Source access: /vacancies is gated

As of 2026-08-27 the search endpoints (`/vacancies`, `/employers`) sit behind
DDoS-Guard and answer `403` to anonymous clients, while the dictionary endpoints
(`/areas`, `/professional_roles`, `/suggests`) still answer `200`. Ingestion of
vacancies therefore needs an hh application token; the dictionary datasets run
without one. The client reports this case explicitly instead of retrying.

### Known source limitation: backfill is not a market snapshot

hh only serves vacancies that are currently open. A run for a past date therefore
returns the vacancies published on that date **and still alive today**, not the
market as it looked back then. Records keep both dates so downstream models can
tell them apart: `published_at` (from the source), `_observed_date` (when we saw
it) and `_is_backfill`. Treat only same-day runs as true daily snapshots.
