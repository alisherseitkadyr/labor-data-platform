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
