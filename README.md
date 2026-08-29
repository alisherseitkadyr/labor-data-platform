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
make ingest DATE=2026-08-27                 # skips a partition that already has _SUCCESS
make ingest DATE=2026-08-27 FLAGS=--force   # republish it anyway
```

Two datasets are produced, each its own partition in MinIO:

| dataset | prefix |
|---|---|
| vacancies | `s3://kz-labor/bronze/trudvsem_vacancies/dt=YYYY-MM-DD/` |
| region dictionary | `s3://kz-labor/bronze/trudvsem_regions/dt=YYYY-MM-DD/` |

trudvsem returns descriptions, requirements and addresses inline, so there is no
per-vacancy request. Each partition holds `part-NNNN.parquet` files (zstd, split
by row count) plus a `_SUCCESS` marker.

The Parquet schema is declared explicitly in `bronze/schema.py`, never inferred.
Inference breaks exactly where it hurts most: a column that happens to be all
NULL for one day would be typed `null` and stop reading alongside its neighbours.
Only scalar technical fields become columns; nested objects (`addresses`,
`contact_list`, `requirement`) live in `_raw`, which carries the source payload
verbatim. Ingestion metadata is prefixed with `_`.

### Failure modes: publishing a partition

S3 has no directories and no atomic rename, so "this partition is ready" cannot
be a property of the prefix. The `_SUCCESS` object is the commit point: a single
PUT, atomic by definition. Before it the partition is invalid to any reader,
after it the partition is valid. Nothing in between is ever *partly* valid.

A run stages its Parquet parts under `_tmp/<dataset>/dt=<date>/run_id=<run>/`
(outside `bronze/`, so ClickHouse globs never see them) and then commits:

| step | crash here leaves |
|---|---|
| 1. stage parts into `_tmp` | target partition **valid and unchanged**; junk in `_tmp` |
| 2. `DELETE _SUCCESS` | old data files still whole, but unmarked → reader sees "not ready" |
| 3. `DELETE` every object under the target prefix | target partly empty, unmarked → invalid; staging intact |
| 4. server-side `COPY` staged parts into the target | target holds a subset of the new files, unmarked → invalid; staging intact |
| 5. `HEAD` each copy, compare size and ETag with the original | same as step 4 |
| 6. **`PUT _SUCCESS`** | the commit. Before it: invalid. After it: valid |
| 7. `DELETE` the staging prefix | partition already valid; only junk in `_tmp` |

A rerun for a date **deletes the old partition entirely before publishing the
new one** — it never appends. That is what keeps invariant 1 (a second run for
one date yields the same number of logical rows, not double).

Steps 2 to 6 are a window where the old data is already gone and the new data is
not yet declared ready. That cost is deliberate, and it buys the guarantee that
a reader never sees a half-rewritten partition as valid. Three things keep it
small and recoverable:

- The marker is dropped **first**, so the partition becomes invalid before it
  becomes incomplete. A reader that respects `_SUCCESS` is never wrong, only
  blocked.
- Step 4 is a server-side copy: the bytes never travel through the client, so
  the window is the length of a few metadata operations, not of an upload.
- The bucket has versioning enabled (`infra/minio/init.sh`), so the deletes in
  steps 2 and 3 write delete markers rather than destroying data. A partition
  lost to a crash inside the window is recoverable from the previous versions.

The alternative that has no window — write into `dt=<date>/run_id=<run>/` and
flip a pointer — was rejected because ClickHouse `s3()` reads a fixed glob and
has nowhere to keep that pointer.

Steps 3 to 7 are all idempotent, so the recovery procedure is simply to run the
date again. A crash inside the window leaves the staged parts in `_tmp`; they
are cost, not corruption, and a lifecycle rule can reap them.

`_SUCCESS` is JSON and carries what later phases need to check the partition
without reading it: `run_id`, `rows`, the file list with sizes,
`partition_size_bytes`, the serialised schema, and `bounds_min`/`bounds_max`
over `date_modify` in UTC.

Because a published partition is skipped by default, an Airflow retry and a
repeated backfill are both safe with no flags. Invariant 2 forbids appending to
a partition, not skipping a finished one.

### Working around the source

The API reports `meta.total` in full but serves at most 10 000 records:
`offset` is a page number and the request fails once `offset * limit >= 10_000`.
A day window that exceeds that is split by region first — `region_code` accepts
exactly one value, so this is a fan-out rather than a binary split — and then in
half by time, down to one hour. The hour is a deliberate floor, not a technical
one — the API accepts second-level bounds, but an hour-long window that still
overflows means a bulk import, and chasing it further costs more requests than
the tail is worth. Whatever does not fit is reported as an explicit loss in the
run statistics rather than silently dropped.

Both API bounds are inclusive, so the right edge of every window is requested as
`end - 1s`. Without that a record modified exactly at midnight lands in two
partitions at once, where per-run deduplication cannot see it.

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
