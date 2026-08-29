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

## FX rates

```bash
make fx DATE=2026-08-18     # s3://kz-labor/bronze/nbk_rates/dt=2026-08-18/
```

Daily official rates from the National Bank of Kazakhstan, needed because
trudvsem salaries arrive in roubles and invariant 5 converts them at the rate of
the **posting date**, not today's. The feed is XML
(`get_rates.cfm?fdate=DD.MM.YYYY`), parsed with the stdlib ElementTree — no
extra dependency for one document.

Each row keeps both the computed and the raw values: `rate_to_kzt` and
`is_carried_forward_heuristic` next to `rate_raw`, `quant`, `rate_index` and
`rate_change`. Silver can recompute from the raw columns if a rule here turns
out to be wrong.

**`quant` is a divisor.** The feed publishes what *N* units of a currency cost
in tenge, and *N* is not always 1: the dram is quoted per 10, the dong per 1000.
`rate_to_kzt = rate_raw / quant`. Skipping that division inflates the rate by
exactly `quant`. Money is `decimal128(18,6)`, never a float; every `quant` the
feed uses is a power of ten, so the division is exact.

### One currency, not many

Measured on the published partition for 2026-08-27: **34 772 of 34 772 rows carry
`currency = «руб.»`. One hundred per cent, not ninety-nine.** Spot checks on four
other dates in the range return the same single value on every row.

So the conversion this platform performs is real but *single-currency*:
roubles to tenge at the rate of the posting date, per invariant 5. It is not
multi-currency support, and the models will not pretend otherwise — there is no
currency dimension to speak of, and the FX join degenerates to one rate lookup
per date. The other 47 currencies the feed publishes are stored because they
cost nothing to keep and because the day trudvsem starts quoting a second
currency, the pipeline should already have the rate rather than need a backfill.

`currency` is nevertheless a column rather than a constant: the day that
assumption breaks, it must break loudly in the data, not silently in a model
that hardcoded roubles.

### Failure modes: the rates feed

Three behaviours, all verified against the live feed rather than documentation:

- **A date with no data still returns HTTP 200** and a well-formed `<rates>`
  document — with `<info>на выбранную дату информации нет.</info>` where the
  `<item>` elements would be. Treated as an explicit error, because an empty
  partition published as a success is worse than a failed run.
- **A malformed `fdate` returns HTTP 200 with a JSON body**, not XML. The same
  trap as trudvsem, in a different costume; it surfaces as a schema error.
- **There is no such thing as a weekend with no rate.** The feed substitutes the
  last available rates itself and echoes the requested date back in `<date>`,
  so that field proves nothing.

That last one is why `is_carried_forward_heuristic` carries its suffix: it is a
conclusion drawn by ingest, not a fact the source states. The rule is
**day-level** — the day is marked carried forward when *every* currency reports
a zero change. A single currency can genuinely hold still; forty-eight cannot.
Measured on the live feed: 0 of 48 frozen on Tue 18 Aug, 8 of 48 on Fri 14 Aug,
48 of 48 on Sun 16 Aug and Mon 17 Aug. A per-currency rule would have falsely
flagged those eight on the Friday, which is exactly what the day-level rule and
its test fixture guard against.

Rates share the partition machinery described above, so the commit sequence,
the `--force` / skip behaviour and the `_SUCCESS` marker are identical.

## Backfilling a range

```bash
make backfill START=2026-07-28 END=2026-08-27              # ingest + fx per date
make backfill START=2026-07-28 END=2026-08-27 TARGETS=fx   # rates only
make backfill START=2026-07-28 END=2026-08-27 FLAGS=--force
```

Sequential by design: the source is rate-limited and a day is already split into
many windows, so there is nothing to gain from running dates in parallel and a
throttle to run into.

**A failed date does not stop the range.** Over a month of dates something will
fail — a source timeout, a network blip, a date the feed has no data for — and
losing the other thirty runs to one of them is not acceptable. Every date is
attempted, failures are collected, and the run ends with the list and a non-zero
exit code so Airflow and CI see a failure rather than "mostly fine":

```
[  1/  4] 2026-08-30 fx      готово rows=48
[  2/  4] 2026-08-31 fx      готово rows=48
[  3/  4] 2026-09-01 fx      ОШИБКА (код 1)
          | fx не выполнен: курсов за 2026-09-01 нет: на выбранную дату информации нет.
[  4/  4] 2026-09-02 fx      ОШИБКА (код 1)

backfill 2026-08-30..2026-09-02: готово 2, пропущено 0, неудачно 2
неудачные:
  2026-09-01 fx
  2026-09-02 fx
```

Because published partitions are skipped by default, **rerunning a backfill
retries only what did not land** — the finished dates cost one `HEAD` each and
no source traffic. That makes the repeat run cheap enough to be the normal
recovery procedure.

`scripts/backfill.sh` deliberately does not run under `set -e`, which would
abort the loop on the first failing date. Ctrl-C is trapped so it kills the
whole range rather than just the date in flight, and an out-of-order or
non-ISO range fails with exit code 2 before the source is touched at all.

## Decisions

Why hh.ru was dropped, why not enbek.kz, and the source quirks that shaped the
code: [docs/decisions.md](docs/decisions.md).
