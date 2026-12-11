# Falcon Labs: Mini Data Warehouse

## How to run

```bash
python main.py --date 2026-08-24 --layer staging
python main.py --date 2026-08-24 --layer warehouse
python main.py --date 2026-08-24 --layer all
```

Testing (Spark tests need this only when `SPARK_HOME` points at an incompatible Spark):

```bash
env -u SPARK_HOME pytest -q
```

## Architecture

Current layers: `src/staging`, `src/warehouse`, `src/mart` (mart pending).
Staging writes one Delta table per source table under `{output_path}/staging/{table}`,
partitioned by `dt`, with tracing columns `_source_file` and `_ingest_ts`.
Loads are idempotent via `replaceWhere` on the `dt` partition.

Warehouse writes `{output_path}/warehouse/dim_placement` and `dim_banner`,
partitioned by `snapshot_date`, with `replaceWhere` on that partition. Each day
is a new snapshot; earlier snapshots are never overwritten.

### Staging tables, grain and key

| Table | Grain | Key |
| --- | --- | --- |
| requests | one ad request / order page view | request_id |
| impressions | one banner render in one slot (re-renders allowed) | impression_id |
| clicks | one click on a slot | click_id |
| postbacks | one advertiser-reported conversion | postback_id |
| orders | one order on a publisher site | order_id + site_id |
| placement | one placement row per id in the daily full snapshot | id + dt |
| site | one site row per id in the daily full snapshot | id + dt |
| publisher | one publisher row per id in the daily full snapshot | id + dt |
| platform | one platform row per id in the daily full snapshot | id + dt |
| category | one category row per id in the daily full snapshot | id + dt |
| banner | one banner row per id in the daily full snapshot | id + dt |
| campaign | one campaign row per id in the daily full snapshot | id + dt |
| advertiser | one advertiser row per id in the daily full snapshot | id + dt |
| site_enrichment | one enrichment row per id in the daily full snapshot | id + dt |
| campaign_enrichment | one enrichment row per id in the daily full snapshot | id + dt |

The same mapping is in `src/schemas.py` as `TABLE_GRAIN_KEYS`.

### Warehouse dimensions, grain and key

| Table | Grain | Key | Chain |
| --- | --- | --- | --- |
| dim_placement | one placement row per id per snapshot | id + snapshot_date | placement → site → publisher → platform, site → category |
| dim_banner | one banner row per id per snapshot | id + snapshot_date | banner → campaign → advertiser, campaign → category |

The same mapping is in `src/warehouse/dimensions.py` as `DIM_GRAIN_KEYS`.

### As-of joins

`join_dim_as_of(fact_df, dim_df, fact_key, dim_key, fact_date_col)` attaches the
latest dimension snapshot with `snapshot_date <= fact_date`. It returns exactly
one dimension row per fact row, and keeps NULL dimension attributes when the
fact predates every snapshot. This is the mechanism Phase 3 uses to avoid
leakage. `snapshot_date` is a `YYYY-MM-DD` string, normalised to a date for the
comparison.

## Problems found in the data

- CSV booleans are `t`/`f`; Spark maps them to NULL under `BooleanType`, so they
  are staged as strings and will be cast in Phase 3.
- `requests.data` mixes `orderid` / `orderId` / `orderID`; it stays a raw JSON
  string in staging.
- `placement` has a duplicate id from `2026-09-12` onward (for example
  `3d2c6824fe8d1a8a` appears twice with `template` 15 and 99 and contradictory
  `updated_at` values). The warehouse deduplicates to one row per id per
  snapshot and logs a quality issue.
- `updated_at` can be later than the snapshot folder date (for example a
  `2026-09-12` snapshot contains `updated_at = 2026-10-14`). It is never used
  for as-of selection.
- `dim_placement` / `dim_banner` had no same-id attribute changes between
  `2026-08-24` and `2026-08-25`; those snapshots differ only by new rows
  (+9 placements, +6 sites, +13 banners, +4 campaigns, +2 advertisers).
  The same id still appears under both snapshot dates, so history is preserved.
- A real attribute change exists on `2026-09-26 → 2026-09-27`: publisher
  `52a98afe9abd313c` changes `rev_share_percentage` 60 → 70, which propagates to
  1,662 `dim_placement` rows (one per placement on that publisher).
- Missing attribute chains were zero on the snapshots built so far
  (`2026-08-24`, `2026-08-25`, `2026-09-26`, `2026-09-27`); the counters are
  implemented and will log any that appear on later days.
- On snapshots with the duplicate placement id, `dim_placement` has one fewer
  row than staging (1,741 vs 1,742 on `2026-09-26`) because the grain is
  enforced. This is logged as a quality issue.

## Decisions and trade-offs

- Dimension snapshots are preserved; a new day appends a partition and never
  overwrites earlier days.
- All dimension joins are LEFT JOINs. Missing chains keep NULLs and are counted
  in the quality log.
- `snapshot_date = dt` is the only as-of input. `updated_at` is metadata and a
  deterministic tie-breaker for intra-snapshot duplicate ids, not as-of logic.
  Historical attribute backtests are therefore approximate.
- Duplicate dimension ids inside one snapshot are reduced to one row per id so
  the declared grain holds and fact joins cannot multiply. The chosen row is
  approximate; the collision is logged.
- A row-count gate raises if the joins lose or multiply rows relative to the
  deduplicated base dimension.
- Writes use Delta `replaceWhere` on `snapshot_date`, so rerunning a day is
  idempotent and does not touch other snapshots.

## What is not finished

- Facts, the mart, enrichment integration, fid decoding, and the full 63-day
  run (Phase 3 onward).
- Only four snapshots have been built so far: `2026-08-24`, `2026-08-25`,
  `2026-09-26`, `2026-09-27`.

## What I would change with 100× more data

TODO: describe scaling, partitioning, and orchestration changes.
