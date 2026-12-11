# Falcon Labs: Mini Data Warehouse

## How to run

```bash
python main.py --date 2026-08-24 --layer staging
python main.py --date 2026-08-24 --layer warehouse
python main.py --date 2026-08-24 --layer mart
python main.py --date 2026-08-24 --layer all
python main.py --fetch-fx
python main.py --layer all --start-date 2026-08-24 --end-date 2026-10-25
env -u SPARK_HOME pytest -q
```

`warehouse` and `all` build dimensions before facts. `mart` and `all` read the
external FX cache and do not fetch rates. `--fetch-fx` updates the cache and
exits. For a date range, `all` processes calendar dates sequentially and skips
a downstream build when a source day contains no staging rows.

## Full-run status

The available dataset covers 62 source folders from `2026-08-24` through
`2026-10-25`. The 63-day inclusive calendar has one missing folder:
`dataset/dt=2026-10-03` The quality report contains 62 processed dates.

All staging tables, both dimensions, both facts, and the ML mart contain 62
distinct partition dates. `output/logs/row_counts.csv` is the complete table
inventory. Key totals are:

| Table | Rows | Distinct partitions |
| --- | ---: | ---: |
| staging/requests | 1,939,685 | 62 |
| staging/impressions | 2,552,611 | 62 |
| staging/clicks | 240,103 | 62 |
| staging/orders | 992,663 | 62 |
| dim_placement | 107,387 | 62 |
| dim_banner | 71,587 | 62 |
| fact_request | 1,939,665 | 62 |
| fact_impression | 2,123,218 | 62 |
| ml_training_table | 2,124,098 | 62 |

## Architecture

- Staging: one Delta table per source table under `{output_path}/staging/{table}`,
  partitioned by `dt`, idempotent via `replaceWhere`.
- Warehouse: dimensions under `{output_path}/warehouse/dim_*` partitioned by
  `snapshot_date`; facts under `{output_path}/warehouse/fact_*` partitioned by
  `dt` and written with Delta `MERGE` on the primary key.
- External: FX cache at `{external_path}/fx_rates.parquet`, one row per
  `rate_date + currency`.
- Mart: `ml_training_table` under `{output_path}/mart/ml_training_table`,
  partitioned by `dt`, one row per `fid`.

## Staging tables

Staging has 15 Delta tables. Request, impression, click, postback, and order
events use their domain keys; dimension and enrichment snapshots use `id + dt`.
Mappings and grains are documented in `TABLE_GRAIN_KEYS`.

## Warehouse tables

The warehouse has `dim_placement`, `dim_banner`, `fact_request`, and
`fact_impression`, keyed respectively by placement/banner id plus snapshot date,
`request_id`, and `fid`. Mappings are in `DIM_GRAIN_KEYS` and `FACT_GRAIN_KEYS`.
`join_dim_as_of` selects
the latest snapshot with `snapshot_date <= fact_date`; dimension joins are
left joins, preserving facts whose dimensions are unavailable. `fid` is
base64url encoding of `request_id:position`. Impressions are deduplicated to
the latest `created_at` and then `impression_id`; clicks and postbacks are
aggregated per fid. Repeated impression renders are therefore rejected rather
than multiplied in the fact table.

## External data

FX rates are fetched for distinct non-USD order dates from Frankfurter. The
cache stores `rate_to_usd = 1 / quoted_rate` and the API actual `rate_date`;
weekends use the prior business day. Mart builds load the cache and never call
the API. Frankfurter does not publish AED, BBD, GTQ, PEN, QAR, or SAR, so those
orders retain a NULL rate and are logged rather than fabricated.

## ML mart

The `ml_training_table` is partitioned by `dt` and has one row per fid. Features
include request context, UA-derived device properties, as-of placement and
banner dimensions, and impression time fields. Labels are copied from
`fact_impression`. Missing amount or currency stays NULL, while missing device
attributes use `unknown` where identifiable. The publisher 7/28-day conversion
features and holiday flag are intentionally omitted because the day-granular
history join could leak labels or require unsupported calendar assumptions.

## Reconciliation and quality

The reconciliation equation is staging impressions = fact impressions +
rejected impressions. Rejected rows include duplicate fid renders and a few
fids moved to a later day by the global latest-render rule. Invalid fids remain
with NULL context rather than being rejected. The quality report,
`output/quality/quality_report.csv`, contains 682 checks across 62 dates.
It covers staging counts, duplicate and null keys, orphan facts, and mart
completeness. The reconciliation report is at
`output/quality/reconciliation.csv`.


## What is not finished

- A production-grade orchestrator and scheduling layer (Airflow or Dagster) for
  retries, backfills.
- Incremental ingestion and merge checkpoints for source files; the current
  reruns replace or merge every loaded partition.
- Data-quality promotion gates and alerting (Great Expectations/Grafana) instead of report-only checks..
- Leakage-safe publisher 7/28-day features and a holiday calendar. These remain
  deferred because a day-granular join could leak labels or require unsupported
  assumptions.
- Complete FX coverage for currencies unsupported by Frankfurter; evaluate a
  second provider or retain auditable missing-rate states.
- Source data for `2026-10-03` or create syntetics;.
- Full reconciliation across all 62 processed dates is not yet finished; the
  current `output/quality/reconciliation.csv` contains only a few sampled dates.

## What to change with 100× more data

- Store raw and curated zones in object storage (S3 or an S3-compatible service)
  behind Delta, with separate staging, quarantine, and serving prefixes.
- Write one immutable daily micro-batch at a time, use Delta transaction metadata
  for idempotent checkpoints, and maintain a processed-date table to resume
  after failures. 
- Scale Spark through EMR-like managed cluster with autoscaling.
  Separate short interactive sessions from long batch jobs and pin JVM/package
  versions; for 100× volume, measure shuffle and spill before increasing cores.
- Deploy scheduled backfills in Airflow or Dagster. Gate warehouse and mart
  promotion on reconciliation, null-key, orphan, freshness, and row-count checks;.
- Use DuckDB or a SQL reporting service for small BI extracts, while keeping
  Spark for distributed transforms and Redshift/BigQuery only if
  serving latency or multi-tenant query volume justifies them.

## Summary helper

Summary helper is retained as `notebooks/summary.ipynb`. Run all cells in the
notebook; the count inventory cell writes `output/logs/row_counts.csv`.

Related artifacts:

- `notebooks/demo.ipynb`: staging, dimensions, facts, reconciliation, mart, tests,
  and idempotency walkthrough.
- `output/logs/row_counts.csv`: per-table row and partition-date inventory.
- `output/quality/quality_report.csv`: 62-date quality report.
- `output/quality/reconciliation.csv`: reconciliation evidence.
- `output/logs/run_full.log`: full-run and rerun log.
