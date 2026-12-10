# Falcon Labs: Mini Data Warehouse

## How to run

TODO: document environment setup, config, and the `python main.py --date YYYY-MM-DD` entry point.

Commands used so far:

```bash
python main.py --date 2026-08-24 --layer staging
python main.py --date 2026-08-25 --layer staging
```

All paths come from `config.yaml` (`input_path`, `output_path`, `external_path`).

## Architecture

TODO: describe the warehouse and mart layers.

Current layers: `src/staging` (implemented), `src/warehouse`, `src/mart` (pending).
Staging writes one Delta table per source table under `{output_path}/staging/{table}`,
partitioned by `dt`, with tracing columns `_source_file` and `_ingest_ts`.
Loads are idempotent via `replaceWhere` on the `dt` partition.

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

## Problems found in the data

TODO: list data quality issues discovered while profiling the source tables.

## Decisions and trade-offs

TODO: record modelling, deduplication, attribution, and idempotency decisions.

## What is not finished

TODO: list known gaps and intentionally deferred work.

## What I would change with 100× more data

TODO: describe scaling, partitioning, and orchestration changes.
