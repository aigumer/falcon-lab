# Falcon Labs: Mini Data Warehouse

## How to run

```bash
python main.py --date 2026-08-24 --layer staging
python main.py --date 2026-08-24 --layer warehouse
python main.py --date 2026-08-24 --layer mart
python main.py --date 2026-08-24 --layer all
python main.py --fetch-fx
env -u SPARK_HOME pytest -q
```

`warehouse` / `all` builds dimensions, then facts. `--fetch-fx` updates the
external FX cache and exits; `mart` / `all` only read that cache.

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

## Staging tables, grain and key

| Table | Grain | Key |
| --- | --- | --- |
| requests | one ad request / order page view | request_id |
| impressions | one banner render in one slot (re-renders allowed) | impression_id |
| clicks | one click on a slot | click_id |
| postbacks | one advertiser-reported conversion | postback_id |
| orders | one order on a publisher site | order_id + site_id |
| placement | one placement row per id in the daily snapshot | id + dt |
| site | one site row per id in the daily snapshot | id + dt |
| publisher | one publisher row per id in the daily snapshot | id + dt |
| platform | one platform row per id in the daily snapshot | id + dt |
| category | one category row per id in the daily snapshot | id + dt |
| banner | one banner row per id in the daily snapshot | id + dt |
| campaign | one campaign row per id in the daily snapshot | id + dt |
| advertiser | one advertiser row per id in the daily snapshot | id + dt |
| site_enrichment | one enrichment row per id in the daily snapshot | id + dt |
| campaign_enrichment | one enrichment row per id in the daily snapshot | id + dt |

Mappings in code: `TABLE_GRAIN_KEYS`.

## Warehouse tables, grain and key

| Table | Grain | Key |
| --- | --- | --- |
| dim_placement | one placement row per id per snapshot | id + snapshot_date |
| dim_banner | one banner row per id per snapshot | id + snapshot_date |
| fact_request | one row per request_id | request_id |
| fact_impression | one row per fid (latest `created_at`) | fid |

Mappings in code: `DIM_GRAIN_KEYS`, `FACT_GRAIN_KEYS`.

### As-of and outcomes

- `join_dim_as_of` picks the latest snapshot with `snapshot_date <= fact_date`;
  all fact/dimension joins are LEFT JOINs and keep NULLs.
- `fid` is base64url of `request_id:position`.
- Impressions are deduplicated to the latest `created_at` per fid.
  Clicks/postbacks are aggregated to one row per fid across loaded staging days;
  revenue is summed and the flags are booleans.

## External data

FX rates are fetched once per distinct non-USD order date (`orders.dt`) from
Frankfurter (ECB reference rates) with `?from=USD`. The cache stores
`rate_to_usd = 1 / quoted_rate` and the API's actual `rate_date`; weekends map
to the prior business day. `mart` / `all` load the cache and never call the API.
Public-holiday calendars are not modeled separately.

`--fetch-fx` skips dates already covered by the cache or
`output/logs/fx_fetch.log`. Frankfurter does not publish AED, BBD, GTQ, PEN,
QAR, or SAR; those orders are left without a rate and logged, not fabricated.
The cache is committed.

## ML mart

`ml_training_table` is a Delta table partitioned by `dt` with one row per
`fid`/shown slot. Labels: `is_click` and `is_conversion` from
`fact_impression`.

Features: request context (`amount_usd`, `currency`, UA-derived `device_type`,
`os`, `browser`), as-of dimension attributes (`placement_id`, `site_id`,
`publisher_id`, `platform_id`, `banner_id`, `campaign_id`, `advertiser_id`),
and `hour`, `day_of_week`, `is_weekend` from `impression_time`.

`amount_usd = order_amount * rate_to_usd`; USD uses 1.0, non-USD uses the
latest cached `rate_date <= request_date` for that currency. Missing amount,
currency or rate stays NULL and is logged; most NULL rows have no order
amount/currency, and FX-specific gaps are the unsupported currencies.
Dimensions use `join_dim_as_of` with `fact_date = request_date`;
banner/campaign/advertiser are the realized slot attributes.

History features (publisher 7/28-day conversion rates) and the holiday flag
are cut. A day-granular history join would leak, so it is omitted rather than
approximated.

## Reconciliation

Per day, impressions in staging = impressions in fact + rejected. Rejected
impressions are duplicate rows removed by fid dedup plus the few fids moved to a
later day by the global latest-render rule; invalid fids are kept with NULL
context, not rejected. Gap = 0 for all processed days. See
`output/quality/reconciliation.csv`.

## Problems found in the data

- Event folders span 04:00 UTC to 03:59 UTC the next day. A few fids re-render
  across that boundary; the global fid grain keeps the later one, so per-day
  impression counts can be slightly below the day-local distinct count.
- `placement` has a duplicate id from `2026-09-12` onward. Dimensions keep one
  row per id and log the collision.
- `updated_at` can be later than the folder date; it is never used for as-of
  selection.
- Impressions, clicks and postbacks can have several rows per fid. They are
  deduplicated or aggregated before joining.
- `requests.data` mixes `orderid` / `orderId` / `orderID`; the raw JSON is kept
  and the id is coalesced.

## Decisions

- `snapshot_date = dt`; `updated_at` is metadata only, so historical attribute
  backtests are approximate.
- Dimensions use `replaceWhere`; facts use `MERGE` on `request_id` / `fid`.
  Fact merges only update when the source event is newer.
- UA parsing uses vectorized `mapInPandas`.
- Budget/perf trade-offs are documented in code where non-obvious.

## What is not finished

- Enrichment integration and the full 63-day run.
- ML mart history features and the holiday flag.
- FX for AED, BBD, GTQ, PEN, QAR and SAR (not published by Frankfurter).
- Built so far: staging `08-24`..`08-28`, `09-26`, `09-27`; dimensions `08-24`,
  `08-25`, `09-26`, `09-27`; facts `08-24`, `08-25`; ML mart `08-24`, `08-25`.

## What I would change with 100× more data

TODO: scaling, partitioning and orchestration notes.

## Demo

notebooks/demo.ipynb (executed) — shows staging, dims, facts, reconciliation, mart, tests, idempotency.
