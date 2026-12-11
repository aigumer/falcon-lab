"""Frankfurter FX cache.

Grain: one row per rate_date + currency.
Conversion: amount * rate_to_usd = USD amount, where
rate_to_usd = 1 / quoted_rate and quoted_rate is currency per 1 USD.
Weekends/holidays keep the API's actual rate_date.
"""

from __future__ import annotations

import json
import os
from datetime import date, timedelta

import requests
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

FX_CACHE = "fx_rates.parquet"
API_URL = "https://api.frankfurter.app"
REQUEST_TIMEOUT_SECONDS = 30

FX_SCHEMA = StructType(
    [
        StructField("rate_date", DateType(), True),
        StructField("currency", StringType(), True),
        StructField("rate_to_usd", DoubleType(), True),
    ]
)


def _log_path(orders_staging_path: str) -> str:
    output_root = os.path.dirname(
        os.path.dirname(os.path.normpath(orders_staging_path))
    )
    return os.path.join(output_root, "logs", "fx_fetch.log")


def _read_cache(
    spark: SparkSession, cache_path: str
) -> tuple[DataFrame, list]:
    if not os.path.exists(cache_path):
        return spark.createDataFrame([], FX_SCHEMA), []

    cache = (
        spark.read.parquet(cache_path)
        .select(
            F.col("rate_date").cast("date").alias("rate_date"),
            F.col("currency").cast("string").alias("currency"),
            F.col("rate_to_usd").cast("double").alias("rate_to_usd"),
        )
    )
    return cache, cache.collect()


def _read_log(log_path: str) -> tuple[set[tuple[date, str]], set[tuple[date, str]]]:
    fetched: set[tuple[date, str]] = set()
    unsupported: set[tuple[date, str]] = set()
    if not os.path.exists(log_path):
        return fetched, unsupported

    with open(log_path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if entry.get("status") != "ok":
                continue
            requested = entry.get("requested_date")
            if not requested:
                continue
            try:
                requested_date = date.fromisoformat(requested)
            except ValueError:
                continue
            for currency in entry.get("currencies", []):
                fetched.add((requested_date, str(currency).upper()))
            for currency in entry.get("unsupported", []):
                unsupported.add((requested_date, str(currency).upper()))
    return fetched, unsupported


def _append_log(log_path: str, entry: dict) -> None:
    os.makedirs(os.path.dirname(log_path) or ".", exist_ok=True)
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, sort_keys=True) + "\n")


def _fetch_rate(requested_date: date) -> tuple[date, dict[str, float]]:
    url = f"{API_URL}/{requested_date.isoformat()}"
    response = requests.get(
        url, params={"from": "USD"}, timeout=REQUEST_TIMEOUT_SECONDS
    )
    response.raise_for_status()
    payload = response.json()
    if payload.get("base") != "USD":
        raise ValueError(
            f"unexpected FX base {payload.get('base')!r} for {requested_date}"
        )
    return (
        date.fromisoformat(payload["date"]),
        {
            str(k).upper(): float(v)
            for k, v in (payload.get("rates") or {}).items()
        },
    )


def _is_covered(
    order_date: date,
    currency: str,
    fetched: set[tuple[date, str]],
    unsupported: set[tuple[date, str]],
    cache_dates: dict[str, list[date]],
) -> bool:
    if (order_date, currency) in fetched or (order_date, currency) in unsupported:
        return True
    if order_date.weekday() >= 5:
        earliest = order_date - timedelta(days=3)
        return any(
            earliest <= cached_date <= order_date
            for cached_date in cache_dates.get(currency, [])
        )
    return False


def fetch_fx_rates(
    spark: SparkSession,
    orders_staging_path: str,
    cache_path: str,
) -> dict:
    """Fetch one Frankfurter call per distinct non-USD order date.

    Existing cache rows win; the call is skipped when the cache/log already
    covers a pair. Unsupported currencies are logged, never fabricated.
    """
    orders = spark.read.format("delta").load(orders_staging_path)
    pairs_df = (
        orders.select(
            F.col("dt").cast("date").alias("order_date"),
            F.upper(F.trim(F.col("currency"))).alias("currency"),
        )
        .filter(
            F.col("order_date").isNotNull()
            & F.col("currency").isNotNull()
            & (F.col("currency") != "")
            & (F.col("currency") != "USD")
        )
        .groupBy("order_date", "currency")
        .count()
        .select("order_date", "currency")
        .orderBy("order_date", "currency")
    )
    pairs = [
        (row["order_date"], row["currency"]) for row in pairs_df.collect()
    ]
    if not pairs:
        print("[fx] no non-USD order currencies found")
        return {"pairs": 0, "dates": 0, "api_calls": 0, "cache_rows": 0}

    cache, cache_rows = _read_cache(spark, cache_path)
    cache_dates: dict[str, list[date]] = {}
    for row in cache_rows:
        cache_dates.setdefault(row["currency"], []).append(row["rate_date"])

    log_path = _log_path(orders_staging_path)
    fetched, unsupported = _read_log(log_path)
    fetched.update(
        {(row["rate_date"], row["currency"]) for row in cache_rows}
    )

    pairs_by_date: dict[date, set[str]] = {}
    for order_date, currency in pairs:
        pairs_by_date.setdefault(order_date, set()).add(currency)

    new_rows: list[tuple[date, str, float]] = []
    api_calls = 0

    for order_date in sorted(pairs_by_date):
        currencies = pairs_by_date[order_date]
        todo = sorted(
            currency
            for currency in currencies
            if not _is_covered(
                order_date,
                currency,
                fetched,
                unsupported,
                cache_dates,
            )
        )
        if not todo:
            continue

        try:
            rate_date, rates = _fetch_rate(order_date)
        except Exception as exc:
            _append_log(
                log_path,
                {
                    "requested_date": order_date.isoformat(),
                    "status": "error",
                    "error": str(exc),
                },
            )
            raise

        api_calls += 1
        supported_todo = [c for c in todo if c in rates]
        missing = [c for c in todo if c not in rates]
        for currency in supported_todo:
            quoted_rate = rates[currency]
            if quoted_rate > 0:
                new_rows.append(
                    (rate_date, currency, 1.0 / quoted_rate)
                )
            else:
                missing.append(currency)
        for currency in supported_todo:
            fetched.add((order_date, currency))
        for currency in missing:
            unsupported.add((order_date, currency))

        _append_log(
            log_path,
            {
                "requested_date": order_date.isoformat(),
                "rate_date": rate_date.isoformat(),
                "currencies": supported_todo,
                "unsupported": missing,
                "status": "ok",
            },
        )
        print(
            f"[fx] {order_date} -> {rate_date}: "
            f"cached={len(supported_todo)} unsupported={len(missing)}"
        )

    cache_rows_total = cache.count()
    if new_rows or not os.path.exists(cache_path):
        new_df = spark.createDataFrame(new_rows, FX_SCHEMA)
        merged = (
            cache.withColumn("_priority", F.lit(0))
            .unionByName(new_df.withColumn("_priority", F.lit(1)))
        )
        window = Window.partitionBy("rate_date", "currency").orderBy(
            "_priority"
        )
        merged = (
            merged.withColumn("_row_number", F.row_number().over(window))
            .filter(F.col("_row_number") == 1)
            .drop("_row_number", "_priority")
        )
        os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
        merged.write.mode("overwrite").parquet(cache_path)
        cache_rows_total = merged.count()

    unsupported_pairs = {
        (order_date, currency)
        for order_date, currency in pairs
        if (order_date, currency) in unsupported
    }
    if unsupported_pairs:
        currencies = sorted({currency for _, currency in unsupported_pairs})
        print(
            f"[quality] fx unsupported_currencies={','.join(currencies)} "
            f"pairs={len(unsupported_pairs)} orders_are_left_unconverted"
        )

    print(
        f"[fx] pairs={len(pairs)} dates={len(pairs_by_date)} "
        f"api_calls={api_calls} cache_rows={cache_rows_total}"
    )
    return {
        "pairs": len(pairs),
        "dates": len(pairs_by_date),
        "api_calls": api_calls,
        "cache_rows": cache_rows_total,
        "unsupported_pairs": len(unsupported_pairs),
    }


def load_fx_rates(spark: SparkSession, cache_path: str) -> DataFrame:
    """Load the cached FX rates; never calls the API."""
    if not os.path.exists(cache_path):
        raise FileNotFoundError("FX cache missing, run fetch first.")
    return (
        spark.read.parquet(cache_path)
        .select(
            F.col("rate_date").cast("date").alias("rate_date"),
            F.col("currency").cast("string").alias("currency"),
            F.col("rate_to_usd").cast("double").alias("rate_to_usd"),
        )
    )
