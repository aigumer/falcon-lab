"""Small quality report for staging, warehouse facts, and the ML mart."""

from __future__ import annotations

import csv
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


_COLUMNS = [
    "dt",
    "table",
    "check_name",
    "failed_count",
    "example",
    "action_taken",
]


def _load_delta(spark: SparkSession, output_base: str, layer: str, table: str) -> DataFrame:
    return spark.read.format("delta").load(os.path.join(output_base, layer, table))


def _first_value(df: DataFrame, column: str) -> str:
    row = df.select(F.col(column)).filter(F.col(column).isNotNull()).limit(1).first()
    return str(row[0]) if row is not None else "none"


def _print_markdown(rows: list[dict]) -> None:
    print("| " + " | ".join(_COLUMNS) + " |")
    print("| " + " | ".join("---" for _ in _COLUMNS) + " |")
    for row in rows:
        print("| " + " | ".join(str(row[column]) for column in _COLUMNS) + " |")


def build_quality_report(
    spark: SparkSession,
    output_base: str,
    days: list[str],
    csv_path: str,
) -> list[dict]:
    """Build the five mandated quality checks and write one CSV row per table/check."""
    rows: list[dict] = []

    staging_tables = ("impressions", "requests", "clicks", "postbacks", "orders")

    for dt in days:
        for table in staging_tables:
            df = _load_delta(spark, output_base, "staging", table).filter(F.col("dt") == dt)
            count = df.count()
            rows.append({
                "dt": dt,
                "table": table,
                "check_name": "staging_row_count",
                "failed_count": 0,
                "example": f"{count} rows",
                "action_taken": "loaded as-is",
            })

        impressions = _load_delta(spark, output_base, "staging", "impressions").filter(F.col("dt") == dt)
        staging_count = impressions.count()
        duplicate_counts = impressions.groupBy("fid").count().filter(F.col("count") > 1)
        duplicate_count = duplicate_counts.count()
        failed = staging_count - impressions.select("fid").distinct().count()
        duplicate_fid = _first_value(duplicate_counts, "fid")
        rows.append({
            "dt": dt,
            "table": "impressions",
            "check_name": "duplicate_fid_before_dedup",
            "failed_count": failed,
            "example": duplicate_fid if duplicate_count else "none",
            "action_taken": "kept latest by created_at/impression_id; rest rejected; see reconciliation.csv",
        })

        null_impressions = impressions.filter(F.col("fid").isNull()).count()
        rows.append({
            "dt": dt,
            "table": "impressions",
            "check_name": "null_keys",
            "failed_count": null_impressions,
            "example": "fid IS NULL" if null_impressions else "none",
            "action_taken": "logged; invalid fid kept with NULL context in fact_impression",
        })

        requests = _load_delta(spark, output_base, "staging", "requests").filter(F.col("dt") == dt)
        null_requests = requests.filter(F.col("request_id").isNull()).count()
        rows.append({
            "dt": dt,
            "table": "requests",
            "check_name": "null_keys",
            "failed_count": null_requests,
            "example": "request_id IS NULL" if null_requests else "none",
            "action_taken": "rejected; one row per non-null request_id",
        })

        fact_request = _load_delta(spark, output_base, "warehouse", "fact_request").filter(F.col("dt") == dt)
        request_orphans = fact_request.filter(
            F.col("placement_id").isNotNull() & F.col("placement_snapshot_date").isNull()
        )
        request_orphan_count = request_orphans.count()
        request_orphan_example = _first_value(request_orphans, "placement_id")
        rows.append({
            "dt": dt,
            "table": "fact_request",
            "check_name": "orphan_facts",
            "failed_count": request_orphan_count,
            "example": request_orphan_example,
            "action_taken": "preserved with NULL dimension attributes (LEFT JOIN), not dropped",
        })

        fact_impression = _load_delta(spark, output_base, "warehouse", "fact_impression").filter(F.col("dt") == dt)
        impression_orphans = fact_impression.filter(
            F.col("banner_id").isNotNull() & F.col("banner_snapshot_date").isNull()
        )
        impression_orphan_count = impression_orphans.count()
        impression_orphan_example = _first_value(impression_orphans, "banner_id")
        rows.append({
            "dt": dt,
            "table": "fact_impression",
            "check_name": "orphan_facts",
            "failed_count": impression_orphan_count,
            "example": impression_orphan_example,
            "action_taken": "preserved with NULL dimension attributes (LEFT JOIN), not dropped",
        })

        mart = _load_delta(spark, output_base, "mart", "ml_training_table").filter(F.col("dt") == dt)
        incomplete = mart.filter(
            F.col("amount_usd").isNull()
            | F.col("device_type").isNull()
            | (F.col("device_type") == "unknown")
        )
        incomplete_count = incomplete.count()
        incomplete_example = "amount_usd NULL"
        amount_null = incomplete.filter(F.col("amount_usd").isNull()).limit(1).count()
        if not amount_null:
            incomplete_example = "device_type unknown"
        rows.append({
            "dt": dt,
            "table": "ml_training_table",
            "check_name": "mart_completeness",
            "failed_count": incomplete_count,
            "example": incomplete_example,
            "action_taken": "kept; amount_usd NULL where FX/rate missing, device_type unknown where UA unparseable",
        })

    os.makedirs(os.path.dirname(os.path.abspath(csv_path)), exist_ok=True)
    with open(csv_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    _print_markdown(rows)
    return rows
