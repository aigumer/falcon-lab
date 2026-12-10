"""Staging load: faithful, partitioned Delta copies of every input table.

No cleaning, deduplication, filtering, joining or data-column transformation
happens here. The only added columns are ``dt``, ``_source_file`` and
``_ingest_ts``. Each table is written to its own Delta table and every run is
idempotent through ``replaceWhere`` on the ``dt`` partition.
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType

from src.schemas import (
    ADVERTISER_SCHEMA,
    BANNER_SCHEMA,
    CAMPAIGN_ENRICHMENT_SCHEMA,
    CAMPAIGN_SCHEMA,
    CATEGORY_SCHEMA,
    CLICKS_SCHEMA,
    IMPRESSIONS_SCHEMA,
    ORDERS_SCHEMA,
    PLACEMENT_SCHEMA,
    PLATFORM_SCHEMA,
    POSTBACKS_SCHEMA,
    PUBLISHER_SCHEMA,
    REQUESTS_SCHEMA,
    SITE_ENRICHMENT_SCHEMA,
    SITE_SCHEMA,
)

TABLE_SPECS = {
    "requests": {"path": "requests", "format": "json", "schema": REQUESTS_SCHEMA},
    "impressions": {"path": "impressions", "format": "parquet", "schema": IMPRESSIONS_SCHEMA},
    "clicks": {"path": "clicks", "format": "parquet", "schema": CLICKS_SCHEMA},
    "postbacks": {"path": "postbacks", "format": "parquet", "schema": POSTBACKS_SCHEMA},
    "orders": {"path": "orders.csv", "format": "csv", "schema": ORDERS_SCHEMA},
    "placement": {"path": "dims/placement.csv", "format": "csv", "schema": PLACEMENT_SCHEMA},
    "site": {"path": "dims/site.csv", "format": "csv", "schema": SITE_SCHEMA},
    "publisher": {"path": "dims/publisher.csv", "format": "csv", "schema": PUBLISHER_SCHEMA},
    "platform": {"path": "dims/platform.csv", "format": "csv", "schema": PLATFORM_SCHEMA},
    "category": {"path": "dims/category.csv", "format": "csv", "schema": CATEGORY_SCHEMA},
    "banner": {"path": "dims/banner.csv", "format": "csv", "schema": BANNER_SCHEMA},
    "campaign": {"path": "dims/campaign.csv", "format": "csv", "schema": CAMPAIGN_SCHEMA},
    "advertiser": {"path": "dims/advertiser.csv", "format": "csv", "schema": ADVERTISER_SCHEMA},
    "site_enrichment": {
        "path": "enrichment/site_enrichment.jsonl",
        "format": "json",
        "schema": SITE_ENRICHMENT_SCHEMA,
    },
    "campaign_enrichment": {
        "path": "enrichment/campaign_enrichment.jsonl",
        "format": "json",
        "schema": CAMPAIGN_ENRICHMENT_SCHEMA,
    },
}


def _read(spark: SparkSession, file_path: str, schema: StructType, fmt: str) -> DataFrame:
    reader = spark.read.schema(schema)
    if fmt == "json":
        return reader.json(file_path)
    if fmt == "parquet":
        return reader.parquet(file_path)
    if fmt == "csv":
        return reader.option("header", True).csv(file_path)
    raise ValueError(f"Unsupported staging format: {fmt}")


def _with_tracing(df: DataFrame, dt: str, source_file) -> DataFrame:
    return (
        df.withColumn("dt", F.lit(dt))
        .withColumn("_source_file", source_file)
        .withColumn("_ingest_ts", F.current_timestamp())
    )


def _write(df: DataFrame, output_base: str, table_name: str, dt: str) -> None:
    target = os.path.join(output_base, table_name)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"dt = '{dt}'")
        .partitionBy("dt")
        .save(target)
    )


def _write_empty(
    spark: SparkSession,
    schema: StructType,
    table_name: str,
    output_base: str,
    dt: str,
) -> int:
    df = spark.createDataFrame([], schema)
    df = _with_tracing(df, dt, F.lit(None).cast(StringType()))
    _write(df, output_base, table_name, dt)
    return 0


def load_table(
    spark: SparkSession,
    file_path: str,
    schema: StructType,
    table_name: str,
    output_base: str,
    dt: str,
    fmt: str,
) -> int:
    """Read one source file/directory with an explicit schema and write Delta."""
    df = _read(spark, file_path, schema, fmt)
    df = _with_tracing(df, dt, F.input_file_name())
    rows = df.count()
    _write(df, output_base, table_name, dt)
    return rows


def load_day(
    spark: SparkSession,
    day_path: str,
    output_base: str,
    dt: str,
) -> dict:
    """Load every staging table for one day. Missing sources yield empty tables."""
    results = {}
    for table_name, spec in TABLE_SPECS.items():
        file_path = os.path.join(day_path, spec["path"])
        if os.path.exists(file_path):
            rows = load_table(
                spark=spark,
                file_path=file_path,
                schema=spec["schema"],
                table_name=table_name,
                output_base=output_base,
                dt=dt,
                fmt=spec["format"],
            )
            status = "loaded"
        else:
            print(
                f"[staging] MISSING {table_name}: {file_path}; "
                f"writing empty Delta partition for dt={dt}"
            )
            rows = _write_empty(
                spark=spark,
                schema=spec["schema"],
                table_name=table_name,
                output_base=output_base,
                dt=dt,
            )
            status = "missing"
        results[table_name] = {"rows": rows, "status": status}
    return results
