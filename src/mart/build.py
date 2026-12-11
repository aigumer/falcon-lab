"""ML mart: one row per shown slot with request-time features."""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.external.currency import FX_CACHE, load_fx_rates
from src.utils.ua import add_ua_features
from src.warehouse.dimensions import join_dim_as_of
from src.warehouse.facts import FACT_IMPRESSION, FACT_REQUEST

MART_TABLE = "ml_training_table"


def _warehouse_path(output_base: str, table: str) -> str:
    return os.path.join(output_base, "warehouse", table)


def _external_path(output_base: str) -> str:
    return os.path.join(
        os.path.dirname(os.path.abspath(output_base)),
        "external",
        FX_CACHE,
    )


def _attach_fx(
    df: DataFrame,
    fx: DataFrame,
    date_col: str = "request_date",
    currency_col: str = "currency",
) -> DataFrame:
    """Attach the latest cache rate on or before the order date."""
    base = (
        df.withColumn("_order_date", F.to_date(F.col(date_col)))
        .withColumn(
            "_currency",
            F.upper(F.trim(F.col(currency_col))),
        )
    )

    keys = (
        base.select("_order_date", "_currency")
        .filter(
            F.col("_order_date").isNotNull()
            & F.col("_currency").isNotNull()
            & (F.col("_currency") != "")
            & (F.col("_currency") != "USD")
        )
        .distinct()
    )
    fx_dates = fx.select(
        F.col("currency").alias("_currency"),
        F.col("rate_date").alias("_rate_date"),
    ).distinct()
    picked = (
        keys.join(fx_dates, "_currency", "left")
        .filter(F.col("_rate_date") <= F.col("_order_date"))
        .groupBy("_order_date", "_currency")
        .agg(F.max("_rate_date").alias("_rate_date"))
    )
    picked_fx = (
        picked.alias("p")
        .join(
            fx.alias("fx"),
            (F.col("p._currency") == F.col("fx.currency"))
            & (F.col("p._rate_date") == F.col("fx.rate_date")),
            "left",
        )
        .select(
            F.col("p._order_date"),
            F.col("p._currency"),
            F.col("fx.rate_to_usd").alias("_fx_rate"),
        )
    )
    joined = (
        base.alias("b")
        .join(
            picked_fx.alias("p"),
            (F.col("b._order_date") == F.col("p._order_date"))
            & (F.col("b._currency") == F.col("p._currency")),
            "left",
        )
        .select(
            *[F.col(f"b.{column}") for column in base.columns],
            F.col("p._fx_rate").alias("_fx_rate"),
        )
        .withColumn(
            "_rate_to_usd",
            F.when(
                F.col("_currency") == "USD", F.lit(1.0)
            ).otherwise(F.col("_fx_rate")),
        )
    )
    return joined


def build_ml_mart(
    spark: SparkSession,
    dt: str,
    output_base: str,
    external_path: str | None = None,
) -> DataFrame:
    """Build one row per fid with labels and request-time features."""
    impressions = (
        spark.read.format("delta")
        .load(_warehouse_path(output_base, FACT_IMPRESSION))
        .filter(F.col("dt") == dt)
        .select(
            "fid",
            "request_id",
            F.col("created_at").alias("impression_time"),
            "is_click",
            "is_conversion",
            "banner_id",
            "dt",
        )
    )

    request_context = (
        spark.read.format("delta")
        .load(_warehouse_path(output_base, FACT_REQUEST))
        .select(
            "request_id",
            F.col("placement_id").alias("placement_id"),
            F.to_date(F.col("dt")).alias("request_date"),
            F.col("order_amount").alias("amount"),
            F.col("order_currency").alias("currency"),
            F.col("user_agent").alias("user_agent"),
        )
    )
    with_request = impressions.join(
        request_context, "request_id", "left"
    )

    dim_placement = spark.read.format("delta").load(
        _warehouse_path(output_base, "dim_placement")
    )
    with_placement = join_dim_as_of(
        with_request,
        dim_placement,
        "placement_id",
        "id",
        "request_date",
    )

    dim_banner = spark.read.format("delta").load(
        _warehouse_path(output_base, "dim_banner")
    )
    with_banner = join_dim_as_of(
        with_placement,
        dim_banner,
        "banner_id",
        "id",
        "request_date",
    )

    with_ua = add_ua_features(with_banner, "user_agent")

    fx_path = (
        os.path.join(external_path, FX_CACHE)
        if external_path is not None
        else _external_path(output_base)
    )
    fx = load_fx_rates(spark, fx_path)
    with_fx = _attach_fx(with_ua, fx).withColumn(
        "amount_usd",
        F.when(
            F.col("amount").isNotNull()
            & F.col("_rate_to_usd").isNotNull(),
            F.col("amount") * F.col("_rate_to_usd"),
        ).otherwise(F.lit(None).cast("double")),
    )

    metrics = with_fx.agg(
        F.count("*").alias("rows"),
        F.sum(
            F.when(F.col("request_date").isNull(), 1).otherwise(0)
        ).alias("request_missing"),
        F.sum(
            F.when(F.col("amount").isNull(), 1).otherwise(0)
        ).alias("amount_missing"),
        F.sum(
            F.when(
                F.col("_currency").isNull()
                | (F.col("_currency") == ""),
                1,
            ).otherwise(0)
        ).alias("currency_missing"),
        F.sum(
            F.when(
                F.col("amount").isNotNull()
                & F.col("_currency").isNotNull()
                & (F.col("_currency") != "")
                & (F.col("_currency") != "USD")
                & F.col("_fx_rate").isNull(),
                1,
            ).otherwise(0)
        ).alias("fx_rate_missing"),
    ).first()
    print(
        f"[quality] ml_mart dt={dt} rows={metrics['rows']} "
        f"request_missing={metrics['request_missing']} "
        f"amount_missing={metrics['amount_missing']} "
        f"currency_missing={metrics['currency_missing']} "
        f"fx_rate_missing={metrics['fx_rate_missing']}"
    )

    result = (
        with_fx.withColumn(
            "hour", F.hour(F.col("impression_time"))
        )
        .withColumn(
            "day_of_week", F.dayofweek(F.col("impression_time"))
        )
        .withColumn(
            "is_weekend", F.col("day_of_week").isin(1, 7)
        )
        .select(
            F.col("fid"),
            F.col("request_id"),
            F.col("impression_time"),
            F.col("request_date"),
            F.col("is_click"),
            F.col("is_conversion"),
            F.col("amount_usd"),
            F.col("_currency").alias("currency"),
            F.col("device_type"),
            F.col("os"),
            F.col("browser"),
            F.col("placement_id"),
            F.col("site_id"),
            F.col("site_publisher_id").alias("publisher_id"),
            F.col("publisher_platform_id").alias("platform_id"),
            F.col("banner_id"),
            F.col("campaign_id"),
            F.col("campaign_advertiser_id").alias("advertiser_id"),
            F.col("hour"),
            F.col("day_of_week"),
            F.col("is_weekend"),
            F.col("dt"),
        )
    )

    target = os.path.join(output_base, "mart", MART_TABLE)
    (
        result.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"dt = '{dt}'")
        .partitionBy("dt")
        .save(target)
    )
    print(f"[mart] wrote {target} dt={dt}")
    return result
