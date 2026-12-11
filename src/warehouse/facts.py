"""Warehouse fact tables: requests and impressions.
"""

from __future__ import annotations

import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.utils.fid import decode_fid_columns
from src.warehouse.dimensions import join_dim_as_of

FACT_REQUEST = "fact_request"
FACT_IMPRESSION = "fact_impression"

FACT_GRAIN_KEYS = {
    FACT_REQUEST: ("one row per request_id", "request_id"),
    FACT_IMPRESSION: ("one row per fid", "fid"),
}

_REQUEST_DATA_SCHEMA = StructType(
    [
        StructField(
            "orderData",
            StructType(
                [
                    StructField("amount", StringType(), True),
                    StructField("order_value", StringType(), True),
                    StructField("currency", StringType(), True),
                    StructField("provinceCode", StringType(), True),
                    StructField("country", StringType(), True),
                    StructField("paymenttype", StringType(), True),
                    StructField("language", StringType(), True),
                    StructField("shopdomain", StringType(), True),
                    StructField("orderid", StringType(), True),
                    StructField("cartItems", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "userIdentifiers",
            StructType(
                [
                    StructField("hashedEmail", StringType(), True),
                    StructField("hashedPhone", StringType(), True),
                    StructField("hashedCustomerShopifyId", StringType(), True),
                ]
            ),
            True,
        ),
        StructField("hasPartnerOffer", BooleanType(), True),
        StructField("pubSub1", StringType(), True),
        StructField("pubSub2", StringType(), True),
        StructField("offerCount", IntegerType(), True),
        StructField("isGdprUser", BooleanType(), True),
        StructField("template", IntegerType(), True),
    ]
)


def _staging_base(config: dict) -> str:
    return os.path.join(config["output_path"], "staging")


def _warehouse_base(config: dict) -> str:
    return os.path.join(config["output_path"], "warehouse")


def _read_staging(
    spark: SparkSession, config: dict, table: str, dt: str | None = None
) -> DataFrame:
    df = spark.read.format("delta").load(os.path.join(_staging_base(config), table))
    if dt is not None:
        df = df.filter(F.col("dt") == dt)
    return df


def _dedup_by_key(
    df: DataFrame,
    key: str,
    order_cols: list[str],
    label: str,
    dt: str,
) -> DataFrame:
    raw_rows = df.count()
    duplicate_keys = df.groupBy(key).count().filter(F.col("count") > 1).count()
    if duplicate_keys:
        print(
            f"[quality] {label} dt={dt} duplicate_{key}s={duplicate_keys}; "
            f"keeping one row per {key} ({', '.join(order_cols)} desc)"
        )
    order = [F.col(c).desc_nulls_last() for c in order_cols]
    window = Window.partitionBy(key).orderBy(*order)
    deduped = (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    deduped_rows = deduped.count()
    if deduped_rows != raw_rows:
        print(
            f"[quality] {label} dt={dt} rows_raw={raw_rows} "
            f"rows_deduped={deduped_rows}"
        )
    return deduped


def _log_quality(label: str, dt: str, issues: dict[str, int]) -> None:
    for issue, count in issues.items():
        if count:
            print(f"[quality] {label} dt={dt} {issue}={count}")


def _merge_by_key(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    key: str,
    partition_col: str,
    newer_condition: str | None = None,
) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy(partition_col)
            .save(path)
        )
        return
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    target = DeltaTable.forPath(spark, path)
    merge = target.alias("t").merge(df.alias("s"), f"t.{key} = s.{key}")
    if newer_condition:
        merge = merge.whenMatchedUpdateAll(condition=newer_condition)
    else:
        merge = merge.whenMatchedUpdateAll()
    merge.whenNotMatchedInsertAll().execute()


def _read_fact(
    spark: SparkSession, config: dict, table: str, dt: str
) -> DataFrame:
    df = spark.read.format("delta").load(
        os.path.join(_warehouse_base(config), table)
    )
    return df.filter(F.col("dt") == dt)


def build_fact_request(
    spark: SparkSession, config: dict, dt: str
) -> DataFrame:
    """One row per request_id, with request.data parsed and dim_placement as-of dt."""
    raw = _read_staging(spark, config, "requests", dt)
    null_keys = raw.filter(F.col("request_id").isNull()).count()
    if null_keys:
        print(f"[quality] {FACT_REQUEST} dt={dt} null_request_id={null_keys}")
    base = raw.filter(F.col("request_id").isNotNull())
    base = _dedup_by_key(
        base,
        "request_id",
        ["created_at", "_source_file"],
        FACT_REQUEST,
        dt,
    )

    parsed = base.withColumn(
        "_parsed", F.from_json(F.col("data"), _REQUEST_DATA_SCHEMA)
    )
    parse_errors = parsed.filter(
        F.col("data").isNotNull() & F.col("_parsed").isNull()
    ).count()
    if parse_errors:
        print(
            f"[quality] {FACT_REQUEST} dt={dt} data_parse_errors={parse_errors}"
        )

    context = parsed.select(
        F.col("request_id"),
        F.col("placement_id"),
        F.col("created_at"),
        F.col("customer_id"),
        F.col("session_id"),
        F.col("user_agent"),
        F.col("city"),
        F.col("state"),
        F.col("country"),
        F.col("has_preview").cast("boolean").alias("has_preview"),
        F.col("data").alias("data_raw"),
        F.coalesce(
            F.col("_parsed.orderData.orderid"),
            F.get_json_object(F.col("data"), "$.orderData.orderId"),
            F.get_json_object(F.col("data"), "$.orderData.orderID"),
        ).alias("order_id"),
        F.coalesce(
            F.col("_parsed.orderData.amount"),
            F.col("_parsed.orderData.order_value"),
        )
        .cast("double")
        .alias("order_amount"),
        F.col("_parsed.orderData.currency").alias("order_currency"),
        F.col("_parsed.orderData.provinceCode").alias("order_province_code"),
        F.col("_parsed.orderData.country").alias("order_country_data"),
        F.col("_parsed.orderData.paymenttype").alias("order_payment_type"),
        F.col("_parsed.orderData.language").alias("order_language"),
        F.col("_parsed.orderData.shopdomain").alias("order_shop_domain"),
        F.col("_parsed.orderData.cartItems").alias("order_cart_items_raw"),
        F.col("_parsed.userIdentifiers.hashedEmail").alias("hashed_email"),
        F.col("_parsed.userIdentifiers.hashedPhone").alias("hashed_phone"),
        F.col(
            "_parsed.userIdentifiers.hashedCustomerShopifyId"
        ).alias("hashed_customer_shopify_id"),
        F.col("_parsed.hasPartnerOffer").alias("has_partner_offer"),
        F.col("_parsed.pubSub1").alias("pub_sub_1"),
        F.col("_parsed.pubSub2").alias("pub_sub_2"),
        F.col("_parsed.offerCount").alias("offer_count"),
        F.col("_parsed.isGdprUser").alias("is_gdpr_user"),
        F.col("_parsed.template").alias("request_template"),
        F.lit(dt).alias("request_date"),
    )

    dims = spark.read.format("delta").load(
        os.path.join(_warehouse_base(config), "dim_placement")
    )
    joined = join_dim_as_of(
        context, dims, "placement_id", "id", "request_date"
    )

    dim_cols = [c for c in dims.columns if c not in ("id", "snapshot_date")]
    result = joined.select(
        *[F.col(c) for c in context.columns if c != "request_date"],
        F.col("snapshot_date").alias("placement_snapshot_date"),
        *[F.col(c) for c in dim_cols],
        F.col("request_date").alias("dt"),
    )

    _log_quality(
        FACT_REQUEST,
        dt,
        {
            "requests_with_null_placement_id": result.filter(
                F.col("placement_id").isNull()
            ).count(),
            "requests_without_dim_placement": result.filter(
                F.col("placement_id").isNotNull()
                & F.col("placement_snapshot_date").isNull()
            ).count(),
        },
    )
    return result


def build_fact_impression(
    spark: SparkSession, config: dict, dt: str
) -> DataFrame:
    """One row per fid, with outcomes and dim/fact context."""
    raw = _read_staging(spark, config, "impressions", dt)
    null_fids = raw.filter(F.col("fid").isNull()).count()
    if null_fids:
        print(f"[quality] {FACT_IMPRESSION} dt={dt} null_fid={null_fids}")
    base = raw.filter(F.col("fid").isNotNull())
    base = _dedup_by_key(
        base,
        "fid",
        ["created_at", "impression_id"],
        FACT_IMPRESSION,
        dt,
    )

    decoded = decode_fid_columns(base, "fid")
    invalid_fids = decoded.filter(~F.col("fid_valid")).count()
    if invalid_fids:
        print(
            f"[quality] {FACT_IMPRESSION} dt={dt} invalid_fid={invalid_fids}"
        )

    click_agg = (
        _read_staging(spark, config, "clicks")
        .groupBy("fid")
        .agg(F.count("*").alias("click_count"))
    )
    postback_agg = (
        _read_staging(spark, config, "postbacks")
        .groupBy("fid")
        .agg(
            F.count("*").alias("postback_count"),
            F.sum("revenue").alias("revenue"),
        )
    )
    with_outcomes = (
        decoded.join(click_agg, "fid", "left")
        .join(postback_agg, "fid", "left")
        .withColumn(
            "click_count", F.coalesce(F.col("click_count"), F.lit(0))
        )
        .withColumn(
            "postback_count",
            F.coalesce(F.col("postback_count"), F.lit(0)),
        )
        .withColumn("is_click", F.col("click_count") > 0)
        .withColumn("is_conversion", F.col("postback_count") > 0)
        .withColumn("impression_date", F.lit(dt))
    )

    dims = spark.read.format("delta").load(
        os.path.join(_warehouse_base(config), "dim_banner")
    )
    joined = join_dim_as_of(
        with_outcomes, dims, "banner_id", "id", "impression_date"
    )

    request_df = spark.read.format("delta").load(
        os.path.join(_warehouse_base(config), FACT_REQUEST)
    )
    request_context = request_df.select(
        F.col("request_id"),
        F.col("placement_id").alias("request_placement_id"),
        F.col("created_at").alias("request_created_at"),
        F.col("customer_id").alias("request_customer_id"),
        F.col("session_id").alias("request_session_id"),
        F.col("user_agent").alias("request_user_agent"),
        F.col("city").alias("request_city"),
        F.col("state").alias("request_state"),
        F.col("country").alias("request_country"),
        F.col("has_preview").alias("request_has_preview"),
        F.col("order_id").alias("request_order_id"),
        F.col("order_amount").alias("request_order_amount"),
        F.col("order_currency").alias("request_order_currency"),
        F.col("order_shop_domain").alias("request_shop_domain"),
        F.col("offer_count").alias("request_offer_count"),
        F.col("hashed_email").alias("request_hashed_email"),
        F.col("dt").alias("request_dt"),
    )
    enriched = joined.join(request_context, "request_id", "left")

    dim_cols = [c for c in dims.columns if c not in ("id", "snapshot_date")]
    request_cols = [c for c in request_context.columns if c != "request_id"]
    result = enriched.select(
        F.col("impression_id"),
        F.col("fid"),
        F.col("placement_id"),
        F.col("banner_id"),
        F.col("created_at"),
        F.col("status"),
        F.col("request_id"),
        F.col("position"),
        F.col("fid_valid"),
        F.col("click_count"),
        F.col("is_click"),
        F.col("postback_count"),
        F.col("is_conversion"),
        F.col("revenue"),
        F.col("snapshot_date").alias("banner_snapshot_date"),
        *[F.col(c) for c in dim_cols],
        *[F.col(c) for c in request_cols],
        F.col("impression_date").alias("dt"),
    )

    _log_quality(
        FACT_IMPRESSION,
        dt,
        {
            "impressions_without_dim_banner": result.filter(
                F.col("banner_snapshot_date").isNull()
            ).count(),
            "impressions_without_fact_request": result.filter(
                F.col("request_dt").isNull()
            ).count(),
            "impressions_without_click": result.filter(
                F.col("click_count") == 0
            ).count(),
            "impressions_without_postback": result.filter(
                F.col("postback_count") == 0
            ).count(),
            "invalid_fid": result.filter(~F.col("fid_valid")).count(),
        },
    )
    return result


def build_facts(
    spark: SparkSession, config: dict, dt: str
) -> dict[str, DataFrame]:
    """Build and MERGE both facts for one batch day."""
    request_df = build_fact_request(spark, config, dt)
    _merge_by_key(
        spark,
        request_df,
        os.path.join(_warehouse_base(config), FACT_REQUEST),
        "request_id",
        "dt",
        newer_condition=(
            "t.created_at IS NULL OR s.created_at > t.created_at"
        ),
    )

    impression_df = build_fact_impression(spark, config, dt)
    _merge_by_key(
        spark,
        impression_df,
        os.path.join(_warehouse_base(config), FACT_IMPRESSION),
        "fid",
        "dt",
        newer_condition=(
            "t.created_at IS NULL OR s.created_at > t.created_at "
            "OR (s.created_at = t.created_at "
            "AND s.impression_id > t.impression_id)"
        ),
    )
    return {
        FACT_REQUEST: _read_fact(spark, config, FACT_REQUEST, dt),
        FACT_IMPRESSION: _read_fact(spark, config, FACT_IMPRESSION, dt),
    }
