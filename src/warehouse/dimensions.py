"""Warehouse dimensions with explicit snapshot history.
"""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

DIM_PLACEMENT = "dim_placement"
DIM_BANNER = "dim_banner"

DIM_GRAIN_KEYS = {
    DIM_PLACEMENT: ("one placement row per id per snapshot", "id + snapshot_date"),
    DIM_BANNER: ("one banner row per id per snapshot", "id + snapshot_date"),
}


def _read_snapshot(spark: SparkSession, staging_base: str, table: str, snapshot_date: str) -> DataFrame:
    df = spark.read.format("delta").load(os.path.join(staging_base, table))
    return df.filter(F.col("dt") == snapshot_date)


def _dedup_snapshot(df: DataFrame, table: str, snapshot_date: str) -> DataFrame:
    """Enforce one row per id inside a single snapshot, logging duplicates."""
    raw_rows = df.count()
    duplicate_ids = (
        df.groupBy("id").count().filter(F.col("count") > 1).count()
    )
    if duplicate_ids:
        print(
            f"[quality] {table} snapshot={snapshot_date} duplicate_ids={duplicate_ids}; "
            "keeping one row per id (updated_at desc tie-break)"
        )

    order_cols = [c for c in ("updated_at", "created_at") if c in df.columns]
    if order_cols:
        order = [F.col(c).desc_nulls_last() for c in order_cols]
    else:
        order = [F.col("id")]

    window = Window.partitionBy("id").orderBy(*order)
    deduped = (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    deduped_rows = deduped.count()
    if deduped_rows != raw_rows:
        print(
            f"[quality] {table} snapshot={snapshot_date} "
            f"rows_raw={raw_rows} rows_deduped={deduped_rows}"
        )
    return deduped


def _load_source(
    spark: SparkSession,
    staging_base: str,
    table: str,
    snapshot_date: str,
) -> tuple[DataFrame, int]:
    deduped = _dedup_snapshot(
        _read_snapshot(spark, staging_base, table, snapshot_date),
        table,
        snapshot_date,
    )
    return deduped, deduped.count()


def _log_quality(dim_name: str, snapshot_date: str, issues: dict[str, int]) -> None:
    for issue, count in issues.items():
        if count:
            print(f"[quality] {dim_name} snapshot={snapshot_date} {issue}={count}")


def build_dim_placement(
    spark: SparkSession,
    staging_base: str,
    snapshot_date: str,
) -> DataFrame:
    """placement -> site -> publisher -> platform -> category, LEFT JOINs only."""
    p, expected_rows = _load_source(spark, staging_base, "placement", snapshot_date)
    s, _ = _load_source(spark, staging_base, "site", snapshot_date)
    pub, _ = _load_source(spark, staging_base, "publisher", snapshot_date)
    pl, _ = _load_source(spark, staging_base, "platform", snapshot_date)
    c, _ = _load_source(spark, staging_base, "category", snapshot_date)

    p, s, pub, pl, c = (
        p.alias("p"),
        s.alias("s"),
        pub.alias("pub"),
        pl.alias("pl"),
        c.alias("c"),
    )
    joined = (
        p.join(s, F.col("p.site_id") == F.col("s.id"), "left")
        .join(pub, F.col("s.publisher_id") == F.col("pub.id"), "left")
        .join(pl, F.col("pub.platform_id") == F.col("pl.id"), "left")
        .join(c, F.col("s.category_id") == F.col("c.id"), "left")
    )

    _log_quality(
        DIM_PLACEMENT,
        snapshot_date,
        {
            "placement_with_null_site_id": joined.filter(F.col("p.site_id").isNull()).count(),
            "placement_without_site": joined.filter(
                F.col("p.site_id").isNotNull() & F.col("s.id").isNull()
            ).count(),
            "site_without_publisher": joined.filter(
                F.col("s.publisher_id").isNotNull() & F.col("pub.id").isNull()
            ).count(),
            "publisher_without_platform": joined.filter(
                F.col("pub.platform_id").isNotNull() & F.col("pl.id").isNull()
            ).count(),
            "site_without_category": joined.filter(
                F.col("s.category_id").isNotNull() & F.col("c.id").isNull()
            ).count(),
        },
    )

    result = joined.select(
        F.lit(snapshot_date).cast("string").alias("snapshot_date"),
        F.col("p.id").alias("id"),
        F.col("p.name").alias("placement_name"),
        F.col("p.type").alias("placement_type"),
        F.col("p.template").alias("placement_template"),
        F.col("p.is_test_mode").alias("placement_is_test_mode"),
        F.col("p.site_id").alias("site_id"),
        F.col("p.surface_type").alias("placement_surface_type"),
        F.col("p.user_initiated").alias("placement_user_initiated"),
        F.col("p.created_at").alias("placement_created_at"),
        F.col("p.updated_at").alias("placement_updated_at"),
        F.col("s.name").alias("site_name"),
        F.col("s.domain").alias("site_domain"),
        F.col("s.status").alias("site_status"),
        F.col("s.ads_enabled").alias("site_ads_enabled"),
        F.col("s.category_id").alias("site_category_id"),
        F.col("s.publisher_id").alias("site_publisher_id"),
        F.col("s.order_volume").alias("site_order_volume"),
        F.col("s.average_order").alias("site_average_order"),
        F.col("s.created_at").alias("site_created_at"),
        F.col("s.updated_at").alias("site_updated_at"),
        F.col("pub.name").alias("publisher_name"),
        F.col("pub.status").alias("publisher_status"),
        F.col("pub.ads_enabled").alias("publisher_ads_enabled"),
        F.col("pub.seller").alias("publisher_seller"),
        F.col("pub.rev_share_percentage").alias("publisher_rev_share_percentage"),
        F.col("pub.platform_id").alias("publisher_platform_id"),
        F.col("pub.created_at").alias("publisher_created_at"),
        F.col("pub.updated_at").alias("publisher_updated_at"),
        F.col("pl.name").alias("platform_name"),
        F.col("pl.is_active").alias("platform_is_active"),
        F.col("c.name").alias("category_name"),
        F.col("c.parent_category_id").alias("category_parent_category_id"),
    )

    actual_rows = result.count()
    if actual_rows != expected_rows:
        raise RuntimeError(
            f"{DIM_PLACEMENT} snapshot={snapshot_date}: grain broken, "
            f"expected {expected_rows} rows, got {actual_rows}"
        )
    return result


def build_dim_banner(
    spark: SparkSession,
    staging_base: str,
    snapshot_date: str,
) -> DataFrame:
    """banner -> campaign -> advertiser -> category, LEFT JOINs only."""
    b, expected_rows = _load_source(spark, staging_base, "banner", snapshot_date)
    camp, _ = _load_source(spark, staging_base, "campaign", snapshot_date)
    adv, _ = _load_source(spark, staging_base, "advertiser", snapshot_date)
    cat, _ = _load_source(spark, staging_base, "category", snapshot_date)

    b, camp, adv, cat = (
        b.alias("b"),
        camp.alias("camp"),
        adv.alias("adv"),
        cat.alias("cat"),
    )
    joined = (
        b.join(camp, F.col("b.campaign_id") == F.col("camp.id"), "left")
        .join(adv, F.col("camp.advertiser_id") == F.col("adv.id"), "left")
        .join(cat, F.col("camp.category_id") == F.col("cat.id"), "left")
    )

    _log_quality(
        DIM_BANNER,
        snapshot_date,
        {
            "banner_with_null_campaign_id": joined.filter(F.col("b.campaign_id").isNull()).count(),
            "banner_without_campaign": joined.filter(
                F.col("b.campaign_id").isNotNull() & F.col("camp.id").isNull()
            ).count(),
            "campaign_without_advertiser": joined.filter(
                F.col("camp.advertiser_id").isNotNull() & F.col("adv.id").isNull()
            ).count(),
            "campaign_without_category": joined.filter(
                F.col("camp.category_id").isNotNull() & F.col("cat.id").isNull()
            ).count(),
        },
    )

    result = joined.select(
        F.lit(snapshot_date).cast("string").alias("snapshot_date"),
        F.col("b.id").alias("id"),
        F.col("b.name").alias("banner_name"),
        F.col("b.title").alias("banner_title"),
        F.col("b.weight").alias("banner_weight"),
        F.col("b.campaign_id").alias("campaign_id"),
        F.col("b.is_active").alias("banner_is_active"),
        F.col("b.banner_type").alias("banner_type"),
        F.col("b.created_at").alias("banner_created_at"),
        F.col("b.updated_at").alias("banner_updated_at"),
        F.col("camp.name").alias("campaign_name"),
        F.col("camp.category_id").alias("campaign_category_id"),
        F.col("camp.weight").alias("campaign_weight"),
        F.col("camp.priority").alias("campaign_priority"),
        F.col("camp.cpa").alias("campaign_cpa"),
        F.col("camp.cpa_source").alias("campaign_cpa_source"),
        F.col("camp.advertiser_id").alias("campaign_advertiser_id"),
        F.col("camp.created_at").alias("campaign_created_at"),
        F.col("camp.updated_at").alias("campaign_updated_at"),
        F.col("adv.name").alias("advertiser_name"),
        F.col("adv.payout").alias("advertiser_payout"),
        F.col("adv.created_at").alias("advertiser_created_at"),
        F.col("adv.updated_at").alias("advertiser_updated_at"),
        F.col("cat.name").alias("category_name"),
        F.col("cat.parent_category_id").alias("category_parent_category_id"),
    )

    actual_rows = result.count()
    if actual_rows != expected_rows:
        raise RuntimeError(
            f"{DIM_BANNER} snapshot={snapshot_date}: grain broken, "
            f"expected {expected_rows} rows, got {actual_rows}"
        )
    return result


def _write_dimension(
    df: DataFrame,
    warehouse_base: str,
    table_name: str,
    snapshot_date: str,
) -> None:
    target = os.path.join(warehouse_base, table_name)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"snapshot_date = '{snapshot_date}'")
        .partitionBy("snapshot_date")
        .save(target)
    )


def build_dimensions(
    spark: SparkSession,
    config: dict,
    snapshot_date: str,
) -> dict[str, int]:
    """Build both dimensions for one snapshot_date and return row counts."""
    staging_base = os.path.join(config["output_path"], "staging")
    warehouse_base = os.path.join(config["output_path"], "warehouse")

    for base_table in ("placement", "banner"):
        rows = (
            _read_snapshot(spark, staging_base, base_table, snapshot_date).count()
        )
        if rows == 0:
            raise ValueError(
                f"No staging rows for {base_table} dt={snapshot_date}; "
                "run --layer staging first"
            )

    results = {}
    for table_name, builder in (
        (DIM_PLACEMENT, build_dim_placement),
        (DIM_BANNER, build_dim_banner),
    ):
        df = builder(spark, staging_base, snapshot_date)
        rows = df.count()
        _write_dimension(df, warehouse_base, table_name, snapshot_date)
        print(f"[warehouse] {table_name} snapshot={snapshot_date} rows={rows}")
        results[table_name] = rows
    return results


def join_dim_as_of(
    fact_df: DataFrame,
    dim_df: DataFrame,
    fact_key: str,
    dim_key: str,
    fact_date_col: str,
) -> DataFrame:
    """Attach the latest dimension snapshot with snapshot_date <= fact_date.

    The result has exactly one dimension row per fact row. Facts earlier than
    every snapshot keep NULL dimension attributes. ``fact_date_col`` may be a
    date, timestamp or ISO date string; it is normalised with to_date.
    """
    fact_keys = fact_df.select(
        F.col(fact_key).alias("_fact_key"),
        F.to_date(F.col(fact_date_col)).alias("_fact_date"),
    ).distinct()

    dim_dates = dim_df.select(
        F.col(dim_key).alias("_dim_key"),
        F.to_date(F.col("snapshot_date")).alias("_dim_date"),
    ).distinct()

    picked = (
        fact_keys.join(
            dim_dates,
            F.col("_fact_key") == F.col("_dim_key"),
            "left",
        )
        .filter(
            F.col("_dim_date").isNotNull()
            & (F.col("_dim_date") <= F.col("_fact_date"))
        )
        .groupBy("_fact_key", "_fact_date")
        .agg(F.max("_dim_date").alias("_picked_date"))
    )

    joined = (
        fact_df.alias("f")
        .join(
            picked.alias("p"),
            (F.col(f"f.{fact_key}") == F.col("p._fact_key"))
            & (F.to_date(F.col(f"f.{fact_date_col}")) == F.col("p._fact_date")),
            "left",
        )
        .join(
            dim_df.alias("d"),
            (F.col(f"f.{fact_key}") == F.col(f"d.{dim_key}"))
            & (F.to_date(F.col("d.snapshot_date")) == F.col("p._picked_date")),
            "left",
        )
    )

    selected = [F.col(f"f.{c}") for c in fact_df.columns]
    seen = set(fact_df.columns)
    for column in dim_df.columns:
        if column == dim_key:
            continue
        output_name = column if column not in seen else f"{column}_dim"
        seen.add(output_name)
        selected.append(F.col(f"d.{column}").alias(output_name))
    return joined.select(*selected)
