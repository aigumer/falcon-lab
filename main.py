"""Entry point"""

from __future__ import annotations

import argparse
import os
import datetime

from pyspark.sql import functions as F

from src.config import load_config
from src.external.currency import FX_CACHE, fetch_fx_rates, load_fx_rates
from src.mart.build import build_ml_mart
from src.quality.report import build_quality_report
from src.spark_session import get_spark
from src.staging.load import load_day
from src.warehouse.dimensions import build_dimensions
from src.warehouse.facts import FACT_IMPRESSION, FACT_REQUEST, build_facts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Falcon data warehouse")
    parser.add_argument("--date", default=None, help="Processing date (YYYY-MM-DD)")
    parser.add_argument("--config", default="config.yaml", help="Path to config.yaml")
    parser.add_argument(
        "--layer",
        choices=["staging", "warehouse", "mart", "all"],
        default="staging",
        help="Layer to build (default: staging)",
    )
    parser.add_argument(
        "--fetch-fx",
        action="store_true",
        help="Fetch missing FX rates into the external cache, then exit",
    )
    parser.add_argument("--start-date", default=None, help="First processing date (YYYY-MM-DD)")
    parser.add_argument("--end-date", default=None, help="Last processing date (YYYY-MM-DD)")
    return parser.parse_args()


def print_staging_summary(date: str, summary: dict) -> None:
    print(f"\nstaging summary for dt={date}")
    print(f"{'table':<24}{'status':<10}{'rows':>10}")
    for table_name, info in summary.items():
        print(f"{table_name:<24}{info['status']:<10}{info['rows']:>10}")
    total = sum(info["rows"] for info in summary.values())
    print(f"{'TOTAL':<24}{'':<10}{total:>10}")


def print_warehouse_summary(
    spark,
    config: dict,
    date: str,
    results: dict,
) -> None:
    print(f"\nwarehouse summary for snapshot_date={date}")
    print(f"{'table':<18}{'rows':>10}")
    for table_name, rows in results.items():
        print(f"{table_name:<18}{rows:>10}")

    warehouse_base = os.path.join(config["output_path"], "warehouse")
    print("snapshots currently in Delta:")
    for table_name in results:
        df = spark.read.format("delta").load(os.path.join(warehouse_base, table_name))
        parts = [
            f"{row['snapshot_date']}={row['count']}"
            for row in df.groupBy("snapshot_date")
            .count()
            .orderBy("snapshot_date")
            .toLocalIterator()
        ]
        print(f"  {table_name}: {', '.join(parts)}")


def print_fact_summary(date: str, results: dict) -> None:
    print(f"\nfact summary for dt={date}")

    request_df = results[FACT_REQUEST]
    request_row = request_df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("request_id").alias("keys"),
        F.sum(
            F.when(F.col("placement_snapshot_date").isNull(), 1).otherwise(0)
        ).alias("no_dim"),
    ).first()
    print(
        f"  {FACT_REQUEST}: rows={request_row['rows']} "
        f"distinct_request_id={request_row['keys']} "
        f"without_dim_placement={request_row['no_dim']}"
    )

    impression_df = results[FACT_IMPRESSION]
    impression_row = impression_df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("fid").alias("keys"),
        F.sum(F.when(F.col("is_click"), 1).otherwise(0)).alias("clicks"),
        F.sum(
            F.when(F.col("is_conversion"), 1).otherwise(0)
        ).alias("conversions"),
        F.sum("revenue").alias("revenue"),
        F.sum(
            F.when(F.col("banner_snapshot_date").isNull(), 1).otherwise(0)
        ).alias("no_dim"),
        F.sum(
            F.when(F.col("request_dt").isNull(), 1).otherwise(0)
        ).alias("no_request"),
        F.sum(
            F.when(F.col("click_count") == 0, 1).otherwise(0)
        ).alias("no_click"),
        F.sum(
            F.when(F.col("postback_count") == 0, 1).otherwise(0)
        ).alias("no_postback"),
        F.sum(F.when(~F.col("fid_valid"), 1).otherwise(0)).alias("invalid_fid"),
    ).first()
    print(
        f"  {FACT_IMPRESSION}: rows={impression_row['rows']} "
        f"distinct_fid={impression_row['keys']} "
        f"clicks={impression_row['clicks']} "
        f"conversions={impression_row['conversions']} "
        f"revenue={impression_row['revenue']}"
    )
    print(
        f"  {FACT_IMPRESSION} orphans: without_dim_banner="
        f"{impression_row['no_dim']} without_fact_request="
        f"{impression_row['no_request']} without_click="
        f"{impression_row['no_click']} without_postback="
        f"{impression_row['no_postback']} invalid_fid="
        f"{impression_row['invalid_fid']}"
    )


def print_fx_summary(fx_rates) -> None:
    row = fx_rates.agg(
        F.count("*").alias("rows"),
        F.countDistinct("currency").alias("currencies"),
        F.min("rate_date").alias("min_date"),
        F.max("rate_date").alias("max_date"),
    ).first()
    print(
        f"\nfx cache: rows={row['rows']} currencies={row['currencies']} "
        f"rate_dates={row['min_date']}..{row['max_date']}"
    )


def print_mart_summary(date: str, mart_df) -> None:
    row = mart_df.agg(
        F.count("*").alias("rows"),
        F.countDistinct("fid").alias("fids"),
        F.sum(
            F.when(F.col("amount_usd").isNull(), 1).otherwise(0)
        ).alias("amount_null"),
        F.sum(
            F.when(F.col("device_type").isNull(), 1).otherwise(0)
        ).alias("device_null"),
        F.sum(
            F.when(F.col("device_type") == "unknown", 1).otherwise(0)
        ).alias("device_unknown"),
        F.sum(F.when(F.col("is_click"), 1).otherwise(0)).alias("clicks"),
        F.sum(
            F.when(F.col("is_conversion"), 1).otherwise(0)
        ).alias("conversions"),
    ).first()

    rows = row["rows"] or 0
    amount_null = row["amount_null"] or 0
    device_null = row["device_null"] or 0
    device_unknown = row["device_unknown"] or 0
    amount_rate = f"{amount_null / rows:.2%}" if rows else "n/a"
    device_rate = f"{device_unknown / rows:.2%}" if rows else "n/a"

    print(f"\nml mart summary for dt={date}")
    print(f"  rows={rows} distinct_fid={row['fids']}")
    print(
        f"  amount_usd_null={amount_null} ({amount_rate}) "
        f"device_type_null={device_null} "
        f"device_type_unknown={device_unknown} ({device_rate})"
    )
    print(
        f"  clicks={row['clicks']} conversions={row['conversions']}"
    )


def main() -> int:
    args = parse_args()
    config = load_config(args.config)
    date = args.start_date or args.date or config["default_date"]

    spark = get_spark(config)
    print(f"started: date={date}, spark={spark.version}")

    if args.fetch_fx:
        fetch_fx_rates(
            spark,
            os.path.join(config["output_path"], "staging", "orders"),
            os.path.join(config["external_path"], FX_CACHE),
        )
        spark.stop()
        return 0

    # Parse the date range
    date_ranges = []
    if args.end_date:
        start_date = datetime.datetime.strptime(date, "%Y-%m-%d")
        end_date = datetime.datetime.strptime(args.end_date, "%Y-%m-%d")
        delta = end_date - start_date
        date_ranges = [
            (start_date + datetime.timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(delta.days + 1)
        ]
    else:
        date_ranges = [date]

    processed_dates = []
    for date in date_ranges:
        if args.layer in ("staging", "all"):
            day_path = os.path.join(config["input_path"], f"dt={date}")
            staging_base = os.path.join(config["output_path"], "staging")
            summary = load_day(spark, day_path, staging_base, date)
            print_staging_summary(date, summary)
            if args.layer == "all" and not any(
                info["rows"] for info in summary.values()
            ):
                print(
                    f"[pipeline] no source rows for dt={date}; "
                    "skipping downstream layers"
                )
                continue
        if args.layer == "all":
            processed_dates.append(date)

        if args.layer in ("warehouse", "all"):
            results = build_dimensions(spark, config, date)
            print_warehouse_summary(spark, config, date, results)
            fact_results = build_facts(spark, config, date)
            print_fact_summary(date, fact_results)

        if args.layer in ("mart", "all"):
            fx_rates = load_fx_rates(
                spark, os.path.join(config["external_path"], FX_CACHE)
            )
            print_fx_summary(fx_rates)
            mart_df = build_ml_mart(
                spark,
                date,
                config["output_path"],
                config["external_path"],
            )
            print_mart_summary(date, mart_df)

    if args.layer == "all":
        report_path = os.path.join(config["output_path"], "quality", "quality_report.csv")
        build_quality_report(spark, config["output_path"], processed_dates, report_path)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
