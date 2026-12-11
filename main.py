"""Entry point"""

from __future__ import annotations

import argparse
import os

from src.config import load_config
from src.spark_session import get_spark
from src.staging.load import load_day
from src.warehouse.dimensions import build_dimensions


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


def main() -> int:
    args = parse_args()
    config = load_config(args.config)
    date = args.date or config["default_date"]

    spark = get_spark(config)
    print(f"started: date={date}, spark={spark.version}")

    if args.layer in ("staging", "all"):
        day_path = os.path.join(config["input_path"], f"dt={date}")
        staging_base = os.path.join(config["output_path"], "staging")
        summary = load_day(spark, day_path, staging_base, date)
        print_staging_summary(date, summary)

    if args.layer in ("warehouse", "all"):
        results = build_dimensions(spark, config, date)
        print_warehouse_summary(spark, config, date, results)

    if args.layer == "mart":
        print("[main] layer 'mart' is not implemented yet")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
