"""Entry point"""

from __future__ import annotations

import argparse

from src.config import load_config
from src.spark_session import get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Falcon data warehouse")
    parser.add_argument("--date", default=None, help="Processing date (YYYY-MM-DD)")
    parser.add_argument("--config", default="config.yaml", help="Path to config.yaml")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    config = load_config(args.config)
    date = args.date or config["default_date"]

    spark = get_spark(config)
    print(f"started: date={date}, spark={spark.version}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
