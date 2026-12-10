"""SparkSession factory wired for Delta Lake."""

from __future__ import annotations

import os

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def _drop_incompatible_spark_home() -> None:
    """Use the pip-installed PySpark when SPARK_HOME points at another version."""
    spark_home = os.environ.get("SPARK_HOME")
    if not spark_home:
        return
    try:
        with open(os.path.join(spark_home, "RELEASE"), "r", encoding="utf-8") as fh:
            release = fh.readline()
    except OSError:
        return
    if pyspark.__version__ not in release:
        os.environ.pop("SPARK_HOME", None)


_drop_incompatible_spark_home()


def get_spark(config: dict) -> SparkSession:
    """Build (or reuse) a SparkSession with Delta extensions and catalog."""
    spark_cfg = config.get("spark", {})
    master = spark_cfg.get("master", "local[*]")

    builder = (
        SparkSession.builder.master(master)
        .appName(spark_cfg["app_name"])
        .config(
            "spark.sql.shuffle.partitions",
            str(spark_cfg["shuffle_partitions"]),
        )
        .config("spark.driver.memory", spark_cfg["driver_memory"])
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    if master.startswith("local"):
        builder = builder.config("spark.ui.enabled", "false")

    return configure_spark_with_delta_pip(builder).getOrCreate()
