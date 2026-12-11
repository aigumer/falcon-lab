"""SparkSession factory wired for Delta Lake."""

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(config: dict) -> SparkSession:
    """Build (or reuse) a SparkSession with Delta extensions and catalog."""
    spark_cfg = config.get("spark", {})
    master = spark_cfg.get("master", "local[*]")
    os.environ["PYSPARK_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.master(master)
        .appName(spark_cfg["app_name"])
        .config(
            "spark.sql.shuffle.partitions",
            str(spark_cfg["shuffle_partitions"]),
        )
        .config("spark.driver.memory", spark_cfg["driver_memory"])
        .config("spark.pyspark.python", sys.executable)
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
