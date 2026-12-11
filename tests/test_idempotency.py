"""Test idempotent Delta partition overwrite."""

from pyspark.sql import functions as F


def test_partition_overwrite_is_idempotent(spark, tmp_path):
    path = str(tmp_path / "fact_test")
    df = spark.createDataFrame(
        [("fid-a", "2026-08-24", 10), ("fid-b", "2026-08-24", 20)],
        ["fid", "dt", "amount"],
    )

    writer = (
        df.write.format("delta").mode("overwrite")
        .option("replaceWhere", "dt = '2026-08-24'")
        .partitionBy("dt")
    )
    writer.save(path)

    before = spark.read.format("delta").load(path).agg(
        F.count("*").alias("count"), F.sum("amount").alias("amount_sum")
    ).first()

    (
        df.write.format("delta").mode("overwrite")
        .option("replaceWhere", "dt = '2026-08-24'")
        .partitionBy("dt")
        .save(path)
    )

    after = spark.read.format("delta").load(path).agg(
        F.count("*").alias("count"), F.sum("amount").alias("amount_sum")
    ).first()

    assert (before["count"], before["amount_sum"]) == (after["count"], after["amount_sum"])
