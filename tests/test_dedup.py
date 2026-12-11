"""Test the impression FID deduplication rule."""

from pyspark.sql import functions as F

from src.warehouse.facts import _dedup_by_key


def test_dedup_keeps_latest_impression(spark):
    df = spark.createDataFrame(
        [
            ("fid-a", "2026-08-24 10:00:00", "imp-1"),
            ("fid-a", "2026-08-24 11:00:00", "imp-2"),
            ("fid-b", "2026-08-24 09:00:00", "imp-3"),
        ],
        ["fid", "created_at", "impression_id"],
    ).withColumn("created_at", F.to_timestamp("created_at"))

    out = _dedup_by_key(df, "fid", ["created_at", "impression_id"], "test", "2026-08-24")

    assert out.count() == 2
    kept = out.filter(out.fid == "fid-a").first()
    assert kept["impression_id"] == "imp-2"
