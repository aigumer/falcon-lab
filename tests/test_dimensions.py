"""Synthetic tests for the snapshot as-of join helper."""

from src.warehouse.dimensions import join_dim_as_of


def _dim(spark):
    return spark.createDataFrame(
        [
            ("p1", "2026-08-24", "old"),
            ("p1", "2026-08-25", "new"),
            ("p2", "2026-08-25", "only-new"),
        ],
        ["id", "snapshot_date", "label"],
    )


def _fact(spark):
    return spark.createDataFrame(
        [
            ("f-old", "p1", "2026-08-24"),
            ("f-new", "p1", "2026-08-25"),
            ("f-after", "p1", "2026-08-26"),
            ("f-before", "p2", "2026-08-24"),
        ],
        ["fact_id", "placement_id", "event_date"],
    )


def test_join_dim_as_of_picks_old_and_new_snapshot(spark):
    fact = _fact(spark)
    out = join_dim_as_of(fact, _dim(spark), "placement_id", "id", "event_date")

    assert out.count() == fact.count()
    picked = {row["fact_id"]: row["snapshot_date"] for row in out.collect()}
    labels = {row["fact_id"]: row["label"] for row in out.collect()}

    assert picked["f-old"] == "2026-08-24"
    assert picked["f-new"] == "2026-08-25"
    assert picked["f-after"] == "2026-08-25"
    assert picked["f-before"] is None

    assert labels["f-old"] == "old"
    assert labels["f-new"] == "new"
    assert labels["f-before"] is None
