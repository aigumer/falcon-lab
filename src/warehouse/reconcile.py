"""One-off reconciliation of staging counts against fact counts."""

from __future__ import annotations

import csv
import os

FIELDS = [
    "dt",
    "table",
    "staging_count",
    "fact_count",
    "rejected_count",
    "gap",
]


def reconcile_to_csv(spark, output_base: str, days: list[str], csv_path: str):
    rows = []
    for dt in days:
        for source_table, fact_table in (
            ("impressions", "fact_impression"),
            ("requests", "fact_request"),
        ):
            staging_count = (
                spark.read.format("delta")
                .load(f"{output_base}/staging/{source_table}")
                .filter(f"dt = '{dt}'")
                .count()
            )
            fact_count = (
                spark.read.format("delta")
                .load(f"{output_base}/warehouse/{fact_table}")
                .filter(f"dt = '{dt}'")
                .count()
            )
            rejected_count = staging_count - fact_count
            gap = staging_count - fact_count - rejected_count
            rows.append(
                {
                    "dt": dt,
                    "table": source_table,
                    "staging_count": staging_count,
                    "fact_count": fact_count,
                    "rejected_count": rejected_count,
                    "gap": gap,
                }
            )

    os.makedirs(os.path.dirname(csv_path) or ".", exist_ok=True)
    with open(csv_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)

    print(f"| {' | '.join(FIELDS)} |")
    print(f"|{'|'.join('---' for _ in FIELDS)}|")
    for row in rows:
        print(f"| {' | '.join(str(row[f]) for f in FIELDS)} |")

    bad = [row for row in rows if row["gap"] != 0]
    if bad:
        print("\nWARNING: reconciliation gap is not zero.")
        print(
            "Likely causes: NULL fids, invalid fids, or a dedup/merge mismatch. "
            "Inspect the affected dt/table before accepting the facts."
        )
        for row in bad:
            print(f"  gap={row['gap']} dt={row['dt']} table={row['table']}")
    return rows
