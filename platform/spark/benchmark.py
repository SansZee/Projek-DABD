#!/usr/bin/env python3
"""Hitung throughput/latency event -> Silver untuk jendela benchmark."""

import argparse
import csv
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F

from common import spark_session

ROOT = "s3a://traffic/silver"


def stats(spark, topic, since):
    df = spark.read.format("delta").load(f"{ROOT}/{topic}")
    cutoff = F.to_timestamp(F.lit(since), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    df = df.filter(F.col("ingest_ts") >= cutoff)
    rows = df.count()
    if rows == 0:
        return rows, None, None
    latency = (
        df.withColumn("latency_s", F.unix_timestamp("ingest_ts") - F.unix_timestamp("event_time"))
        .filter(F.col("latency_s") >= 0)
    )
    n = latency.count()
    if n == 0:
        return rows, None, None
    p50, p95 = latency.approxQuantile("latency_s", [0.5, 0.95], 0.01)
    return rows, p50, p95


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True, help="ISO UTC, mis. 2026-11-30T12:00:00Z")
    ap.add_argument("--bronze-seconds", type=float, required=True)
    ap.add_argument("--silver-seconds", type=float, required=True)
    ap.add_argument("--produced", type=int, default=0)
    args = ap.parse_args()

    spark = spark_session("benchmark")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    rows = []
    for topic in ("traffic.vehicle_seen.v1", "traffic.violation.v1"):
        count, p50, p95 = stats(spark, topic, args.since)
        rows.append(
            {
                "dataset": topic,
                "rows": count,
                "produced": args.produced,
                "bronze_seconds": round(args.bronze_seconds, 3),
                "silver_seconds": round(args.silver_seconds, 3),
                "bronze_rows_per_s": round(count / args.bronze_seconds, 2) if args.bronze_seconds else 0,
                "silver_rows_per_s": round(count / args.silver_seconds, 2) if args.silver_seconds else 0,
                "latency_p50_s": p50,
                "latency_p95_s": p95,
            }
        )
    spark.stop()

    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
