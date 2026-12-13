#!/usr/bin/env python3
"""Publish Gold Delta tables into Postgres marts with idempotent upserts."""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import psycopg
from pyspark.sql import functions as F

from common import spark_session

ROOT = "s3a://traffic"


def read_gold(spark, name):
    return spark.read.format("delta").load(f"{ROOT}/gold/{name}")


def read_silver(spark, name):
    return spark.read.format("delta").load(f"{ROOT}/silver/{name}")


def upsert(conn, table, columns, rows, keys):
    if not rows:
        print(f"{table}: rows=0 skip")
        return
    placeholders = ",".join(["%s"] * len(columns))
    updates = ",".join(f"{name}=EXCLUDED.{name}" for name in columns if name not in keys)
    sql = (
        f"INSERT INTO mart.{table} ({','.join(columns)}) VALUES ({placeholders}) "
        f"ON CONFLICT ({','.join(keys)}) DO UPDATE SET {updates}"
    )
    with conn.cursor() as cursor:
        cursor.executemany(sql, rows)
    conn.commit()
    print(f"{table}: rows={len(rows)} upsert")


def _as_utc_timestamp(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    return value


def build_frames(spark):
    features = read_gold(spark, "features_camera_hourly")
    traffic = features.select("camera_id", "hour_start", "vehicle_count")

    violations = read_gold(spark, "agg_violation_hourly").select(
        "camera_id", "hour_start", "rule", "kind", F.col("violation_count").alias("count")
    )

    vehicle_daily = (
        read_gold(spark, "fact_vehicle_pass")
        .groupBy("camera_id", F.col("event_date").alias("date"))
        .agg(F.countDistinct("event_id").alias("vehicles"))
    )
    violation_daily = (
        read_gold(spark, "fact_violation")
        .groupBy("camera_id", F.col("event_date").alias("date"))
        .agg(F.countDistinct("event_id").alias("violations"))
    )
    daily = (
        vehicle_daily.join(violation_daily, ["camera_id", "date"], "full_outer")
        .fillna({"vehicles": 0, "violations": 0})
        .withColumn(
            "violation_rate",
            F.when(F.col("vehicles") > 0, F.col("violations") / F.col("vehicles")).otherwise(
                F.lit(None).cast("double")
            ),
        )
    )

    freshness_rows = []
    for dataset, frame, column in (
        ("silver_vehicle_seen", read_silver(spark, "traffic.vehicle_seen.v1"), "event_time"),
        ("silver_violation", read_silver(spark, "traffic.violation.v1"), "event_time"),
        ("gold_fact_vehicle_pass", read_gold(spark, "fact_vehicle_pass"), "event_time"),
        ("gold_fact_violation", read_gold(spark, "fact_violation"), "event_time"),
    ):
        value = frame.agg(F.max(column)).first()[0]
        freshness_rows.append((dataset, value, datetime.now(timezone.utc)))
    feature_max = features.agg(F.max("hour_start")).first()[0]
    freshness_rows.append(("gold_features_camera_hourly", feature_max, datetime.now(timezone.utc)))
    freshness = spark.createDataFrame(
        freshness_rows, "dataset string, max_event_ts timestamp, updated_at timestamp"
    )

    return {
        "mart_traffic_hourly": (
            traffic,
            ["camera_id", "hour_start", "vehicle_count"],
            ["camera_id", "hour_start"],
        ),
        "mart_violation_hourly": (
            violations,
            ["camera_id", "hour_start", "rule", "kind", "count"],
            ["camera_id", "hour_start", "rule", "kind"],
        ),
        "mart_camera_daily": (
            daily,
            ["camera_id", "date", "vehicles", "violations", "violation_rate"],
            ["camera_id", "date"],
        ),
        "mart_freshness": (
            freshness,
            ["dataset", "max_event_ts", "updated_at"],
            ["dataset"],
        ),
    }


def main():
    ap = argparse.ArgumentParser(description="Gold -> Postgres mart")
    ap.add_argument("--dry-run", action="store_true", help="count rows without writing")
    args = ap.parse_args()

    password = os.environ.get("POSTGRES_PASSWORD", "")
    if not args.dry_run and not password:
        raise SystemExit("POSTGRES_PASSWORD kosong; set SVC_ETL_PASSWORD di .env")

    spark = spark_session("publish-marts")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Jakarta")
    targets = build_frames(spark)

    if args.dry_run:
        for name, (frame, _, _) in targets.items():
            print(f"{name}: rows={frame.count()} dry-run")
        spark.stop()
        return

    conn = psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "traffic"),
        user=os.environ.get("POSTGRES_USER", "svc_etl"),
        password=password,
        options="-c timezone=Asia/Jakarta",
    )
    try:
        for name, (frame, columns, keys) in targets.items():
            # shortcut: collect to driver; move to COPY/staging before ~100k rows.
            rows = [
                tuple(_as_utc_timestamp(value) for value in row)
                for row in frame.select(*columns).collect()
            ]
            upsert(conn, name, columns, rows, keys)
    finally:
        conn.close()
        spark.stop()


if __name__ == "__main__":
    main()
