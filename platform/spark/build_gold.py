#!/usr/bin/env python3
"""Silver + dimensions -> Gold Delta facts, aggregates, and hourly features."""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import spark_session

ROOT = "s3a://traffic"


def read_delta(spark, path):
    return spark.read.format("delta").load(f"{ROOT}/{path}")


def date_filter(df, start, end):
    if start:
        df = df.filter(F.to_date("event_time") >= F.lit(start).cast("date"))
    if end:
        df = df.filter(F.to_date("event_time") <= F.lit(end).cast("date"))
    return df


def upsert(spark, df, name, keys, dry_run=False):
    path = f"{ROOT}/gold/{name}"
    rows = df.count()
    if dry_run or rows == 0:
        print(f"{name}: rows={rows} mode={'dry-run' if dry_run else 'empty-skip'}")
        return rows

    if not DeltaTable.isDeltaTable(spark, path):
        # shortcut: tables stay unpartitioned for this small demo volume; add date partitioning before multi-month scale.
        df.write.format("delta").mode("overwrite").save(path)
        print(f"{name}: rows={rows} mode=create")
        return rows

    target = DeltaTable.forPath(spark, path)
    condition = " AND ".join(f"t.`{key}` <=> s.`{key}`" for key in keys)
    (
        target.alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"{name}: rows={rows} mode=merge keys={','.join(keys)}")
    return rows


def assert_unique(df, keys, name):
    duplicate = df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count()
    if duplicate:
        raise ValueError(f"{name}: source has duplicate business key {keys}")


def build(spark, start=None, end=None, dry_run=False):
    if bool(start) != bool(end):
        raise ValueError("--start dan --end harus dipakai bersamaan")
    if start and start > end:
        raise ValueError("--start tidak boleh setelah --end")
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    camera = read_delta(spark, "silver/dim_camera").select(
        "camera_id", "cctv_title", F.col("adm4").alias("camera_adm4"),
        "latitude", "longitude", "kecamatan_nama"
    )
    weather = read_delta(spark, "silver/dim_weather").select(
        F.col("adm4").alias("weather_adm4"),
        F.col("local_datetime").cast("timestamp_ntz").alias("weather_time"),
        F.col("t").alias("temperature_c"),
        F.col("tp").alias("precipitation_mm"),
        F.col("hu").alias("humidity_pct"),
        F.col("ws").alias("wind_speed"),
        F.col("weather_desc"),
    )
    calendar = read_delta(spark, "silver/dim_calendar").select(
        F.to_date("date").alias("calendar_date"),
        "is_holiday",
        "holiday_type",
        "summary",
    )

    vehicles = date_filter(read_delta(spark, "silver/traffic.vehicle_seen.v1"), start, end)
    violations = date_filter(read_delta(spark, "silver/traffic.violation.v1"), start, end)
    vehicles = vehicles.dropDuplicates(["event_id"])
    violations = violations.dropDuplicates(["event_id"])

    vehicle_facts = (
        vehicles.filter(F.col("vehicle_class") != "person")
        .join(F.broadcast(camera), "camera_id", "left")
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("hour_start", F.date_trunc("hour", "event_time"))
    )
    violation_facts = (
        violations.join(F.broadcast(camera), "camera_id", "left")
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("hour_start", F.date_trunc("hour", "event_time"))
    )

    vehicle_counts = vehicle_facts.groupBy(
        "camera_id", F.window("event_time", "15 minutes").alias("w")
    ).agg(
        F.countDistinct("event_id").alias("vehicle_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "car", F.col("event_id"))).alias("car_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "motorcycle", F.col("event_id"))).alias("motorcycle_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "bicycle", F.col("event_id"))).alias("bicycle_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "bus", F.col("event_id"))).alias("bus_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "truck", F.col("event_id"))).alias("truck_count"),
    ).select(
        "camera_id",
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "vehicle_count", "car_count", "motorcycle_count", "bicycle_count", "bus_count", "truck_count",
    ).join(F.broadcast(camera), "camera_id", "left")

    violation_counts = violation_facts.groupBy(
        "camera_id",
        F.date_trunc("hour", "event_time").alias("hour_start"),
        "rule",
        "kind",
    ).agg(F.countDistinct("event_id").alias("violation_count"))

    traffic_hourly = vehicle_facts.groupBy(
        "camera_id", F.date_trunc("hour", "event_time").alias("hour_start")
    ).agg(
        F.countDistinct("event_id").alias("vehicle_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "car", F.col("event_id"))).alias("car_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "motorcycle", F.col("event_id"))).alias("motorcycle_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "bicycle", F.col("event_id"))).alias("bicycle_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "bus", F.col("event_id"))).alias("bus_count"),
        F.countDistinct(F.when(F.col("vehicle_class") == "truck", F.col("event_id"))).alias("truck_count"),
    )
    violations_hourly = violations.groupBy(
        "camera_id", F.date_trunc("hour", "event_time").alias("hour_start")
    ).agg(F.countDistinct("event_id").alias("violation_count"))
    hourly = (
        traffic_hourly.join(violations_hourly, ["camera_id", "hour_start"], "full_outer")
        .fillna({"vehicle_count": 0, "car_count": 0, "motorcycle_count": 0,
                 "bicycle_count": 0, "bus_count": 0, "truck_count": 0,
                 "violation_count": 0})
        .join(F.broadcast(camera), "camera_id", "left")
        .withColumn("hour_start_ntz", F.col("hour_start").cast("timestamp_ntz"))
        .withColumn("local_date", F.to_date("hour_start_ntz"))
    )

    candidates = hourly.alias("h").join(
        F.broadcast(weather).alias("w"),
        (F.col("h.camera_adm4") == F.col("w.weather_adm4"))
        & (F.col("w.weather_time") <= F.col("h.hour_start_ntz"))
        & (F.col("w.weather_time") > F.col("h.hour_start_ntz") - F.expr("INTERVAL 3 HOURS")),
        "left",
    )
    latest_weather = Window.partitionBy("h.camera_id", "h.hour_start").orderBy(
        F.col("w.weather_time").desc_nulls_last()
    )
    features = (
        candidates.withColumn("weather_rank", F.row_number().over(latest_weather))
        .filter(F.col("weather_rank") == 1)
        .drop("weather_rank")
        .join(F.broadcast(calendar), F.col("local_date") == F.col("calendar_date"), "left")
        .drop("calendar_date", "hour_start_ntz")
        .fillna({"is_holiday": False, "holiday_type": "non_holiday"})
        .withColumn("weather_missing", F.col("weather_time").isNull())
        .withColumn(
            "violation_rate",
            F.when(F.col("vehicle_count") > 0,
                   F.col("violation_count") / F.col("vehicle_count")).otherwise(F.lit(0.0)),
        )
        .withColumn("computed_at", F.current_timestamp())
    )

    outputs = {
        "fact_vehicle_pass": vehicle_facts,
        "fact_violation": violation_facts,
        "agg_traffic_15m": vehicle_counts,
        "agg_violation_hourly": violation_counts,
        "features_camera_hourly": features,
    }
    keys = {
        "fact_vehicle_pass": ["event_id"],
        "fact_violation": ["event_id"],
        "agg_traffic_15m": ["camera_id", "window_start"],
        "agg_violation_hourly": ["camera_id", "hour_start", "rule", "kind"],
        "features_camera_hourly": ["camera_id", "hour_start"],
    }
    for name, frame in outputs.items():
        assert_unique(frame, keys[name], name)

    vehicle_aggregate_total = vehicle_counts.agg(F.sum("vehicle_count")).first()[0] or 0
    violation_aggregate_total = violation_counts.agg(F.sum("violation_count")).first()[0] or 0
    if vehicle_facts.count() != vehicle_aggregate_total:
        raise ValueError("Gold invariant failed: 15-minute vehicle counts do not reconcile to facts")
    if violations.count() != violation_aggregate_total:
        raise ValueError("Gold invariant failed: hourly violation counts do not reconcile to facts")

    return {
        name: upsert(spark, frame, name, keys[name], dry_run)
        for name, frame in outputs.items()
    }


def main():
    ap = argparse.ArgumentParser(description="Build Gold facts, aggregates, and hourly features")
    ap.add_argument("--start", help="inclusive date YYYY-MM-DD")
    ap.add_argument("--end", help="inclusive date YYYY-MM-DD")
    ap.add_argument("--dry-run", action="store_true", help="count outputs without writing Delta")
    args = ap.parse_args()
    spark = spark_session("build-gold").newSession()
    spark.conf.set("spark.sql.session.timeZone", "Asia/Jakarta")
    try:
        result = build(spark, args.start, args.end, args.dry_run)
        print("gold result:", result)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
