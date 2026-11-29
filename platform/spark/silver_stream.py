#!/usr/bin/env python3
"""Bronze -> Silver: decode Avro, watermark, dedup event_id, DLQ untuk data buruk."""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import col, current_timestamp, expr, lit, to_timestamp

from common import schema_text, spark_session

BRONZE = "s3a://traffic/bronze"
SILVER = "s3a://traffic/silver"
DLQ = "s3a://traffic/dlq"
CHECKPOINT = "s3a://traffic/checkpoints/silver"

TOPICS = [
    ("traffic.violation.v1", "violation.avsc", "event_ts"),
    ("traffic.vehicle_seen.v1", "vehicle_seen.avsc", "first_seen_ts"),
]


def build_queries(spark, topic, schema_file, time_field, once):
    schema_str = schema_text(schema_file)
    bronze = (
        spark.readStream.format("delta")
        .load(BRONZE)
        .filter(col("topic") == topic)
    )
    decoded = (
        bronze.withColumn(
            "rec", from_avro(col("value"), schema_str, {"mode": "PERMISSIVE"})
        )
        .select("rec.*", "value", "topic", "partition", "offset", "kafka_ts", "ingest_ts")
        .withColumn("event_time", to_timestamp(col(time_field) / 1000))
    )

    now = current_timestamp()
    valid_cond = (
        col("event_id").isNotNull()
        & (col("schema_version") == 1)
        & (col("event_time") <= now + expr("INTERVAL 5 MINUTES"))
        & (col("event_time") >= now - expr("INTERVAL 7 DAYS"))
    )

    valid = (
        decoded.filter(valid_cond)
        .drop("value")
        .withWatermark("event_time", "5 minutes")
        .dropDuplicates(["event_id"])
    )
    invalid = (
        decoded.filter(~valid_cond)
        .select(
            "topic",
            "partition",
            "offset",
            "kafka_ts",
            "value",
            "event_id",
            "schema_version",
            "event_time",
        )
        .withColumn("error", lit("invalid_schema_or_time"))
    )

    def write(df, path, checkpoint, partition_by=None):
        writer = (
            df.writeStream.format("delta")
            .option("checkpointLocation", checkpoint)
            .outputMode("append")
        )
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer = (
            writer.trigger(availableNow=True)
            if once
            else writer.trigger(processingTime="15 seconds")
        )
        return writer.start(path)

    q_valid = write(
        valid,
        "%s/%s" % (SILVER, topic),
        "%s/%s/valid" % (CHECKPOINT, topic),
    )
    q_dlq = write(
        invalid,
        "%s/%s" % (DLQ, topic),
        "%s/%s/dlq" % (CHECKPOINT, topic),
        partition_by="topic",
    )
    return [q_valid, q_dlq]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()

    spark = spark_session("silver-stream")
    queries = []
    for topic, schema_file, time_field in TOPICS:
        queries.extend(build_queries(spark, topic, schema_file, time_field, args.once))

    if args.once:
        for query in queries:
            query.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
