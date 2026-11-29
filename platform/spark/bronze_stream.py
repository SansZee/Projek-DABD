#!/usr/bin/env python3
"""Kafka -> Bronze Delta. Menyimpan payload Avro mentah + metadata Kafka."""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql.functions import col, current_timestamp

from common import kafka_bootstrap, spark_session


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="proses backlog lalu berhenti")
    ap.add_argument(
        "--topics",
        default="traffic.violation.v1,traffic.vehicle_seen.v1",
    )
    ap.add_argument("--starting-offsets", default="earliest")
    ap.add_argument("--output", default="s3a://traffic/bronze")
    ap.add_argument("--checkpoint", default="s3a://traffic/checkpoints/bronze")
    args = ap.parse_args()

    spark = spark_session("bronze-stream")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap())
        .option("subscribe", args.topics)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", 5000)
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze = raw.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").alias("value"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_ts"),
        current_timestamp().alias("ingest_ts"),
    )

    writer = (
        bronze.writeStream.format("delta")
        .option("checkpointLocation", args.checkpoint)
        .partitionBy("topic")
        .outputMode("append")
    )
    writer = (
        writer.trigger(availableNow=True)
        if args.once
        else writer.trigger(processingTime="15 seconds")
    )
    query = writer.start(args.output)
    query.awaitTermination()


if __name__ == "__main__":
    main()
