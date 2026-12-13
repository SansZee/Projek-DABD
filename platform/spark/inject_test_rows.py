#!/usr/bin/env python3
"""Test helper: append one duplicate and one malformed row to Bronze."""

import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import spark_session
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

PATH = "s3a://traffic/bronze"
SCHEMA = StructType(
    [
        StructField("kafka_key", StringType()),
        StructField("value", BinaryType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("kafka_ts", TimestampType()),
        StructField("ingest_ts", TimestampType()),
    ]
)


def main():
    spark = spark_session("inject-test-rows")
    before = spark.read.format("delta").load(PATH).count()

    duplicate = (
        spark.read.format("delta")
        .load(PATH)
        .filter("topic = 'traffic.vehicle_seen.v1'")
        .orderBy("ingest_ts", ascending=False)
        .limit(1)
    )
    duplicate.write.format("delta").mode("append").save(PATH)

    now = datetime.now(timezone.utc)
    bad = spark.createDataFrame(
        [("bad", b"\x00\x01", "traffic.vehicle_seen.v1", 2, 999999, now, now)],
        SCHEMA,
    )
    bad.write.format("delta").mode("append").save(PATH)

    after = spark.read.format("delta").load(PATH).count()
    print(f"bronze rows: {before} -> {after} (+duplicate +malformed)")
    spark.stop()


if __name__ == "__main__":
    main()
