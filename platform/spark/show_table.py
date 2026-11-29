#!/usr/bin/env python3
"""Cek isi tabel Delta: jumlah baris, grup, atau contoh data."""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql.functions import col

from common import spark_session


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", required=True)
    ap.add_argument("--group", help="kolom dipisah koma, mis. topic atau camera_id,vehicle_class")
    ap.add_argument("--where", help="filter SQL, mis. \"camera_id = 'JGJ-157'\"")
    ap.add_argument("--limit", type=int, default=10)
    args = ap.parse_args()

    spark = spark_session("inspect")
    df = spark.read.format("delta").load(args.path)
    if args.where:
        df = df.filter(args.where)
    print("rows:", df.count())
    if args.group:
        cols = [c.strip() for c in args.group.split(",")]
        df.groupBy(*cols).count().orderBy(col("count").desc()).show(50, False)
    else:
        df.printSchema()
        df.drop("value").show(args.limit, False)


if __name__ == "__main__":
    main()
