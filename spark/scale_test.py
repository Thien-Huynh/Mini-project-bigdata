"""
scale_test.py — Đo 2 worker có lợi hơn 1 worker từ cỡ dữ liệu nào.

Một job duy nhất: quét events.csv rồi đếm theo event_type. Muốn dữ liệu lớn hơn thì
đọc cùng file đó `--copies` lần rồi union (mỗi nhánh quét lại file, không cache).
Mỗi lần đo là một spark-submit mới, nên JVM nguội giống như chạy batch thật.

Chạy qua bench.py:  make bench-scale
"""

import argparse
import json
import os
import pathlib
import time
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CSV = "/data/raw/events.csv"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--copies", type=int, default=1, help="Số lần đọc events.csv")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("TheLook-ScaleTest") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.sql.files.maxPartitionBytes", "48m") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    dfs = [spark.read.option("header", True).csv(CSV) for _ in range(args.copies)]
    groups = reduce(lambda a, b: a.union(b), dfs).groupBy("event_type").agg(
        F.count(F.lit(1)).alias("n"), F.min("created_at"), F.max("created_at")).collect()
    elapsed = time.time() - t0

    rows = sum(r["n"] for r in groups)
    data_mb = round(os.path.getsize(CSV) * args.copies / 1024 / 1024)
    print(f"[scale] {data_mb:,} MB  {rows:,} dòng  {elapsed:.1f}s")

    pathlib.Path("/data/perf").mkdir(parents=True, exist_ok=True)
    with open(f"/data/perf/scale_{args.copies}.json", "w") as f:
        json.dump({"job": "scale_test", "copies": args.copies, "data_mb": data_mb,
                   "rows": rows, "duration_sec": round(elapsed, 2)}, f)
    spark.stop()


if __name__ == "__main__":
    main()
