"""
raw_count.py — Đếm dữ liệu trong tầng raw (Parquet nguyên bản tin Kafka).

Đọc thư mục do nhánh raw của stream_app.py ghi. Spark dùng _spark_metadata của
file sink nên chỉ đọc file của các batch đã hoàn tất, không đọc file dở dang.

Chạy:  make raw-count
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_DIR = "/data/lake/raw"
TOPICS  = ["events", "orders"]


def main():
    spark = SparkSession.builder.appName("TheLook-RawCount").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for name in TOPICS:
        path = f"{RAW_DIR}/kafka_{name}"
        if not Path(path, "_spark_metadata").exists():
            print(f"\n[raw] {path}: chưa có dữ liệu (stream chưa chạy nhánh raw)")
            continue
        df = spark.read.parquet(path)
        total = df.count()
        unique = df.select("topic", "partition", "offset").distinct().count()
        print(f"\n[raw] kafka_{name}: {total:,} bản tin, "
              f"{unique:,} vị trí (partition, offset) khác nhau")
        df.groupBy("ingest_date").count().orderBy("ingest_date").show(50, truncate=False)

        # Một bản tin mẫu: value vẫn là chuỗi JSON gốc, chưa parse (schema-on-read)
        sample = df.select("partition", "offset", "value").first()
        if sample:
            print(f"  Mẫu: partition={sample['partition']} offset={sample['offset']}")
            print(f"       value={sample['value'][:160]}")

    spark.stop()


if __name__ == "__main__":
    main()
