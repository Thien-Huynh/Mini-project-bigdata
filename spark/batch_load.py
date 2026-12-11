"""
batch_load.py — Nạp bảng dimension và kho hàng từ CSV vào Parquet và PostgreSQL.

Chạy:
  docker compose run --rm --name spark-job spark-stream \
    spark-submit --master spark://spark-master:7077 \
      --conf spark.driver.host=spark-job \
      --conf spark.driver.bindAddress=0.0.0.0 \
      --conf spark.executor.memory=512m \
      --conf spark.executor.memoryOverhead=128m \
      --conf spark.sql.shuffle.partitions=8 \
      /app/batch_load.py [--fraction 1.0]

Tham số:
  --fraction  0.25 | 0.5 | 1.0   Tỷ lệ dữ liệu dùng (mặc định 1.0)
"""

import argparse
import os
import time

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DateType

from sampling import hash_sample, output_name

# ── Cấu hình ────────────────────────────────────────────────────────────────
RAW_DIR   = "/data/raw"
LAKE_DIR  = "/data/lake"

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB   = os.getenv("POSTGRES_DB",   "thelook_mart")
PG_USER = os.getenv("POSTGRES_USER", "thelook")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "thelook")

PG_URL   = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}

# ── Helper ───────────────────────────────────────────────────────────────────
def read_csv(spark, name: str, fraction: float):
    path = f"{RAW_DIR}/{name}.csv"
    df = spark.read.option("header", True).option("inferSchema", True).csv(path)
    df = hash_sample(df, "id", fraction)
    print(f"[{name}] rows={df.count():,}  columns={len(df.columns)}")
    return df


def write_raw_parquet(df, name: str, fraction: float):
    """fraction < 1 (đo thử) ghi sang lake/raw_sample, không đè bản đầy đủ ở lake/raw."""
    out = f"{LAKE_DIR}/{output_name('raw', fraction)}/{name}"
    df.write.mode("overwrite").parquet(out)
    print(f"  -> Parquet: {out}")


def write_pg(df, table: str, key: str):
    """
    Upsert vào bảng dim đã tạo bởi mart.sql.

    Không dùng mode="overwrite" trực tiếp vì Spark sẽ DROP bảng — bị FK của
    fact_order_item chặn, và nếu được thì mất luôn PK/kiểu cột của mart.sql.
    Thay vào đó: ghi bảng tạm <table>_stg rồi INSERT ... ON CONFLICT.
    """
    stg = f"{table}_stg"
    df.write.jdbc(url=PG_URL, table=stg, mode="overwrite", properties=PG_PROPS)

    cols     = ", ".join(df.columns)
    updates  = ", ".join(f"{c} = EXCLUDED.{c}" for c in df.columns if c != key)
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    cur = conn.cursor()
    cur.execute(
        f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {stg} "
        f"ON CONFLICT ({key}) DO UPDATE SET {updates};"
    )
    cur.execute(f"DROP TABLE {stg};")
    conn.commit()
    cur.close()
    conn.close()
    print(f"  -> PostgreSQL: {table} (upsert)")


# ── Dimension: dim_user ──────────────────────────────────────────────────────
def build_dim_user(spark, fraction):
    df = read_csv(spark, "users", fraction)
    df = df.dropna(subset=["id"]) \
           .select(
               F.col("id").cast("long").alias("user_id"),
               F.col("age").cast("int"),
               F.col("gender"),
               F.col("country"),
               F.col("state"),
               F.col("city"),
               F.col("traffic_source"),
               F.col("created_at").cast("timestamp"),
           )
    write_raw_parquet(df, "users", fraction)
    write_pg(df, "dim_user", "user_id")
    return df


# ── Dimension: dim_product ───────────────────────────────────────────────────
def build_dim_product(spark, fraction):
    df = read_csv(spark, "products", fraction)
    df = df.dropna(subset=["id"]) \
           .select(
               F.col("id").cast("long").alias("product_id"),
               F.col("category"),
               F.col("brand"),
               F.col("department"),
               F.col("name"),
               F.col("cost").cast("double"),
               F.col("retail_price").cast("double"),
               F.col("distribution_center_id").cast("long"),
           )
    write_raw_parquet(df, "products", fraction)
    write_pg(df, "dim_product", "product_id")
    return df


# ── Dimension: dim_date (sinh từ khoảng ngày của dữ liệu) ───────────────────
def build_dim_date(spark, min_date: str, max_date: str):
    """Sinh bảng dim_date từ min_date đến max_date."""
    df = spark.sql(
        f"SELECT sequence(to_date('{min_date}'), to_date('{max_date}'), interval 1 day) AS dates"
    ).select(F.explode("dates").alias("full_date"))

    df = df.select(
        F.date_format("full_date", "yyyyMMdd").cast(IntegerType()).alias("date_key"),
        F.col("full_date").cast(DateType()),
        F.year("full_date").alias("year"),
        F.month("full_date").alias("month"),
        F.dayofmonth("full_date").alias("day"),
        F.quarter("full_date").alias("quarter"),
        F.dayofweek("full_date").alias("weekday"),
    )
    print(f"[dim_date] rows={df.count():,}  {min_date} → {max_date}")
    write_pg(df, "dim_date", "date_key")
    return df


# ── Profile ──────────────────────────────────────────────────────────────────
def profile_csv(spark, name: str, key: str, fraction: float, id_col: str = "id"):
    """
    Quét file đúng một lần: một phép groupBy trả về số dòng, thời điểm đầu và cuối
    của từng nhóm; số tổng được cộng ở driver (chỉ vài dòng).

    Không dùng inferSchema vì nó đọc thêm cả file một lượt. created_at để dạng
    chuỗi ISO nên so sánh chuỗi vẫn đúng thứ tự thời gian.
    """
    df = spark.read.option("header", True).csv(f"{RAW_DIR}/{name}.csv")
    n_columns = len(df.columns)
    df = hash_sample(df, id_col, fraction)
    groups = df.groupBy(key).agg(
        F.count(F.lit(1)).alias("n"),
        F.min("created_at").alias("first"),
        F.max("created_at").alias("last"),
    ).collect()
    counts = {r[key]: r["n"] for r in groups}
    first = min(r["first"] for r in groups if r["first"])
    last  = max(r["last"] for r in groups if r["last"])

    print(f"[{name}] rows={sum(counts.values()):,}  columns={n_columns}")
    print(f"\n[{name}] {key} counts:")
    for value, n in sorted(counts.items(), key=lambda item: -item[1]):
        print(f"  {str(value):<12} {n:>10,}")
    print(f"[{name}] created_at: {first}  →  {last}")
    return counts, first, last


def profile_events(spark, fraction):
    """In whitelist event_type và khoảng ngày để chốt whitelist trong stream."""
    events, min_e, max_e = profile_csv(spark, "events", "event_type", fraction)
    _, min_o, max_o = profile_csv(spark, "orders", "status", fraction, id_col="order_id")

    # Cảnh báo dữ liệu giả lập
    n_purchase = events.get("purchase", 0)
    n_home     = events.get("home", 0)
    if n_purchase > n_home:
        print(f"\n[WARN] Dữ liệu giả lập: purchase ({n_purchase:,}) > home ({n_home:,}). "
              "Ghi nhận trong báo cáo.")

    return min(min_e, min_o)[:10], max(max_e, max_o)[:10]


# ── Batch các bảng dimension còn lại ────────────────────────────────────────
def build_inventory(spark, fraction):
    df = read_csv(spark, "inventory_items", fraction)
    df = df.dropna(subset=["id"]) \
           .select(
               F.col("id").cast("long").alias("inventory_item_id"),
               F.col("product_id").cast("long"),
               F.col("created_at").cast("timestamp"),
               F.col("sold_at").cast("timestamp"),
               F.col("cost").cast("double"),
               F.col("product_category"),
               F.col("product_name"),
               F.col("product_brand"),
               F.col("product_retail_price").cast("double"),
               F.col("product_department"),
               F.col("product_sku"),
               F.col("product_distribution_center_id").cast("long"),
           )
    write_raw_parquet(df, "inventory_items", fraction)
    # Lần đo thử (fraction < 1) chỉ ghi Parquet: mẫu theo id kho hàng không khớp mẫu
    # theo id sản phẩm, upsert vào mart sẽ vướng khoá ngoại và trộn mẫu với bản đủ.
    if fraction >= 1.0:
        write_pg(df.select("inventory_item_id", "product_id",
                           F.col("product_distribution_center_id").alias("distribution_center_id"),
                           "created_at", "sold_at", "cost"),
                 "fact_inventory_item", "inventory_item_id")
    return df


def build_distribution_centers(spark, fraction):
    df = read_csv(spark, "distribution_centers", fraction)
    write_raw_parquet(df, "distribution_centers", fraction)
    if fraction >= 1.0:
        write_pg(df.select(F.col("id").cast("long").alias("distribution_center_id"),
                           F.col("name"),
                           F.col("latitude").cast("double"),
                           F.col("longitude").cast("double")),
                 "dim_distribution_center", "distribution_center_id")
    return df


# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fraction", type=float, default=1.0,
                        help="Tỷ lệ dữ liệu (0.25 / 0.5 / 1.0)")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("TheLook-BatchLoad") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.sql.files.maxPartitionBytes", "48m") \
        .getOrCreate()
    # 48 MB: events.csv (394 MB) chia thành 8 phần. Mặc định 128 MB chỉ ra 3 phần,
    # 2 core chia không đều (2 + 1) nên không thể nhanh quá 1,5 lần.

    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    print(f"\n{'='*60}")
    print(f"TheLook Batch Load  |  fraction={args.fraction}")
    print(f"{'='*60}\n")

    # 1. Profile trước để chốt whitelist và lấy khoảng ngày
    min_date, max_date = profile_events(spark, args.fraction)
    profile_sec = time.time() - t0
    print(f"[profile] xong sau {profile_sec:.1f}s")

    # 2. Dimension
    print("\n── dim_user ─────────────────────────────────────────────")
    build_dim_user(spark, args.fraction)

    print("\n── dim_product ──────────────────────────────────────────")
    build_dim_product(spark, args.fraction)

    print("\n── dim_date ─────────────────────────────────────────────")
    build_dim_date(spark, min_date, max_date)

    # Kho trước kho hàng: fact_inventory_item có khoá ngoại tới dim_distribution_center
    print("\n── dim_distribution_center ──────────────────────────────")
    build_distribution_centers(spark, args.fraction)

    print("\n── fact_inventory_item ──────────────────────────────────")
    build_inventory(spark, args.fraction)

    elapsed = time.time() - t0
    print(f"\n{'='*60}")
    print(f"Batch hoàn thành sau {elapsed:.1f}s  |  fraction={args.fraction}")
    print(f"{'='*60}\n")

    # Ghi kết quả đo vào file để bench.py đọc
    import json, pathlib
    pathlib.Path("/data/perf").mkdir(parents=True, exist_ok=True)
    record = {
        "job": "batch_load",
        "fraction": args.fraction,
        "duration_sec": round(elapsed, 2),
        "profile_sec": round(profile_sec, 2),
    }
    with open(f"/data/perf/batch_{args.fraction}.json", "w") as f:
        json.dump(record, f)

    spark.stop()


if __name__ == "__main__":
    main()
