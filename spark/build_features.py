"""
build_features.py — Xây dựng bảng customer_features từ fact PostgreSQL.

Feature mỗi khách hàng:
  recency      số ngày từ đơn cuối đến ngày max dataset
  frequency    số đơn Complete + Shipped
  monetary     tổng sale_price (không tính Cancelled)
  return_rate  tỷ lệ bản ghi Returned / tổng bản ghi
  sessions     tổng sessions từ fact_user_day
  views        tổng views
  add_to_cart  tổng add_to_cart
  purchases    tổng purchases

Khách không có đơn: recency = recency lớn nhất + 1 (xa nhất, không phải 0 = vừa mua),
                    F/M/return_rate = 0, hành vi lấy từ fact_user_day.
Khách không có event: hành vi = 0, RFM từ đơn hàng.

Chạy:
  docker compose run --rm --name spark-job spark-stream \
    spark-submit --master spark://spark-master:7077 \
      --conf spark.driver.host=spark-job \
      --conf spark.driver.bindAddress=0.0.0.0 \
      --conf spark.executor.memory=512m \
      --conf spark.executor.memoryOverhead=128m \
      --conf spark.sql.shuffle.partitions=8 \
      /app/build_features.py [--fraction 1.0]
"""

import argparse
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sampling import hash_sample, output_name

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB   = os.getenv("POSTGRES_DB",   "thelook_mart")
PG_USER = os.getenv("POSTGRES_USER", "thelook")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "thelook")

PG_URL   = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}


def read_pg(spark, table: str):
    return spark.read.jdbc(PG_URL, table, properties=PG_PROPS)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fraction", type=float, default=1.0,
                        help="Tỷ lệ khách hàng dùng khi benchmark (0.25 / 0.5 / 1.0)")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("TheLook-BuildFeatures") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    print(f"\n{'='*60}")
    print(f"Build Features  |  fraction={args.fraction}")
    print(f"{'='*60}\n")

    # ── Đọc fact ──────────────────────────────────────────────────────────
    foi = read_pg(spark, "fact_order_item")   # fact_order_item
    fud = read_pg(spark, "fact_user_day")     # fact_user_day
    dim_user = read_pg(spark, "dim_user")

    # Lấy mẫu theo băm user_id: chạy lại vẫn ra cùng tập khách
    dim_user = hash_sample(dim_user, "user_id", args.fraction)
    out_table = output_name("customer_features", args.fraction)

    # Tập user_id dùng (tất cả hoặc một phần)
    user_ids = dim_user.select("user_id")

    # ── RFM từ đơn hàng ────────────────────────────────────────────────────
    max_date = foi.agg(F.max(F.to_date(F.to_timestamp("created_at")))).first()[0]
    print(f"[features] ngày max dataset: {max_date}")

    # Cùng định nghĩa với dashboard (sales_daily, order_items của to_es.py):
    #   món đã bán   = món không Cancelled
    #   frequency    = số đơn có món đã bán            (= "số đơn" trên dashboard)
    #   monetary     = doanh thu thuần: món đã bán, trừ món đã trả
    #                                                  (= "doanh thu thuần")
    #   return_rate  = món đã trả / món đã bán
    # Nhờ vậy tổng monetary của một nhóm khách cộng lại đúng bằng doanh thu thuần
    # của nhóm đó trên biểu đồ doanh thu.
    returned = F.coalesce(F.col("is_returned"), F.lit(False))
    rfm = foi.filter(F.col("status") != "Cancelled") \
             .join(user_ids, on="user_id", how="inner") \
             .groupBy("user_id") \
             .agg(
                 F.datediff(
                     F.lit(max_date),
                     F.max(F.to_date(F.to_timestamp("created_at")))
                 ).alias("recency"),
                 F.countDistinct("order_id").alias("frequency"),
                 F.sum(F.when(~returned, F.col("sale_price")).otherwise(0)).alias("monetary"),
                 (F.sum(returned.cast("int")) / F.count("order_item_id")).alias("return_rate"),
             )

    # ── Hành vi từ events ──────────────────────────────────────────────────
    behavior = fud.join(user_ids, on="user_id", how="inner") \
                  .groupBy("user_id") \
                  .agg(
                      F.sum("sessions").alias("sessions"),
                      F.sum("views").alias("views"),
                      F.sum("add_to_cart").alias("add_to_cart"),
                      F.sum("purchases").alias("purchases"),
                  )

    # ── Gộp hai nguồn ─────────────────────────────────────────────────────
    # Khách chưa có đơn: recency = max + 1 (xa nhất) — nếu để 0 K-means sẽ coi
    # họ như khách vừa mua hôm cuối dataset. Các feature còn lại đặt về 0.
    rfm = rfm.cache()
    max_recency = rfm.agg(F.max("recency")).first()[0] or 0
    features = user_ids \
        .join(rfm,      on="user_id", how="left") \
        .join(behavior, on="user_id", how="left") \
        .na.fill(max_recency + 1, ["recency"]) \
        .na.fill(0, ["frequency", "return_rate", "sessions",
                     "views", "add_to_cart", "purchases"]) \
        .na.fill(0.0, ["monetary"])

    n = features.count()
    print(f"[features] {n:,} khách hàng")
    features.describe().show()

    # ── Ghi vào PostgreSQL ────────────────────────────────────────────────
    # truncate=true: TRUNCATE rồi ghi lại thay vì DROP + CREATE, nên giữ nguyên
    # PK và kiểu cột (NUMERIC, INT) đã khai báo trong mart.sql.
    # fraction < 1 (đo thử) ghi sang customer_features_sample, không đè bảng đầy đủ.
    features.write.option("truncate", "true") \
        .jdbc(PG_URL, out_table, mode="overwrite", properties=PG_PROPS)
    print(f"[features] Đã ghi {out_table}")

    elapsed = time.time() - t0
    print(f"\n[features] Hoàn thành sau {elapsed:.1f}s")

    import json, pathlib
    pathlib.Path("/data/perf").mkdir(parents=True, exist_ok=True)
    with open(f"/data/perf/features_{args.fraction}.json", "w") as f:
        json.dump({"job": "build_features", "fraction": args.fraction,
                   "n_customers": n, "duration_sec": round(elapsed, 2)}, f)

    spark.stop()


if __name__ == "__main__":
    main()
