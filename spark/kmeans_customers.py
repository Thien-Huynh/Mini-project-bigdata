"""
kmeans_customers.py — K-means phân nhóm khách hàng bằng Spark MLlib.

Dùng bảng customer_features từ PostgreSQL.
Thử k từ 3 đến 8, chọn k tốt nhất theo silhouette.
Ghi kết quả vào customer_segments.

Chạy:
  docker compose run --rm --name spark-job spark-stream \
    spark-submit --master spark://spark-master:7077 \
      --conf spark.driver.host=spark-job \
      --conf spark.driver.bindAddress=0.0.0.0 \
      --conf spark.executor.memory=512m \
      --conf spark.executor.memoryOverhead=128m \
      --conf spark.sql.shuffle.partitions=8 \
      /app/kmeans_customers.py [--fraction 1.0] [--k auto]
"""

import argparse
import json
import os
import pathlib
import time

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from sampling import hash_sample, output_name

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB   = os.getenv("POSTGRES_DB",   "thelook_mart")
PG_USER = os.getenv("POSTGRES_USER", "thelook")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "thelook")

PG_URL   = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}

FEATURE_COLS = [
    "recency", "frequency", "monetary",
    "return_rate", "sessions", "views", "add_to_cart", "purchases",
]
K_RANGE = range(3, 9)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fraction", type=float, default=1.0,
                        help="Tỷ lệ khách hàng (0.25 / 0.5 / 1.0)")
    parser.add_argument("--k", type=str, default="auto",
                        help="Số cụm cố định hoặc 'auto' (dùng silhouette)")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("TheLook-KMeans") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    print(f"\n{'='*60}")
    print(f"K-means  |  fraction={args.fraction}  k={args.k}")
    print(f"{'='*60}\n")

    # ── Đọc feature ───────────────────────────────────────────────────────
    # Luôn đọc bảng đầy đủ rồi lấy mẫu theo băm user_id (cùng hàm với build_features):
    # lấy mẫu lần nữa trên một bảng đã lấy mẫu cùng tỷ lệ vẫn ra đúng tập đó.
    df = spark.read.jdbc(PG_URL, "customer_features", properties=PG_PROPS)
    df = hash_sample(df, "user_id", args.fraction)
    out_table = output_name("customer_segments", args.fraction)
    df = df.dropna(subset=FEATURE_COLS)
    n_customers = df.count()
    print(f"[kmeans] {n_customers:,} khách hàng")

    # ── Pipeline: assemble → scale ─────────────────────────────────────────
    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="raw_features")
    scaler    = StandardScaler(inputCol="raw_features", outputCol="features",
                               withMean=True, withStd=True)

    assembled = assembler.transform(df)
    scaler_model = scaler.fit(assembled)
    scaled = scaler_model.transform(assembled).cache()

    evaluator = ClusteringEvaluator(
        predictionCol="prediction",
        featuresCol="features",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )

    # ── Tìm k tối ưu ──────────────────────────────────────────────────────
    if args.k == "auto":
        results = []
        for k in K_RANGE:
            km = KMeans(featuresCol="features", predictionCol="prediction",
                        k=k, seed=42, maxIter=20)
            model = km.fit(scaled)
            predictions = model.transform(scaled)
            sil = evaluator.evaluate(predictions)
            print(f"  k={k}  silhouette={sil:.4f}")
            results.append({"k": k, "silhouette": round(sil, 6)})

        best = max(results, key=lambda x: x["silhouette"])
        best_k = best["k"]
        print(f"\n[kmeans] Chọn k={best_k} (silhouette={best['silhouette']})")

        # Lưu bảng silhouette
        pathlib.Path("/data/perf").mkdir(parents=True, exist_ok=True)
        with open(f"/data/perf/kmeans_silhouette_{args.fraction}.json", "w") as f:
            json.dump({"fraction": args.fraction, "results": results, "best_k": best_k}, f, indent=2)
    else:
        best_k = int(args.k)
        print(f"[kmeans] Dùng k={best_k} (cố định)")

    # ── Chạy lần cuối với k tốt nhất ──────────────────────────────────────
    km_final = KMeans(featuresCol="features", predictionCol="cluster_id",
                      k=best_k, seed=42, maxIter=20)
    model_final = km_final.fit(scaled)
    predictions = model_final.transform(scaled)

    # Khoảng cách đến tâm cụm
    centers_broadcast = spark.sparkContext.broadcast(model_final.clusterCenters())

    from pyspark.ml.linalg import Vectors
    import numpy as np

    def dist_to_center(features, cluster_id):
        centers = centers_broadcast.value
        center  = np.array(centers[cluster_id])
        feat    = np.array(features.toArray())
        return float(np.sqrt(np.sum((feat - center) ** 2)))

    dist_udf = F.udf(dist_to_center, returnType=DoubleType())

    segments = predictions.withColumn(
        "distance", dist_udf(F.col("features"), F.col("cluster_id"))
    ).select("user_id", "cluster_id", "distance")

    # ── Ghi kết quả ───────────────────────────────────────────────────────
    # truncate=true: giữ PK và kiểu cột của mart.sql (không DROP bảng).
    # fraction < 1 (đo thử) ghi sang customer_segments_sample, không đè kết quả đầy đủ.
    segments.write.option("truncate", "true") \
        .jdbc(PG_URL, out_table, mode="overwrite", properties=PG_PROPS)
    print(f"[kmeans] Đã ghi {out_table}")

    # Tóm tắt theo cụm
    summary = predictions.groupBy("cluster_id").count().orderBy("cluster_id")
    summary.show()

    elapsed = time.time() - t0
    print(f"\n[kmeans] Hoàn thành sau {elapsed:.1f}s")

    pathlib.Path("/data/perf").mkdir(parents=True, exist_ok=True)
    with open(f"/data/perf/kmeans_{args.fraction}.json", "w") as f:
        json.dump({
            "job": "kmeans",
            "fraction": args.fraction,
            "k": best_k,
            "n_customers": n_customers,
            "duration_sec": round(elapsed, 2),
        }, f)

    spark.stop()


if __name__ == "__main__":
    main()
