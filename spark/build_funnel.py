"""
build_funnel.py — Phễu chuyển đổi theo phiên, tính từ tầng raw (Parquet nguyên bản).

Vì sao đọc từ raw mà không từ mart: nhánh mart chỉ giữ event có user_id (khách đã
đăng nhập). Phần lớn phiên bỏ dở là phiên ẩn danh, nên tính trên mart thì phễu sẽ
đẹp giả tạo. Tầng raw giữ nguyên mọi bản tin đã nhận.

  lake/raw/kafka_events → parse JSON → bỏ trùng event_id (producer phát lại)
    → gom theo session_id → bước phiên đã đạt: xem → thêm giỏ → mua
    → PostgreSQL funnel_sessions (tháng, kênh đến, loại khách) + funnel_coverage

Chạy (sau khi dừng stream vì stream giữ hết core):  make funnel
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from stream_app import LAKE_DIR, PG_PROPS, PG_URL

SCHEMA = StructType([
    StructField("event_id",       LongType()),
    StructField("user_id",        LongType()),
    StructField("session_id",     StringType()),
    StructField("sequence_number", IntegerType()),
    StructField("created_at",     StringType()),
    StructField("event_type",     StringType()),
    StructField("traffic_source", StringType()),
])


def reached(*types):
    """1 nếu phiên có ít nhất một event thuộc `types`."""
    return F.max(F.col("event_type").isin(*types).cast("int"))


def session_summary(events):
    """
    Một dòng mỗi phiên. Kênh đến là traffic_source của event ĐẦU phiên (theo thời
    gian, rồi sequence_number), không phải chuỗi nhỏ nhất theo bảng chữ cái.
    """
    ts = F.to_timestamp("created_at")
    order = F.struct(ts.alias("t"), F.col("sequence_number").alias("seq"))
    return events.groupBy("session_id").agg(
        F.min(ts).alias("started_at"),
        F.max("user_id").alias("user_id"),
        F.min_by("traffic_source", order).alias("traffic_source"),
        reached("product", "department").alias("viewed"),
        reached("cart").alias("carted"),
        reached("purchase").alias("bought"),
    )


def funnel_table(sessions):
    return sessions.groupBy(
        F.trunc("started_at", "month").alias("month"),
        F.coalesce("traffic_source", F.lit("không rõ")).alias("traffic_source"),
        F.when(F.col("user_id").isNull(), "Ẩn danh").otherwise("Đăng nhập").alias("visitor"),
    ).agg(
        F.count("*").alias("sessions"),
        F.sum("viewed").alias("view_sessions"),
        F.sum(F.col("viewed") * F.col("carted")).alias("cart_sessions"),
        F.sum(F.col("viewed") * F.col("carted") * F.col("bought")).alias("purchase_sessions"),
        F.sum("bought").alias("bought_sessions"),
    )


def write(df, table):
    df.write.option("truncate", "true").jdbc(PG_URL, table, mode="overwrite", properties=PG_PROPS)


def main():
    spark = SparkSession.builder.appName("TheLook-Funnel").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.parquet(f"{LAKE_DIR}/raw/kafka_events")
    n_messages = raw.count()

    events = (raw.select(F.from_json("value", SCHEMA).alias("d")).select("d.*")
              .filter(F.col("event_id").isNotNull() & F.col("session_id").isNotNull())
              .dropDuplicates(["event_id"])
              .persist())
    n_events = events.count()

    sessions = session_summary(events)

    # Phễu cộng dồn: một bước chỉ tính khi phiên đã qua các bước trước.
    # bought_sessions đếm mọi phiên có mua: dataset giả lập có phiên mua mà thiếu
    # bước xem / giỏ, phễu cộng dồn bỏ chúng, cột này cho thấy bỏ bao nhiêu.
    funnel = funnel_table(sessions).persist()

    write(funnel, "funnel_sessions")

    total = funnel.agg(F.sum("sessions")).first()[0]
    coverage = events.agg(
        F.current_timestamp().alias("built_at"),
        F.lit(n_messages).cast("long").alias("raw_messages"),
        F.lit(n_events).cast("long").alias("unique_events"),
        F.lit(total).cast("long").alias("sessions"),
        F.min(F.to_date(F.to_timestamp("created_at"))).alias("first_day"),
        F.max(F.to_date(F.to_timestamp("created_at"))).alias("last_day"),
    )
    write(coverage, "funnel_coverage")

    print(f"[funnel] {n_messages:,} bản tin raw → {n_events:,} event khác nhau → {total:,} phiên")
    funnel.groupBy("visitor").sum("sessions", "view_sessions", "cart_sessions",
                                  "purchase_sessions", "bought_sessions").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
