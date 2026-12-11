"""
data_quality.py — Đối soát tầng raw với tầng mart và đếm bản ghi bị loại theo lý do.

  lake/raw/kafka_<topic> → áp đúng các quy tắc lọc của stream_app.py cho từng bản tin
    → dq_rejections       số bản tin / số bản ghi bị loại theo lý do đầu tiên vi phạm
    → so khoá với mart    thiếu (đáng ra phải có), thừa (mart có mà raw không có),
                          lệch giá trị (chỉ orders)
    → dq_reconciliation   một dòng mỗi topic

Kết quả đúng tại lúc chạy, trên phần dữ liệu tầng raw đang giữ.
Chạy (sau khi dừng stream vì stream giữ hết core):  make quality
"""

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from stream_app import (
    EVENT_SCHEMA, EVENT_WHITELIST, LAKE_DIR, ORDER_SCHEMA, ORDER_WHITELIST,
    PG_PROPS, PG_URL, SAMPLE_FRACTION,
)

OK = "Hợp lệ"


def read_pg(spark, query: str):
    return spark.read.jdbc(PG_URL, f"({query}) AS q", properties=PG_PROPS)


def write(df, table: str):
    df.write.option("truncate", "true").jdbc(PG_URL, table, mode="overwrite", properties=PG_PROPS)


def parse(spark, name: str, schema):
    return spark.read.parquet(f"{LAKE_DIR}/raw/kafka_{name}") \
        .select(F.from_json("value", schema).alias("d"), "kafka_ts") \
        .select("d.*", "kafka_ts")


def known(spark, df, table: str, key: str, flag: str):
    """Thêm cột `flag` = True nếu khoá có trong dimension."""
    keys = read_pg(spark, f"SELECT {key} FROM {table}").withColumn(flag, F.lit(True))
    return df.join(F.broadcast(keys), on=key, how="left")


def first_reason(rules):
    """Lý do đầu tiên vi phạm, theo thứ tự stream lọc."""
    column = None
    for condition, label in rules:
        column = F.when(condition, label) if column is None else column.when(condition, label)
    return column.otherwise(OK)


def rejections(df, topic: str, key: str):
    return df.groupBy("reason").agg(
        F.count("*").alias("messages"),
        F.countDistinct(key).alias("records"),
    ).select(F.lit(topic).alias("topic"), "reason", "messages", "records")


def summary(spark, topic, df, key, mart, expected, mismatched, sample):
    """df: mọi bản tin kèm cột reason; mart: khoá trong PostgreSQL; expected: khoá phải có."""
    totals = df.agg(F.count("*"), F.countDistinct(key), F.max("kafka_ts")).first()
    valid = df.filter(F.col("reason") == OK).select(key).distinct().persist()
    in_mart = mart.count()
    row = (topic, totals[0], totals[1], totals[0] - totals[1], valid.count(),
           expected.count(), in_mart,
           expected.join(mart, key, "left_anti").count(),
           mart.join(valid, key, "left_anti").count(),
           mismatched, float(sample), totals[2])
    valid.unpersist()
    return row


def events(spark):
    df = parse(spark, "events", EVENT_SCHEMA)
    df = known(spark, df, "dim_user", "user_id", "user_ok")
    df = df.withColumn("reason", first_reason([
        (F.col("event_id").isNull(), "JSON hỏng hoặc thiếu event_id"),
        (F.col("user_id").isNull(), "Khách ẩn danh (không có user_id)"),
        (F.col("event_type").isNull() | ~F.col("event_type").isin(*EVENT_WHITELIST),
         "Loại event ngoài danh sách"),
        (F.col("user_ok").isNull(), "user_id không có trong dim_user"),
    ])).select("event_id", "reason", "kafka_ts").persist(StorageLevel.DISK_ONLY)

    # Cùng phép lấy mẫu tất định với stream_app.py
    expected = df.filter(F.col("reason") == OK).filter(
        F.pmod(F.xxhash64("event_id"), F.lit(100)) < int(SAMPLE_FRACTION * 100)
    ).select("event_id").distinct().persist()
    bounds = read_pg(spark, "SELECT MIN(event_id) lo, MAX(event_id) hi FROM event_seen").first()
    mart = spark.read.jdbc(PG_URL, "event_seen", column="event_id", numPartitions=8,
                           lowerBound=bounds["lo"] or 0, upperBound=(bounds["hi"] or 0) + 1,
                           properties=PG_PROPS).persist()
    out = (rejections(df, "events", "event_id").collect(),
           summary(spark, "events", df, "event_id", mart, expected, None, SAMPLE_FRACTION))
    for cached in (df, expected, mart):
        cached.unpersist()
    return out


def orders(spark):
    df = parse(spark, "orders", ORDER_SCHEMA).withColumn(
        "date_key", F.date_format(F.to_timestamp("created_at"), "yyyyMMdd").cast("int"))
    df = known(spark, df, "dim_user", "user_id", "user_ok")
    df = known(spark, df, "dim_product", "product_id", "product_ok")
    df = known(spark, df, "dim_date", "date_key", "date_ok")
    df = df.withColumn("reason", first_reason([
        (F.col("order_item_id").isNull(), "JSON hỏng hoặc thiếu order_item_id"),
        (F.col("user_id").isNull() | F.col("order_id").isNull(), "Thiếu user_id hoặc order_id"),
        (F.col("status").isNull() | ~F.col("status").isin(*ORDER_WHITELIST),
         "Trạng thái ngoài danh sách"),
        (F.col("user_ok").isNull(), "user_id không có trong dim_user"),
        (F.col("product_ok").isNull(), "product_id không có trong dim_product"),
        (F.col("date_ok").isNull(), "Ngày không có trong dim_date"),
    ])).persist(StorageLevel.DISK_ONLY)

    valid = df.filter(F.col("reason") == OK)
    expected = valid.select("order_item_id").distinct().persist()
    facts = read_pg(spark, "SELECT order_item_id, user_id AS m_user, status AS m_status, "
                           "sale_price::float8 AS m_price FROM fact_order_item").persist()
    # Lệch giá trị: không bản tin nào của món hàng khớp với dòng đang nằm trong mart
    same = ((F.col("user_id") == F.col("m_user")) & (F.col("status") == F.col("m_status"))
            & (F.abs(F.col("sale_price") - F.col("m_price")) < 0.005))
    mismatched = valid.join(facts, "order_item_id").groupBy("order_item_id") \
        .agg(F.max(same.cast("int")).alias("ok")).filter("ok = 0").count()
    out = (rejections(df, "orders", "order_item_id").collect(),
           summary(spark, "orders", df, "order_item_id", facts.select("order_item_id"),
                   expected, mismatched, 1.0))
    for cached in (df, expected, facts):
        cached.unpersist()
    return out


def main():
    spark = SparkSession.builder.appName("TheLook-DataQuality").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    reasons, rows = [], []
    for check in (events, orders):
        rejected, row = check(spark)
        reasons += rejected
        rows.append(row)

    write(spark.createDataFrame(
        reasons, "topic string, reason string, messages long, records long"), "dq_rejections")
    result = spark.createDataFrame(
        rows, "topic string, raw_messages long, unique_records long, duplicate_messages long, "
              "valid_records long, expected_in_mart long, in_mart long, missing long, "
              "extra long, mismatched long, sample_fraction double, last_kafka_ts timestamp",
    ).withColumn("built_at", F.current_timestamp())
    write(result, "dq_reconciliation")

    for r in sorted(reasons, key=lambda r: (r["topic"], -r["messages"])):
        print(f"[dq] {r['topic']:<6} {r['reason']:<40} {r['messages']:>12,} bản tin "
              f"{r['records']:>12,} bản ghi")
    for r in result.collect():
        print(f"[dq] {r['topic']}: raw {r['raw_messages']:,} bản tin, {r['duplicate_messages']:,} trùng, "
              f"hợp lệ {r['valid_records']:,}, phải có {r['expected_in_mart']:,}, mart {r['in_mart']:,}, "
              f"thiếu {r['missing']:,}, thừa {r['extra']:,}, lệch {r['mismatched']}")
    spark.stop()


if __name__ == "__main__":
    main()
