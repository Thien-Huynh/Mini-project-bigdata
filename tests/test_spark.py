"""
Test các chỗ dễ lệch của phần Spark và SQL mart. Chạy trong container Spark:  make test

  - lấy mẫu theo băm (sampling.py)
  - phễu: kênh đến của phiên, phiên mua thiếu bước (build_funnel.py)
  - câu upsert fact_user_day và fact_order_item (stream_app.py), chạy trên PostgreSQL
    thật nhưng trong bảng TEMP cùng tên: bảng temp che bảng thật trong phiên kết nối,
    và transaction được rollback, nên không đụng dữ liệu mart.
"""

import sys
import unittest

sys.path.insert(0, "/app")

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import build_funnel
import stream_app
from sampling import bucket_limit, hash_sample, output_name

spark = SparkSession.builder.master("local[2]").appName("tests") \
    .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


class SamplingTest(unittest.TestCase):
    def setUp(self):
        self.df = spark.range(1, 20001).withColumnRenamed("id", "user_id")

    def ids(self, df):
        return {r.user_id for r in df.select("user_id").collect()}

    def test_fraction_applied_twice_is_same_sample(self):
        once = hash_sample(self.df, "user_id", 0.5)
        twice = hash_sample(once, "user_id", 0.5)
        self.assertEqual(self.ids(once), self.ids(twice))
        self.assertAlmostEqual(once.count() / 20000, 0.5, delta=0.03)

    def test_smaller_sample_inside_larger(self):
        self.assertLessEqual(self.ids(hash_sample(self.df, "user_id", 0.25)),
                             self.ids(hash_sample(self.df, "user_id", 0.5)))

    def test_int_and_bigint_keys_pick_same_rows(self):
        as_int = self.df.withColumn("user_id", F.col("user_id").cast("int"))
        self.assertEqual(self.ids(hash_sample(as_int, "user_id", 0.25)),
                         self.ids(hash_sample(self.df, "user_id", 0.25)))

    def test_bucket_limit_rounds(self):
        self.assertEqual(bucket_limit(0.29), 29)
        self.assertEqual(bucket_limit(0.2), 20)      # bằng ngưỡng cũ của stream
        with self.assertRaises(ValueError):
            bucket_limit(0)

    def test_sample_writes_to_separate_table(self):
        self.assertEqual(output_name("customer_segments", 1.0), "customer_segments")
        self.assertEqual(output_name("customer_segments", 0.5), "customer_segments_sample")


class FunnelTest(unittest.TestCase):
    COLS = ["event_id", "user_id", "session_id", "sequence_number", "created_at",
            "event_type", "traffic_source"]

    def sessions(self, rows):
        return {r.session_id: r for r in
                build_funnel.session_summary(spark.createDataFrame(rows, self.COLS)).collect()}

    def test_channel_is_first_event_not_alphabetical(self):
        s = self.sessions([
            (1, 7, "s1", 1, "2023-01-01 10:00:00", "home",    "Organic"),
            (2, 7, "s1", 2, "2023-01-01 10:05:00", "product", "Email"),
        ])
        self.assertEqual(s["s1"].traffic_source, "Organic")

    def test_same_timestamp_uses_sequence_number(self):
        s = self.sessions([
            (1, 7, "s1", 2, "2023-01-01 10:00:00", "cart", "Email"),
            (2, 7, "s1", 1, "2023-01-01 10:00:00", "home", "Search"),
        ])
        self.assertEqual(s["s1"].traffic_source, "Search")

    def test_purchase_without_cart_counted_in_bought_only(self):
        rows = [(1, 7, "s1", 1, "2023-01-01 10:00:00", "purchase", "Email")]
        funnel = build_funnel.funnel_table(
            build_funnel.session_summary(spark.createDataFrame(rows, self.COLS))).first()
        self.assertEqual((funnel.purchase_sessions, funnel.bought_sessions), (0, 1))


class MartSqlTest(unittest.TestCase):
    """Chạy câu SQL của stream trên bảng TEMP, rollback ở cuối mỗi test."""

    def setUp(self):
        self.conn = psycopg2.connect(host=stream_app.PG_HOST, port=stream_app.PG_PORT,
                                     dbname=stream_app.PG_DB, user=stream_app.PG_USER,
                                     password=stream_app.PG_PASS)
        self.cur = self.conn.cursor()
        for table in ("stg_events", "event_seen", "user_day_session", "fact_user_day",
                      "stg_order_items"):
            self.cur.execute(f"CREATE TEMP TABLE {table} (LIKE public.{table} INCLUDING ALL)")
        # fact_order_item: bỏ khoá ngoại để test không cần dim
        self.cur.execute("CREATE TEMP TABLE fact_order_item "
                         "(LIKE public.fact_order_item INCLUDING DEFAULTS INCLUDING INDEXES)")

    def tearDown(self):
        self.conn.rollback()
        self.conn.close()

    def run_events(self, rows):
        self.cur.execute("TRUNCATE stg_events")
        self.cur.executemany("INSERT INTO stg_events (event_id, user_id, event_date, session_id, "
                             "event_type) VALUES (%s, %s, %s, %s, %s)", rows)
        self.cur.execute(stream_app.UPSERT_USER_DAY)
        return self.cur.fetchone()

    def user_day(self):
        self.cur.execute("SELECT sessions, views, add_to_cart, purchases FROM fact_user_day")
        return self.cur.fetchall()

    def test_replayed_batch_not_counted_twice(self):
        batch = [(1, 7, "2023-01-01", "s1", "product"), (2, 7, "2023-01-01", "s1", "cart")]
        self.run_events(batch)
        self.assertEqual(self.run_events(batch)[0], 0)          # 0 event mới
        self.assertEqual(self.user_day(), [(1, 1, 1, 0)])

    def test_session_across_batches_counted_once(self):
        self.run_events([(1, 7, "2023-01-01", "s1", "product")])
        self.run_events([(2, 7, "2023-01-01", "s1", "purchase")])
        self.assertEqual(self.user_day(), [(1, 1, 0, 1)])

    def run_orders(self, status, returned_at, emitted="2026-01-01 00:00:00"):
        self.cur.execute("TRUNCATE stg_order_items")
        self.cur.execute(
            "INSERT INTO stg_order_items (order_item_id, order_id, user_id, product_id, date_key, "
            "status, sale_price, is_returned, created_at, returned_at, emitted_at) "
            "VALUES (1, 10, 7, 3, 20230101, %s, 50, %s, '2023-01-01', %s, %s)",
            (status, returned_at is not None, returned_at, emitted))
        self.cur.execute(stream_app.UPSERT_ORDER_ITEM)
        return self.cur.fetchone()

    def test_order_item_insert_then_noop_then_update(self):
        self.assertEqual(self.run_orders("Shipped", None), (1, 0))
        self.assertEqual(self.run_orders("Shipped", None), (0, 0))   # phát lại y hệt
        self.assertEqual(self.run_orders("Returned", "2023-02-01"), (0, 1))
        self.cur.execute("SELECT status, is_returned FROM fact_order_item")
        self.assertEqual(self.cur.fetchall(), [("Returned", True)])


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    spark.stop()
    sys.exit(0 if result.wasSuccessful() else 1)
