"""
stream_app.py — Spark Structured Streaming: mỗi topic Kafka có hai nhánh độc lập.

Nhánh RAW (tầng thô, Data Lake) — query raw_events, raw_orders:
  Kafka  →  giữ nguyên bản tin (value JSON chưa parse, key, partition, offset,
  timestamp Kafka)  →  Parquet lake/raw/kafka_<topic>, chia thư mục theo ngày nhận.
  Không lọc, không lấy mẫu, không join. File sink + checkpoint riêng → exactly-once.
  Mục đích: xử lý lại được khi đổi logic, kể cả sau khi Kafka xoá dữ liệu (7 ngày).

Nhánh MART (tầng phân tích, PostgreSQL) — query events, orders:

Query 1 (events):
  Kafka ecommerce.events  →  lọc, lấy mẫu (mặc định đủ 100%)  →  semi-join dim_user
  →  upsert fact_user_day  +  Parquet staging/events

Query 2 (orders):
  Kafka ecommerce.orders  →  lọc  →  semi-join dim_user, dim_product, dim_date
  →  upsert fact_order_item  +  Parquet staging/order_items

Staging Parquet ghi SAU khi PostgreSQL commit, vào thư mục riêng của từng batch
(query_id=<id>/batch_id=<n>, mode overwrite): batch chạy lại sau sự cố ghi đè đúng
thư mục cũ thay vì thêm một bản nữa.

Bốn query chạy chung một ứng dụng. Query nào dừng vì lỗi thì driver ghi lỗi và tự
khởi động lại riêng query đó (chờ tăng dần, tối đa 5 phút); các query khác chạy
tiếp. Nhờ vậy PostgreSQL lỗi hay một bản tin hỏng không làm nhánh raw dừng.

Semi-join chỉ giữ bản ghi có khoá tồn tại trong dimension (thoả FK của mart),
không kéo thêm cột của dim vào nên không bị trùng tên cột (created_at, city, ...).
→ Phải chạy batch_load.py trước, nếu không mọi bản ghi sẽ bị loại.

Tiến độ của cả bốn query (số bản ghi, thời lượng trigger, Kafka tồn đọng) được
driver ghi vào /data/perf/stream_progress.jsonl cho trang dashboard Vận hành.

Chạy:
  docker compose up spark-stream
  hoặc thủ công:
    spark-submit --master spark://spark-master:7077 \
      --conf spark.driver.host=spark-stream \
      --conf spark.driver.bindAddress=0.0.0.0 \
      --conf spark.executor.memory=512m \
      --conf spark.executor.memoryOverhead=128m \
      --conf spark.sql.shuffle.partitions=8 \
      /app/stream_app.py
"""

import json
import math
import os
import time
from datetime import datetime, timezone

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sampling import in_sample
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

# ── Cấu hình ────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
LAKE_DIR          = "/data/lake"
CHECKPOINT_BASE   = "/checkpoints"

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB   = os.getenv("POSTGRES_DB",   "thelook_mart")
PG_USER = os.getenv("POSTGRES_USER", "thelook")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "thelook")

# reWriteBatchedInserts: driver JDBC gộp nhiều INSERT thành một câu → ghi nhanh hơn nhiều
PG_URL   = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}?reWriteBatchedInserts=true"
PG_PROPS = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}

# Whitelist — chốt sau khi chạy batch_load.py
EVENT_WHITELIST  = {"home", "department", "product", "cart", "purchase", "cancel"}
ORDER_WHITELIST  = {"Processing", "Shipped", "Complete", "Returned", "Cancelled"}

SAMPLE_FRACTION  = float(os.getenv("SAMPLE_FRACTION", "1.0"))    # tỷ lệ lấy mẫu nhánh events (1.0 = đủ)
MAX_OFFSETS      = int(os.getenv("MAX_OFFSETS", "5000"))         # bản ghi/trigger mỗi topic
# Chỉ có tác dụng khi nhánh mart chưa có checkpoint: "earliest" đọc lại từ đầu,
# "latest" bỏ qua dữ liệu cũ đang nằm trong Kafka, chỉ xử lý dữ liệu mới.
MART_STARTING    = os.getenv("MART_STARTING_OFFSETS", "earliest")

# Nhánh raw: trigger thưa hơn để bớt file Parquet nhỏ (mỗi lần ghi tạo ~1 file mỗi
# partition Kafka); giới hạn mỗi lần cao hơn vì chỉ chép bytes, không join, không ghi DB.
RAW_ENABLED      = os.getenv("RAW_ENABLED", "1") == "1"          # 0 = tắt nhánh raw (để so sánh hiệu năng)
RAW_TRIGGER      = os.getenv("RAW_TRIGGER", "30 seconds")
RAW_MAX_OFFSETS  = int(os.getenv("RAW_MAX_OFFSETS", "200000"))

# ── Schema Kafka payload ─────────────────────────────────────────────────────
EVENT_SCHEMA = StructType([
    StructField("event_id",        LongType()),
    StructField("user_id",         LongType()),
    StructField("session_id",      StringType()),
    StructField("sequence_number", IntegerType()),
    StructField("created_at",      StringType()),
    StructField("event_type",      StringType()),
    StructField("traffic_source",  StringType()),
    StructField("browser",         StringType()),
    StructField("city",            StringType()),
    StructField("uri",             StringType()),
    StructField("emitted_at",      StringType()),
])

ORDER_SCHEMA = StructType([
    StructField("order_item_id", LongType()),
    StructField("order_id",      LongType()),
    StructField("user_id",       LongType()),
    StructField("product_id",    LongType()),
    StructField("status",        StringType()),       # trạng thái món
    StructField("order_status",  StringType()),       # trạng thái đơn (bản tin cũ không có)
    StructField("created_at",    StringType()),
    StructField("sale_price",    DoubleType()),
    StructField("returned_at",   StringType()),
    StructField("num_of_item",   IntegerType()),
    StructField("emitted_at",    StringType()),
])

# ── Staging Parquet: mỗi batch một thư mục ───────────────────────────────────
_query_ids: dict[str, str] = {}


def staging_dir(query: str, batch_id: int) -> str:
    """
    lake/staging/<query>/query_id=<id>/batch_id=<n>. query_id lấy từ checkpoint (giữ
    nguyên qua các lần khởi động lại, đổi khi make stream-reset xoá checkpoint), nên
    batch_id đếm lại từ 0 sau khi reset cũng không ghi đè dữ liệu của lần chạy trước.
    """
    if query not in _query_ids:
        with open(f"{CHECKPOINT_BASE}/{query}/metadata") as f:
            _query_ids[query] = json.loads(f.readline())["id"]
    name = "order_items" if query == "orders" else query
    return f"{LAKE_DIR}/staging/{name}/query_id={_query_ids[query]}/batch_id={batch_id}"


# ── Đọc khoá dimension từ PostgreSQL (broadcast) ─────────────────────────────
def load_dim_keys(spark, table: str, key: str):
    """Chỉ lấy cột khoá — dùng cho semi-join, đọc lại mỗi micro-batch."""
    df = spark.read.jdbc(PG_URL, table, properties=PG_PROPS).select(key)
    return F.broadcast(df)


# ── Ghi phân tán: executor → bảng staging, driver chỉ chạy một câu SQL ──────
# Trước đây foreachBatch gọi .collect() kéo cả batch về driver rồi insert qua
# một kết nối psycopg2 → mọi worker phải chờ driver, throughput kẹt ~1000 r/s.
# Nay mỗi partition của batch được executor ghi thẳng vào bảng staging (JDBC
# song song), driver chỉ TRUNCATE trước và chạy câu upsert (set-based) sau.
# Mỗi query có bảng staging riêng và foreachBatch chạy tuần tự trong một query,
# nên TRUNCATE không đụng dữ liệu của batch khác.
def pg_exec(sql: str, fetch: bool = False):
    """Chạy một câu SQL trong một transaction, trả về rowcount (fetch=True: dòng đầu)."""
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone() if fetch else cur.rowcount
    finally:
        conn.close()


def jdbc_append(df, table: str):
    """Mỗi partition ghi song song từ executor vào bảng staging."""
    df.write \
      .option("batchsize", 5000) \
      .jdbc(PG_URL, table, mode="append", properties=PG_PROPS)


# Chỉ cộng các event chưa từng thấy (event_seen) và chỉ đếm session mới của
# user-ngày (user_day_session) → replay producer hoặc retry foreachBatch không
# làm phồng số liệu, session trải qua nhiều micro-batch chỉ tính một lần.
UPSERT_USER_DAY = """
WITH new_events AS (
    INSERT INTO event_seen (event_id)
    SELECT DISTINCT event_id FROM stg_events
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
), fresh AS (
    SELECT DISTINCT ON (t.event_id) t.*
    FROM stg_events t JOIN new_events n USING (event_id)
), new_sessions AS (
    INSERT INTO user_day_session (user_id, event_date, session_id)
    SELECT DISTINCT user_id, event_date, session_id FROM fresh
    WHERE session_id IS NOT NULL
    ON CONFLICT DO NOTHING
    RETURNING user_id, event_date
), sess AS (
    SELECT user_id, event_date, COUNT(*) AS sessions
    FROM new_sessions GROUP BY user_id, event_date
), agg AS (
    SELECT user_id, event_date,
           COUNT(*) FILTER (WHERE event_type IN ('product', 'department')) AS views,
           COUNT(*) FILTER (WHERE event_type = 'cart')                     AS add_to_cart,
           COUNT(*) FILTER (WHERE event_type = 'purchase')                 AS purchases
    FROM fresh GROUP BY user_id, event_date
), upserted AS (
    INSERT INTO fact_user_day (user_id, event_date, sessions, views, add_to_cart, purchases)
    SELECT a.user_id, a.event_date, COALESCE(s.sessions, 0), a.views, a.add_to_cart, a.purchases
    FROM agg a LEFT JOIN sess s USING (user_id, event_date)
    ON CONFLICT (user_id, event_date) DO UPDATE SET
        sessions    = fact_user_day.sessions    + EXCLUDED.sessions,
        views       = fact_user_day.views       + EXCLUDED.views,
        add_to_cart = fact_user_day.add_to_cart + EXCLUDED.add_to_cart,
        purchases   = fact_user_day.purchases   + EXCLUDED.purchases
    RETURNING 1
)
SELECT (SELECT COUNT(*) FROM new_events), (SELECT COUNT(*) FROM upserted);
"""

# ── upsert fact_order_item từ staging (idempotent) ──────────────────────────
# Retry hoặc phát lại cùng dữ liệu: không đổi gì. Phát lại sau khi sửa logic
# (trạng thái, ngày trả, giá): dòng cũ được cập nhật theo bản tin mới.
# DISTINCT ON: nếu một batch có hai bản tin cùng món, giữ bản phát sau cùng.
# Trả về (số dòng mới, số dòng được cập nhật); xmax = 0 nghĩa là dòng vừa INSERT.
ORDER_ITEM_COLS = ("order_item_id, order_id, user_id, product_id, date_key, "
                   "status, sale_price, is_returned, created_at, returned_at")
_UPDATABLE = ("status", "sale_price", "is_returned", "returned_at")
UPSERT_ORDER_ITEM = f"""
WITH up AS (
    INSERT INTO fact_order_item ({ORDER_ITEM_COLS})
    SELECT DISTINCT ON (order_item_id) {ORDER_ITEM_COLS}
    FROM stg_order_items ORDER BY order_item_id, emitted_at DESC NULLS LAST
    ON CONFLICT (order_item_id) DO UPDATE SET
        {", ".join(f"{c} = EXCLUDED.{c}" for c in _UPDATABLE)}
    WHERE ({", ".join(f"fact_order_item.{c}" for c in _UPDATABLE)})
          IS DISTINCT FROM ({", ".join(f"EXCLUDED.{c}" for c in _UPDATABLE)})
    RETURNING (xmax = 0) AS inserted
)
SELECT COUNT(*) FILTER (WHERE inserted), COUNT(*) FILTER (WHERE NOT inserted) FROM up;
"""


def avg_emitted_epoch(batch_df):
    """Trung bình emitted_at (giây epoch, có phần thập phân) của batch."""
    return batch_df.agg(
        F.avg(F.to_timestamp("emitted_at").cast("double"))
    ).first()[0]


def latency_ms_since(avg_emitted):
    """Độ trễ trung bình = processed_at (lúc ghi xong) - emitted_at, tính bằng ms."""
    if avg_emitted is None:
        return 0.0
    return (time.time() - avg_emitted) * 1000


def write_user_day(batch_df, batch_id):
    """foreachBatch cho query events."""
    t_start = time.time()
    batch_df.persist()
    n_rows = batch_df.count()
    if n_rows == 0:
        batch_df.unpersist()
        return
    avg_emitted = avg_emitted_epoch(batch_df)

    # Gom theo user_id + ngày trong PostgreSQL để loại event/session đã đếm
    events = batch_df.select(
        "event_id",
        "user_id",
        F.to_date(F.to_timestamp("created_at")).alias("event_date"),
        "session_id",
        "event_type",
    ).filter(F.col("event_date").isNotNull())
    pg_exec("TRUNCATE stg_events;")
    jdbc_append(events, "stg_events")
    n_new, n_user_days = pg_exec(UPSERT_USER_DAY, fetch=True)
    batch_df.write.mode("overwrite").parquet(staging_dir("events", batch_id))
    avg_lat = latency_ms_since(avg_emitted)
    batch_df.unpersist()
    print(f"[events batch {batch_id}] {n_rows:,} rows  {n_new:,} new  {n_user_days:,} user-days  "
          f"avg_latency={avg_lat:.0f}ms")

    # Đẩy metrics sang file để to_es.py đọc
    _append_metric("stream_events", avg_lat, n_rows, t_start, batch_df, n_new)


def write_order_items(batch_df, batch_id):
    """foreachBatch cho query orders."""
    t_start = time.time()
    batch_df.persist()
    n_rows = batch_df.count()
    if n_rows == 0:
        batch_df.unpersist()
        return
    avg_emitted = avg_emitted_epoch(batch_df)

    # Ghi fact_order_item
    fact = batch_df.select(
        F.col("order_item_id"),
        F.col("order_id"),
        F.col("user_id"),
        F.col("product_id"),
        F.col("date_key"),
        F.col("status"),
        F.col("sale_price"),
        (F.col("returned_at").isNotNull()).cast(BooleanType()).alias("is_returned"),
        F.to_timestamp("created_at").alias("created_at"),
        F.to_timestamp("returned_at").alias("returned_at"),
        F.to_timestamp("emitted_at").alias("emitted_at"),
    )
    pg_exec("TRUNCATE stg_order_items;")
    jdbc_append(fact, "stg_order_items")
    n_new, n_updated = pg_exec(UPSERT_ORDER_ITEM, fetch=True)
    batch_df.write.mode("overwrite").parquet(staging_dir("orders", batch_id))
    avg_lat = latency_ms_since(avg_emitted)
    batch_df.unpersist()
    print(f"[orders batch {batch_id}] {n_rows:,} rows  {n_new:,} new  {n_updated:,} updated  "
          f"avg_latency={avg_lat:.0f}ms")
    _append_metric("stream_orders", avg_lat, n_rows, t_start, batch_df, n_new)


# ── Ghi metric ra file ───────────────────────────────────────────────────────
import pathlib

def _num_executors(spark):
    """Số executor đang sống (mỗi worker 1 core → 1 executor). None nếu không đọc được."""
    try:
        sc = spark.sparkContext
        return sc._jsc.sc().getExecutorMemoryStatus().size() - 1   # trừ driver
    except Exception:
        return None


def _append_metric(job: str, avg_latency_ms: float, rows: int, t_start: float, batch_df,
                   new_rows: int):
    """
    Ghi một dòng metric cho micro-batch. Lưu thời điểm bắt đầu và thời lượng xử lý
    thật thay vì giả định mỗi batch kéo đúng 10 giây (trigger): bench.py tính
    throughput = tổng rows / khoảng thời gian thật từ batch đầu đến batch cuối.
    """
    t_end = time.time()
    pathlib.Path("/data/perf").mkdir(parents=True, exist_ok=True)
    record = {
        "job": job,
        "recorded_at": datetime.fromtimestamp(t_end, tz=timezone.utc).isoformat(),
        "started_at_epoch": round(t_start, 3),
        "duration_sec": round(t_end - t_start, 3),
        "avg_latency_ms": round(avg_latency_ms, 2),
        "rows": rows,
        "new_rows": new_rows,       # chưa từng có trong mart; rows - new_rows = bản trùng
        "num_executors": _num_executors(batch_df.sparkSession),
    }
    with open("/data/perf/stream_metrics.jsonl", "a") as f:
        f.write(json.dumps(record) + "\n")


# ── Tiến độ từng query: Kafka còn tồn bao nhiêu ──────────────────────────────
PROGRESS_FILE = "/data/perf/stream_progress.jsonl"


def _offsets(value) -> dict:
    """endOffset / latestOffset của nguồn Kafka: {topic: {partition: offset}}."""
    if isinstance(value, str):
        value = json.loads(value)
    return value or {}


def kafka_backlog(progress: dict):
    """Số bản ghi Kafka đã có nhưng batch gần nhất chưa lấy. None nếu không đọc được."""
    total, found = 0, False
    for source in progress.get("sources", []):
        end = _offsets(source.get("endOffset"))
        for topic, partitions in _offsets(source.get("latestOffset")).items():
            for partition, latest in partitions.items():
                done = end.get(topic, {}).get(partition)
                if done is not None:
                    total, found = total + max(latest - done, 0), True
    return total if found else None


def _finite(value):
    return round(value, 2) if isinstance(value, (int, float)) and math.isfinite(value) else None


def record_progress(spark, seen: dict):
    """Ghi tiến độ mới của mỗi query đang chạy (Spark cập nhật cả khi không có dữ liệu)."""
    executors = _num_executors(spark)
    lines = []
    for q in spark.streams.active:
        p = q.lastProgress
        if not p or seen.get(q.name) == p["timestamp"]:
            continue
        seen[q.name] = p["timestamp"]
        trigger_ms = p.get("durationMs", {}).get("triggerExecution")
        lines.append(json.dumps({
            "job":           q.name,
            "recorded_at":   p["timestamp"],
            "batch_id":      p.get("batchId"),
            "input_rows":    p.get("numInputRows"),
            "input_rps":     _finite(p.get("inputRowsPerSecond")),
            "processed_rps": _finite(p.get("processedRowsPerSecond")),
            "trigger_sec":   trigger_ms / 1000 if trigger_ms is not None else None,
            "backlog":       kafka_backlog(p),
            "num_executors": executors,
        }))
    if lines:
        pathlib.Path(PROGRESS_FILE).parent.mkdir(parents=True, exist_ok=True)
        with open(PROGRESS_FILE, "a") as f:
            f.write("\n".join(lines) + "\n")


# ── Spark Session ────────────────────────────────────────────────────────────
def build_spark():
    return SparkSession.builder \
        .appName("TheLook-Streaming") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .getOrCreate()


# ── Nhánh RAW: Kafka → Parquet nguyên bản ────────────────────────────────────
def start_raw_query(spark, topic: str, name: str):
    """
    Chép nguyên bản tin Kafka sang Data Lake. Đọc topic độc lập với nhánh mart
    (Kafka cho nhiều bên đọc, mỗi bên tự giữ offset trong checkpoint riêng), nên
    PostgreSQL chậm hay lỗi không làm nhánh này dừng.

    value để nguyên chuỗi JSON (schema-on-read): đổi schema hay sửa lỗi parse sau
    này vẫn đọc lại được từ đây. (topic, partition, offset) định danh duy nhất một
    bản tin trong Kafka; nội dung có thể lặp nếu producer phát lại — chống trùng
    thuộc về tầng mart, tầng raw giữ đúng những gì đã nhận.

    failOnDataLoss=false: nếu Kafka đã xoá offset mà checkpoint còn trỏ tới (quá 7
    ngày, hoặc topic bị xoá và tạo lại), nhánh raw ghi cảnh báo rồi đọc tiếp từ
    offset còn lại, thay vì làm dừng cả ứng dụng. Phần đã mất thì không lấy lại được.
    """
    raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", RAW_MAX_OFFSETS) \
        .option("failOnDataLoss", "false") \
        .load()

    out = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.to_date("timestamp").alias("ingest_date"),
    )

    # File sink + checkpoint: Spark ghi danh sách file của mỗi batch vào
    # _spark_metadata, batch chạy lại sau sự cố không tạo file trùng → exactly-once.
    return out.writeStream \
        .format("parquet") \
        .option("path", f"{LAKE_DIR}/raw/kafka_{name}") \
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/raw_{name}") \
        .partitionBy("ingest_date") \
        .trigger(processingTime=RAW_TRIGGER) \
        .queryName(f"raw_{name}") \
        .start()


# ── Query 1: Events ──────────────────────────────────────────────────────────
def start_events_query(spark, dim_user):
    raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", "ecommerce.events") \
        .option("startingOffsets", MART_STARTING) \
        .option("maxOffsetsPerTrigger", MAX_OFFSETS) \
        .option("failOnDataLoss", "false") \
        .load()

    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("d")
    ).select("d.*")

    # Lọc (event_id cần để khử trùng khi cập nhật fact_user_day)
    filtered = parsed \
        .filter(F.col("event_id").isNotNull()) \
        .filter(F.col("user_id").isNotNull()) \
        .filter(F.col("event_type").isin(*EVENT_WHITELIST))

    # Lấy mẫu theo hash event_id (mặc định 1.0 = lấy đủ): tất định, replay luôn chọn đúng các event cũ
    # (sample() ngẫu nhiên theo partition sẽ chọn mẫu khác khi ranh giới batch đổi)
    sampled = filtered.filter(in_sample("event_id", SAMPLE_FRACTION))

    # Chỉ giữ user có trong dim_user
    joined = sampled.join(dim_user, on="user_id", how="left_semi")

    query = joined.writeStream \
        .foreachBatch(write_user_day) \
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/events") \
        .trigger(processingTime="10 seconds") \
        .queryName("events") \
        .start()

    return query


# ── Query 2: Orders ──────────────────────────────────────────────────────────
def start_orders_query(spark, dim_user, dim_product, dim_date):
    raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", "ecommerce.orders") \
        .option("startingOffsets", MART_STARTING) \
        .option("maxOffsetsPerTrigger", MAX_OFFSETS) \
        .option("failOnDataLoss", "false") \
        .load()

    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("d")
    ).select("d.*")

    # Lọc: đủ các cột NOT NULL / khoá của fact_order_item. Thiếu order_item_id mà để
    # lọt vào INSERT thì batch lỗi mãi ở cùng một chỗ (data_quality.py tính dòng này
    # là "bị loại", ở đây cũng loại).
    filtered = parsed \
        .filter(F.col("order_item_id").isNotNull()) \
        .filter(F.col("user_id").isNotNull()) \
        .filter(F.col("order_id").isNotNull()) \
        .filter(F.col("status").isin(*ORDER_WHITELIST))

    # Chỉ giữ bản ghi thoả FK của fact_order_item (user, product, date)
    with_date = filtered.withColumn(
        "date_key",
        F.date_format(F.to_timestamp("created_at"), "yyyyMMdd").cast(IntegerType()),
    )
    joined = with_date \
        .join(dim_user,    on="user_id",    how="left_semi") \
        .join(dim_product, on="product_id", how="left_semi") \
        .join(dim_date,    on="date_key",   how="left_semi")

    query = joined.writeStream \
        .foreachBatch(write_order_items) \
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/orders") \
        .trigger(processingTime="10 seconds") \
        .queryName("orders") \
        .start()

    return query


# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print("[stream] Đang tải dimension từ PostgreSQL...")
    dim_user    = load_dim_keys(spark, "dim_user",    "user_id")
    dim_product = load_dim_keys(spark, "dim_product", "product_id")
    dim_date    = load_dim_keys(spark, "dim_date",    "date_key")

    starters = {
        "events": lambda: start_events_query(spark, dim_user),
        "orders": lambda: start_orders_query(spark, dim_user, dim_product, dim_date),
    }
    if RAW_ENABLED:
        print(f"[stream] Nhánh raw → {LAKE_DIR}/raw/kafka_* (trigger {RAW_TRIGGER})")
        starters["raw_events"] = lambda: start_raw_query(spark, "ecommerce.events", "events")
        starters["raw_orders"] = lambda: start_raw_query(spark, "ecommerce.orders", "orders")
    else:
        print("[stream] Nhánh raw đang tắt (RAW_ENABLED=0)")

    supervisor = Supervisor(starters)
    print(f"[stream] {len(spark.streams.active)} query đang chạy. Ctrl+C để dừng.")
    seen = {}
    try:
        while True:
            time.sleep(5)
            supervisor.check()
            try:
                record_progress(spark, seen)
            except Exception as e:      # số đo phụ, không được làm dừng stream
                print(f"[stream] không ghi được tiến độ: {e}")
    except KeyboardInterrupt:
        print("\n[stream] Dừng theo yêu cầu.")
        for q in spark.streams.active:
            q.stop()
    finally:
        spark.stop()


class Supervisor:
    """
    Giữ cho từng query chạy độc lập: query nào dừng vì lỗi thì khởi động lại riêng
    nó sau 10 s, 20 s, 40 s … (tối đa 5 phút); query khác không bị ảnh hưởng.
    Chạy lại từ checkpoint nên không mất và không trùng dữ liệu.
    """
    BASE_DELAY, MAX_DELAY = 10, 300

    def __init__(self, starters: dict):
        self.starters = starters
        self.queries = {}
        self.failures = {name: 0 for name in starters}
        self.retry_at = {}
        for name in starters:
            self._start(name)

    def _start(self, name: str):
        print(f"[stream] Khởi động query {name}...")
        try:
            self.queries[name] = self.starters[name]()
        except Exception as e:          # vd. PostgreSQL chưa sẵn sàng khi đọc dim
            self._schedule(name, e)

    def _schedule(self, name: str, error):
        self.failures[name] += 1
        delay = min(self.BASE_DELAY * 2 ** (self.failures[name] - 1), self.MAX_DELAY)
        self.retry_at[name] = time.time() + delay
        self.queries.pop(name, None)
        first_line = str(error).strip().splitlines()[0][:300] if str(error).strip() else repr(error)
        print(f"[stream] Query {name} lỗi (lần {self.failures[name]}): {first_line}")
        print(f"[stream] → khởi động lại {name} sau {delay}s; các query khác vẫn chạy")

    def check(self):
        for name, q in list(self.queries.items()):
            if q.isActive:
                if q.lastProgress and q.lastProgress.get("numInputRows", 0) > 0:
                    self.failures[name] = 0      # chạy ổn lại thì bỏ đếm lỗi
                continue
            error = q.exception()
            if error is None:                    # dừng chủ động, không khởi động lại
                self.queries.pop(name)
                print(f"[stream] Query {name} đã dừng")
            else:
                self._schedule(name, error)
        for name, when in list(self.retry_at.items()):
            if time.time() >= when:
                del self.retry_at[name]
                self._start(name)


if __name__ == "__main__":
    main()
