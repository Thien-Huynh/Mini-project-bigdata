"""
replay.py — Phát lại TheLook CSV vào Kafka giống stream thật.

Sắp xếp theo created_at rồi phát từng bản ghi, gắn thêm emitted_at (giờ tường lúc gửi).
Độ trễ xử lý của Spark = processed_at - emitted_at.

Dùng:
  python replay.py --rate 1000 --topic both
  python replay.py --rate 5000 --topic events
  python replay.py --rate 10000 --topic orders
  python replay.py --rate 10000 --topic events --anonymous include

Mặc định bỏ event của khách chưa đăng nhập (user_id trống) vì nhánh mart không dùng.
--anonymous include / only phát cả / chỉ phát các event đó, để tầng raw đủ dữ liệu tính phễu.

Biến môi trường:
  KAFKA_BOOTSTRAP   mặc định kafka:9092
  DATA_DIR          mặc định /data/raw
"""

import argparse
import json
import os
import threading
import time
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewPartitions, NewTopic

# ── Cấu hình ────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
DATA_DIR        = os.getenv("DATA_DIR", "/data/raw")
# Số partition = số task Spark đọc song song mỗi topic. Key = user_id nên thứ tự
# bản ghi của từng user vẫn được giữ trong một partition.
NUM_PARTITIONS  = int(os.getenv("KAFKA_PARTITIONS", "3"))

TOPIC_EVENTS = "ecommerce.events"
TOPIC_ORDERS = "ecommerce.orders"

# Whitelist event_type — chốt sau khi chạy batch_load.py --fraction 0.25
EVENT_WHITELIST = {"home", "department", "product", "cart", "purchase", "cancel"}

# Whitelist status đơn hàng
ORDER_STATUS_WHITELIST = {"Processing", "Shipped", "Complete", "Returned", "Cancelled"}

# ── Admin: tạo topic / tăng partition nếu cần ───────────────────────────────
def ensure_topics():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    existing = admin.list_topics(timeout=10).topics
    to_create, to_grow = [], []
    for t in [TOPIC_EVENTS, TOPIC_ORDERS]:
        if t not in existing:
            to_create.append(NewTopic(t, num_partitions=NUM_PARTITIONS, replication_factor=1))
        elif len(existing[t].partitions) < NUM_PARTITIONS:
            # Topic cũ 1 partition → tăng lên (Kafka chỉ cho tăng, không cho giảm)
            to_grow.append(NewPartitions(t, NUM_PARTITIONS))

    for label, fs in (("tạo topic", admin.create_topics(to_create) if to_create else {}),
                      ("tăng partition", admin.create_partitions(to_grow) if to_grow else {})):
        for t, f in fs.items():
            try:
                f.result()
                print(f"[admin] Đã {label}: {t} ({NUM_PARTITIONS} partition)")
            except Exception as e:
                print(f"[admin] {t}: {e}")


# ── Producer helper ──────────────────────────────────────────────────────────
def make_producer():
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "linger.ms": 5,
        "batch.size": 65536,
        "acks": 1,
    })


def delivery_report(err, msg):
    if err:
        print(f"[ERR] delivery failed: {err}")


def _val(row, name: str, cast, default=None):
    """Lấy cột từ namedtuple của itertuples; NaN / thiếu cột → default."""
    v = getattr(row, name, None)
    return cast(v) if v is not None and pd.notna(v) else default


# ── Gửi có giới hạn tốc độ ───────────────────────────────────────────────────
def send_paced(tag: str, topic: str, make_records, rate: int, stop_evt: threading.Event,
               start_evt: threading.Event | None = None, duration: float = 0,
               loop: bool = False) -> dict:
    """
    Gửi bản ghi vào topic với tốc độ trung bình `rate` bản ghi/giây, trả về số đã gửi.

    Không sleep(1/rate) sau từng bản ghi (độ phân giải sleep + chi phí mỗi dòng
    khiến 5k–10k r/s không thể đạt). Thay vào đó cứ mỗi ~5ms bản ghi thì ngủ
    tới mốc t0 + sent/rate theo đồng hồ thực, nên sai lệch không bị cộng dồn.

    make_records: hàm trả về một lượt bản ghi mới (để --loop phát lại từ đầu).
    start_evt:    chờ tín hiệu này mới gửi, để các topic bắt đầu cùng lúc sau khi
                  đã nạp xong CSV (thời gian nạp không bị tính vào cửa sổ đo).
    duration:     > 0 thì dừng sau đúng chừng ấy giây kể từ lúc bắt đầu gửi.
    loop:         hết file thì phát lại từ đầu (file orders chỉ có ~182 nghìn dòng,
                  ở 10.000 r/s hết sau 18 giây). Bản ghi lặp vẫn qua đủ các bước xử
                  lý của stream, chỉ không tạo dòng mới trong mart.
    """
    p = make_producer()
    pace_every = max(1, rate // 200)
    sent = 0
    if start_evt is not None:
        start_evt.wait()
    t0 = time.perf_counter()

    def timed_out():
        return duration > 0 and time.perf_counter() - t0 >= duration

    while not stop_evt.is_set() and not timed_out():
        for record in make_records():
            if stop_evt.is_set() or timed_out():
                break
            record["emitted_at"] = datetime.now(tz=timezone.utc).isoformat()
            value = json.dumps(record).encode()
            # Khách ẩn danh không có user_id → key theo phiên, vừa giữ thứ tự vừa rải đều partition
            key = str(record["user_id"] if record["user_id"] is not None else record["session_id"]).encode()
            while True:
                try:
                    p.produce(topic, key=key, value=value, on_delivery=delivery_report)
                    break
                except BufferError:          # hàng đợi local đầy → chờ broker xác nhận bớt
                    p.poll(0.05)
            p.poll(0)
            sent += 1

            if sent % pace_every == 0:
                delay = t0 + sent / rate - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
            if sent % 10000 == 0:
                actual = sent / (time.perf_counter() - t0)
                print(f"[{tag}] {sent:,} bản ghi đã gửi  | thực tế {actual:,.0f} r/s", flush=True)
        if not loop:
            break

    sending = time.perf_counter() - t0
    p.flush()
    # Tốc độ tính trên cả cửa sổ đo: topic hết dữ liệu sớm thì tốc độ trung bình thấp hơn
    window = max(duration, sending) if duration > 0 else sending
    actual = sent / window if window > 0 else 0
    print(f"[{tag}] Hoàn thành: {sent:,} bản ghi trong {window:.1f}s  "
          f"| mục tiêu {rate:,} r/s, thực tế {actual:,.0f} r/s", flush=True)
    return {"sent": sent, "seconds": round(window, 3), "rate": round(actual, 2)}


# ── Phát events ──────────────────────────────────────────────────────────────
EVENT_COLS = {"id", "user_id", "session_id", "sequence_number", "created_at",
              "event_type", "traffic_source", "browser", "city", "uri"}


def load_events(anonymous: str = "skip") -> pd.DataFrame:
    print(f"[events] Đang tải {DATA_DIR}/events.csv ...", flush=True)
    # Chỉ đọc cột cần gửi; cột lặp nhiều giá trị dùng category để tiết kiệm RAM
    df = pd.read_csv(
        f"{DATA_DIR}/events.csv",
        usecols=lambda c: c in EVENT_COLS,
        parse_dates=["created_at"],
        dtype={"event_type": "category", "traffic_source": "category",
               "browser": "category", "city": "category"},
    )
    df = df.dropna(subset=["event_type"])
    if anonymous == "skip":
        df = df[df["user_id"].notna()]
    elif anonymous == "only":
        df = df[df["user_id"].isna()]
    df = df[df["event_type"].isin(EVENT_WHITELIST)]
    df = df.sort_values("created_at").reset_index(drop=True)
    print(f"[events] {len(df):,} bản ghi sau lọc", flush=True)
    return df


def event_records(df: pd.DataFrame):
    return (
        {
            "event_id":        _val(row, "id", int),
            "user_id":         _val(row, "user_id", int),
            "session_id":      _val(row, "session_id", str),
            "sequence_number": _val(row, "sequence_number", int, 0),
            "created_at":      str(row.created_at),
            "event_type":      str(row.event_type),
            "traffic_source":  _val(row, "traffic_source", str, ""),
            "browser":         _val(row, "browser", str, ""),
            "city":            _val(row, "city", str, ""),
            "uri":             _val(row, "uri", str, ""),
        }
        for row in df.itertuples(index=False)
    )


# ── Phát orders ──────────────────────────────────────────────────────────────
def build_order_items(df_o: pd.DataFrame, df_oi: pd.DataFrame) -> pd.DataFrame:
    """
    Một dòng mỗi món hàng, kèm trạng thái của đơn chứa nó.

    `status` của bản tin là trạng thái của MÓN (một đơn có thể có món đã trả, món
    đang giao); trạng thái đơn đi kèm ở `order_status` để tham khảo. Lọc whitelist
    trên chính trạng thái món, nên dòng nào được gửi thì stream cũng giữ, không có
    dòng gửi đi rồi bị lọc mất ở stream.
    """
    df = df_oi.merge(df_o.rename(columns={"status": "order_status"}),
                     on="order_id", how="left")
    df = df.dropna(subset=["user_id", "order_id"])
    df = df[df["status"].isin(ORDER_STATUS_WHITELIST)]
    return df.sort_values("created_at", kind="stable").reset_index(drop=True)


def order_record(row) -> dict:
    return {
        "order_item_id": int(row.id),
        "order_id":      int(row.order_id),
        "user_id":       int(row.user_id),
        "product_id":    _val(row, "product_id", int),
        "status":        str(row.status),                      # trạng thái món
        "order_status":  _val(row, "order_status", str),       # trạng thái đơn
        "created_at":    str(row.created_at),
        "sale_price":    _val(row, "sale_price", float, 0.0),
        "returned_at":   _val(row, "returned_at", str),
        "num_of_item":   _val(row, "num_of_item", int, 1),
    }


def load_orders() -> pd.DataFrame:
    print(f"[orders] Đang tải {DATA_DIR}/orders.csv và order_items.csv ...", flush=True)
    df_o  = pd.read_csv(f"{DATA_DIR}/orders.csv",
                        usecols=["order_id", "status", "num_of_item"])
    df_oi = pd.read_csv(f"{DATA_DIR}/order_items.csv",
                        usecols=["id", "order_id", "user_id", "product_id", "status",
                                 "created_at", "returned_at", "sale_price"],
                        parse_dates=["created_at", "returned_at"])

    df = build_order_items(df_o, df_oi)
    print(f"[orders] {len(df):,} bản ghi sau lọc", flush=True)
    return df


def order_records(df: pd.DataFrame):
    return (order_record(row) for row in df.itertuples(index=False))


# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="TheLook Kafka producer")
    parser.add_argument("--rate",  type=int, default=1000,
                        help="Bản ghi/giây mỗi luồng (mặc định 1000)")
    parser.add_argument("--topic", choices=["events", "orders", "both"], default="both",
                        help="Topic cần phát (mặc định both)")
    parser.add_argument("--anonymous", choices=["skip", "include", "only"], default="skip",
                        help="Event của khách ẩn danh: bỏ (mặc định), phát cùng, hoặc chỉ phát chúng")
    parser.add_argument("--duration", type=float, default=0,
                        help="Số giây phát, tính từ lúc nạp xong CSV (0 = phát hết file)")
    parser.add_argument("--loop", action="store_true",
                        help="Hết file thì phát lại từ đầu (dùng khi đo hiệu năng)")
    parser.add_argument("--stats", default="",
                        help="Ghi số bản ghi và tốc độ thực tế ra file JSON này")
    args = parser.parse_args()

    print(f"[replay] rate={args.rate} r/s  topic={args.topic}  kafka={KAFKA_BOOTSTRAP}", flush=True)
    ensure_topics()

    # Nạp CSV trước rồi mới phát, để các topic bắt đầu cùng lúc
    sources = {}
    if args.topic in ("events", "both"):
        df_e = load_events(args.anonymous)
        sources["events"] = (TOPIC_EVENTS, lambda: event_records(df_e))
    if args.topic in ("orders", "both"):
        df_oi = load_orders()
        sources["orders"] = (TOPIC_ORDERS, lambda: order_records(df_oi))

    stop_evt, start_evt = threading.Event(), threading.Event()
    stats, threads = {}, []

    def worker(tag, topic, make_records):
        stats[tag] = send_paced(tag, topic, make_records, args.rate, stop_evt,
                                start_evt, args.duration, args.loop)

    for tag, (topic, make_records) in sources.items():
        t = threading.Thread(target=worker, args=(tag, topic, make_records), daemon=True)
        threads.append(t)
        t.start()
    started = datetime.now(tz=timezone.utc).isoformat()
    start_evt.set()

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\n[replay] Dừng theo yêu cầu.", flush=True)
        stop_evt.set()
        for t in threads:
            t.join(timeout=10)

    if args.stats:
        with open(args.stats, "w") as f:
            json.dump({"target_rps": args.rate, "started_at": started, "topics": stats,
                       "total_rps": round(sum(v["rate"] for v in stats.values()), 2)}, f, indent=2)


if __name__ == "__main__":
    main()
