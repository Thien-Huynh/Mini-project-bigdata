"""
stream_lag.py — Spark Streaming đã xử lý hết dữ liệu trong Kafka chưa?

So offset mới nhất của từng partition Kafka với offset mà Spark đã xử lý xong
(batch đã commit cuối cùng trong checkpoint). Lag = số bản ghi còn chờ xử lý.
Lag = 0 ở mọi partition → stream đã bắt kịp (không còn tồn đọng).

Chạy:  make stream-lag        (hoặc python3 perf/stream_lag.py)
Chỉ dùng thư viện chuẩn của Python, chạy trên host.
"""

import json
import subprocess
import sys
from pathlib import Path

REPO_ROOT  = Path(__file__).resolve().parent.parent
CHECKPOINT = REPO_ROOT / "checkpoints"
# Nhánh mart (ghi PostgreSQL) và nhánh raw (chép nguyên bản tin sang Parquet)
QUERIES    = {"events": "ecommerce.events", "orders": "ecommerce.orders",
              "raw_events": "ecommerce.events", "raw_orders": "ecommerce.orders"}


def kafka_latest(topic: str) -> dict[str, int]:
    """Offset kế tiếp sẽ được ghi (log-end) của từng partition."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka", "kafka-get-offsets.sh",
         "--bootstrap-server", "localhost:9092", "--topic", topic, "--time", "-1"],
        cwd=REPO_ROOT, capture_output=True, text=True,
    )
    if out.returncode != 0:
        sys.exit(f"[ERR] Không đọc được offset Kafka ({topic}). Kafka có đang chạy? (make up)")
    result = {}
    for line in out.stdout.split():
        parts = line.split(":")          # topic:partition:offset
        if len(parts) == 3:
            result[parts[1]] = int(parts[2])
    return result


def committed(query: str, topic: str):
    """(batch_id, {partition: offset}) của batch đã xử lý xong cuối cùng, hoặc None."""
    commits = CHECKPOINT / query / "commits"
    offsets = CHECKPOINT / query / "offsets"
    if not commits.exists():
        return None
    ids = sorted(int(p.name) for p in commits.iterdir() if p.name.isdigit())
    if not ids:
        return None
    last = ids[-1]
    # Dòng cuối của offsets/<id> là offset kết thúc của batch, dạng {"topic": {"0": n, ...}}
    data = json.loads((offsets / str(last)).read_text().strip().splitlines()[-1])
    return last, {k: int(v) for k, v in data.get(topic, {}).items()}


def main():
    running = subprocess.run(
        ["docker", "compose", "ps", "--status", "running", "--services"],
        cwd=REPO_ROOT, capture_output=True, text=True,
    ).stdout.split()
    print(f"spark-stream: {'đang chạy' if 'spark-stream' in running else 'ĐÃ DỪNG'}\n")

    all_done = True
    for query, topic in QUERIES.items():
        latest = kafka_latest(topic)
        done = committed(query, topic)
        if done is None and query.startswith("raw_") and not (CHECKPOINT / query).exists():
            print(f"[{query}] bỏ qua: nhánh raw chưa chạy lần nào (hoặc RAW_ENABLED=0)\n")
            continue
        if done is None:
            print(f"[{query}] chưa có batch nào hoàn thành (checkpoint trống)")
            all_done = False
            continue
        batch_id, offs = done
        total_lag = 0
        print(f"[{query}] batch đã xong gần nhất: {batch_id}")
        for p in sorted(latest, key=int):
            lag = latest[p] - offs.get(p, 0)
            total_lag += max(lag, 0)
            print(f"    partition {p}: Kafka {latest[p]:>10,}   đã xử lý {offs.get(p, 0):>10,}   còn {max(lag, 0):>9,}")
        print(f"    → còn tồn đọng: {total_lag:,} bản ghi\n")
        all_done &= total_lag == 0

    if all_done:
        print("✔ Stream đã xử lý hết dữ liệu trong Kafka. Có thể chạy: make stream-stop && make analytics")
    else:
        print("… Stream chưa bắt kịp. Chạy lại lệnh này sau ít phút để xem số tồn đọng giảm dần.")


if __name__ == "__main__":
    main()
