"""
bench.py — Đo hiệu năng toàn bộ pipeline TheLook.

Nhóm đo:
  1. Stream throughput + độ trễ  ở 1000, 5000, 10000 r/s trong 60s mỗi lần
  2. Batch thời gian             ở 25%, 50%, 100% CSV — 3 lần, lấy trung bình
  3. K-means thời gian           ở 25%, 50%, 100% khách — 3 lần
  4. 1 worker vs 2 worker        trên job batch 100% (spark.cores.max=1 / 2, không sửa compose)

Kết quả ghi vào perf/results.csv; mỗi lần chạy bench có một run_id riêng, nên
dashboard chỉ lấy speedup của lần đo gần nhất thay vì trộn mọi lần đã ghi.

Đo stream:
  - Throughput tính trên bản ghi đọc từ Kafka (trước khi lấy mẫu nhánh events;
    mặc định hiện tại là 100%, bộ đo ngày 08/12 chạy ở 20%),
    lấy từ stream_progress.jsonl, cộng cả hai topic.
  - Giới hạn đọc mỗi trigger (MAX_OFFSETS) đặt theo tốc độ phát: gấp 3 lần lượng
    phát trong một trigger 10 giây, để trần đọc không chặn mốc 5.000 / 10.000 r/s.
  - Sau mỗi lượt, chờ tồn đọng Kafka về 0 rồi mới đo lượt sau.

Chạy trên host (ngoài Docker, chỉ cần Python chuẩn), từ bất kỳ thư mục nào:
  python perf/bench.py [--skip-stream] [--skip-worker-compare]

Kết quả từng job được đọc từ ./data/perf (mount thành /data/perf trong container);
đổi bằng biến môi trường DATA_DIR nếu thư mục data nằm chỗ khác.
"""

import argparse
import csv
import json
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import stream_lag

# ── Cấu hình ────────────────────────────────────────────────────────────────
REPO_ROOT    = Path(__file__).resolve().parent.parent
# ./data trên host được mount vào /data trong container → đọc kết quả qua đường dẫn host
PERF_DIR     = Path(os.getenv("DATA_DIR", REPO_ROOT / "data")) / "perf"
RESULTS_FILE = Path(__file__).parent / "results.csv"
REPEATS      = 3

SPARK_MASTER = "spark://spark-master:7077"   # spark-submit chạy trong container
BENCH_DRIVER = "bench-driver"                # tên container driver, tránh trùng spark-stream
BENCH_PRODUCER = "bench-producer"            # tên container producer, để dừng chắc chắn
STREAM_TRIGGER_SEC = 10                      # trigger processingTime của nhánh mart
DRAIN_TIMEOUT      = 900                     # giây tối đa chờ tồn đọng về 0 sau mỗi lượt

STREAM_RATES     = [1000, 5000, 10000]  # bản ghi/giây
STREAM_DURATION  = 60                   # giây
PRODUCER_STATS   = PERF_DIR.parent / "producer_stats.json"   # producer ghi tốc độ thật vào đây
PRODUCER_LOAD_TIMEOUT = 300             # giây cho producer nạp CSV trước khi phát

RUN_ID           = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")

BATCH_FRACTIONS  = [0.25, 0.5, 1.0]
KMEANS_FRACTIONS = [0.25, 0.5, 1.0]
SCALE_COPIES     = [1, 4, 16]           # số lần đọc events.csv khi đo speedup theo cỡ dữ liệu


# ── Helper ───────────────────────────────────────────────────────────────────
def max_offsets_for(rate: int) -> int:
    """
    Trần bản ghi đọc mỗi trigger mỗi topic. Trigger processingTime không chạy dày
    hơn 10 giây, nên trần là trần cứng: thấp hơn rate × 10 thì throughput đo được
    chính là trần chứ không phải sức xử lý. Đặt gấp 3 để còn chỗ đuổi tồn đọng.
    """
    return max(5000, rate * STREAM_TRIGGER_SEC * 3)


def run_spark(script: str, extra_args: list[str] = None, master: str = SPARK_MASTER,
              cores: int | None = None):
    """Chạy spark-submit và trả về thời gian giây. cores: giới hạn spark.cores.max."""
    # Đặt tên riêng cho container driver: nếu dùng spark.driver.host=spark-stream
    # trong lúc service spark-stream đang chạy, executor có thể kết nối nhầm driver.
    cmd = [
        "docker", "compose", "run", "--rm", "--name", BENCH_DRIVER, "spark-stream",
        "spark-submit",
        "--master", master,
        "--conf", f"spark.driver.host={BENCH_DRIVER}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.executor.memory=512m",
        "--conf", "spark.executor.memoryOverhead=128m",
        "--conf", "spark.sql.shuffle.partitions=8",
    ] + (["--conf", f"spark.cores.max={cores}"] if cores else []) + [
        f"/app/{script}",
    ] + (extra_args or [])

    t0 = time.time()
    result = subprocess.run(cmd, capture_output=False, cwd=REPO_ROOT)
    elapsed = time.time() - t0

    if result.returncode != 0:
        print(f"[WARN] {script} thoát với code {result.returncode}")
    return elapsed


def write_result(row: dict):
    """Ghi một dòng vào results.csv."""
    ensure_results_header()
    with open(RESULTS_FILE, "a", newline="") as f:
        csv.DictWriter(f, fieldnames=RESULT_FIELDS).writerow({"run_id": RUN_ID, **row})


RESULT_FIELDS = [
    "timestamp", "group", "rate_rps", "fraction",
    "num_workers", "trial",
    "throughput_rps", "avg_latency_ms", "duration_sec", "run_id",
    "offered_rps", "data_mb",
]


def ensure_results_header():
    """Tạo results.csv kèm header; file có header cũ thì viết lại với cột mới để trống."""
    if RESULTS_FILE.exists():
        with open(RESULTS_FILE, newline="") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames == RESULT_FIELDS:
                return
            rows = list(reader)
    else:
        rows = []
    with open(RESULTS_FILE, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=RESULT_FIELDS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def avg(values: list) -> float:
    return round(sum(values) / len(values), 3) if values else 0.0


def count_workers() -> int:
    """Số container spark-worker đang chạy — ghi số đo thật thay vì hằng số 2."""
    r = subprocess.run(
        ["docker", "compose", "ps", "--status", "running", "--services"],
        cwd=REPO_ROOT, capture_output=True, text=True,
    )
    return sum(1 for s in r.stdout.split() if s.startswith("spark-worker"))


# ── Nhóm 1: Stream throughput + độ trễ ──────────────────────────────────────
def count_lines(path: Path) -> int:
    if not path.exists():
        return 0
    with open(path) as f:
        return sum(1 for _ in f)


def read_new(path: Path, skip: int) -> list[dict]:
    rows = []
    if path.exists():
        with open(path) as f:
            for i, line in enumerate(f):
                if i >= skip and line.strip():
                    try:
                        rows.append(json.loads(line))
                    except ValueError:
                        pass
    return rows


def mart_backlog() -> int:
    """Tổng số bản ghi Kafka mà nhánh mart (events + orders) chưa xử lý xong."""
    total = 0
    for query, topic in (("events", "ecommerce.events"), ("orders", "ecommerce.orders")):
        latest = stream_lag.kafka_latest(topic)
        done = stream_lag.committed(query, topic)
        offs = done[1] if done else {}
        total += sum(max(v - offs.get(p, 0), 0) for p, v in latest.items())
    return total


def wait_drained(timeout: int = DRAIN_TIMEOUT) -> bool:
    """Chờ nhánh mart xử lý hết tồn đọng, để lượt sau không cộng thêm backlog lượt trước."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        left = mart_backlog()
        if left == 0:
            return True
        print(f"    chờ stream xử lý nốt {left:,} bản ghi ...")
        time.sleep(10)
    print(f"[WARN] Sau {timeout}s vẫn còn tồn đọng — lượt sau sẽ bị ảnh hưởng")
    return False


def bench_stream(rate: int, duration: int):
    """
    Phát `rate` bản ghi/giây vào mỗi topic trong `duration` giây, rồi chờ stream xử lý
    hết. Producer nạp CSV xong mới bắt đầu tính giờ, phát lặp lại file nếu hết dữ liệu
    và ghi tốc độ thật ra file → tải đưa vào là số đo được, không phải số đặt.
    Throughput = bản ghi đọc từ Kafka / thời gian từ trigger đầu tới trigger cuối
    có dữ liệu; độ trễ lấy từ stream_metrics.jsonl (gồm cả thời gian nằm chờ trong Kafka).
    Trả về (tải đưa vào, throughput, độ trễ).
    """
    metrics_file  = PERF_DIR / "stream_metrics.jsonl"
    progress_file = PERF_DIR / "stream_progress.jsonl"
    metrics_before, progress_before = count_lines(metrics_file), count_lines(progress_file)

    producer_cmd = [
        "docker", "compose", "--profile", "producer",
        "run", "--rm", "--name", BENCH_PRODUCER, "producer",
        "python", "replay.py",
        "--rate", str(rate),
        "--topic", "both",
        "--duration", str(duration),
        "--loop",
        "--stats", f"/data/{PRODUCER_STATS.name}",
    ]
    PRODUCER_STATS.unlink(missing_ok=True)
    proc = subprocess.Popen(producer_cmd, cwd=REPO_ROOT)
    try:
        proc.wait(timeout=duration + PRODUCER_LOAD_TIMEOUT)
    except subprocess.TimeoutExpired:
        print("[bench] Producer quá thời gian — dừng container")
        # terminate() chỉ dừng client compose; phải xóa container thì producer mới ngừng gửi
        subprocess.run(["docker", "rm", "-f", BENCH_PRODUCER], capture_output=True)
        proc.wait(timeout=30)
    offered = read_offered(PRODUCER_STATS)

    wait_drained()
    time.sleep(STREAM_TRIGGER_SEC + 5)       # để driver ghi xong tiến độ của trigger cuối

    tps = kafka_throughput(read_new(progress_file, progress_before))
    lat = weighted_latency(read_new(metrics_file, metrics_before))
    return offered, tps, lat


def read_offered(path: Path) -> float:
    """Tổng tốc độ producer phát thật (bản ghi/giây, cộng các topic)."""
    try:
        stats = json.loads(path.read_text())
    except (OSError, ValueError):
        print("[bench] Không đọc được thống kê producer")
        return 0.0
    for tag, s in stats["topics"].items():
        print(f"    producer {tag}: {s['sent']:,} bản ghi / {s['seconds']:.0f}s → {s['rate']:,.0f} r/s")
    return float(stats["total_rps"])


def kafka_throughput(progress: list[dict]) -> float:
    """
    Bản ghi/giây đọc từ Kafka của nhánh mart, cộng hai topic. Mỗi query tính riêng
    từ lúc trigger đầu tiên có dữ liệu bắt đầu tới lúc trigger cuối có dữ liệu xong.
    """
    total = 0.0
    for job in ("events", "orders"):
        rs = [r for r in progress if r.get("job") == job and r.get("input_rows")]
        if not rs:
            continue
        starts = [datetime.fromisoformat(r["recorded_at"].replace("Z", "+00:00")).timestamp()
                  for r in rs]
        end = max(st + (r.get("trigger_sec") or 0) for st, r in zip(starts, rs))
        n = sum(r["input_rows"] for r in rs)
        span = end - min(starts)
        tps = n / span if span > 0 else 0.0
        print(f"    {job}: {n:,} bản ghi Kafka trong {span:.1f}s → {tps:,.0f} r/s")
        total += tps
    if total == 0:
        print("[bench] Không có tiến độ stream mới — stream_app.py có đang chạy?")
    return total


def weighted_latency(rows: list[dict]) -> float:
    """Độ trễ trung bình có trọng số theo số bản ghi của từng micro-batch."""
    n = sum(r.get("rows", 0) for r in rows)
    return sum(r.get("avg_latency_ms", 0) * r.get("rows", 0) for r in rows) / n if n else 0.0


# ── Nhóm 2: Batch ────────────────────────────────────────────────────────────
def bench_batch(fraction: float, cores: int | None = None) -> float:
    """Chạy batch_load.py và đọc thời gian từ JSON."""
    result_file = PERF_DIR / f"batch_{fraction}.json"
    result_file.unlink(missing_ok=True)   # tránh đọc nhầm kết quả cũ khi job lỗi
    run_spark("batch_load.py", ["--fraction", str(fraction)], cores=cores)
    if result_file.exists():
        with open(result_file) as f:
            return json.load(f).get("duration_sec", 0)
    return 0.0


# ── Nhóm 3: K-means ──────────────────────────────────────────────────────────
def bench_kmeans(fraction: float) -> float:
    """Chạy kmeans_customers.py và đọc thời gian từ JSON."""
    result_file = PERF_DIR / f"kmeans_{fraction}.json"
    result_file.unlink(missing_ok=True)   # tránh đọc nhầm kết quả cũ khi job lỗi
    run_spark("kmeans_customers.py", ["--fraction", str(fraction), "--k", "auto"])
    if result_file.exists():
        with open(result_file) as f:
            return json.load(f).get("duration_sec", 0)
    return 0.0


# ── Nhóm 4: 1 worker vs 2 worker ────────────────────────────────────────────
def bench_worker_compare(repeats: int = REPEATS, group: str = "worker_compare") -> dict:
    """
    Cùng một cụm 2 worker, giới hạn số core job được dùng bằng spark.cores.max
    (1 core = 1 worker vì mỗi worker có 1 core). Xen kẽ 1 và 2 ở từng lượt để
    nhiễu của máy (nhiệt, tác vụ nền) chia đều cho cả hai bên.
    """
    times: dict[int, list[float]] = {1: [], 2: []}
    for trial in range(repeats):
        for n_workers in (1, 2):
            t = bench_batch(1.0, cores=n_workers)
            times[n_workers].append(t)
            print(f"  {n_workers} worker, trial {trial+1}: {t:.1f}s")
            write_result({
                "timestamp":     datetime.now(tz=timezone.utc).isoformat(),
                "group":         group,
                "rate_rps":      0,
                "fraction":      1.0,
                "num_workers":   n_workers,
                "trial":         trial + 1,
                "throughput_rps": 0,
                "avg_latency_ms": 0,
                "duration_sec":  t,
            })
    results = {n: avg(v) for n, v in times.items()}

    speedup    = results[1] / results[2] if results.get(2) else 0
    efficiency = speedup / 2
    print(f"\n[bench] Worker compare:")
    print(f"  1 worker avg: {results.get(1, 0):.1f}s")
    print(f"  2 worker avg: {results.get(2, 0):.1f}s")
    print(f"  Speedup:      {speedup:.2f}x")
    print(f"  Efficiency:   {efficiency:.2%}")
    return results


# ── Nhóm 5: speedup theo cỡ dữ liệu ─────────────────────────────────────────
def run_scale(copies: int, cores: int) -> dict | None:
    """Chạy scale_test.py và đọc thời gian, cỡ dữ liệu từ JSON; job lỗi → None."""
    result_file = PERF_DIR / f"scale_{copies}.json"
    result_file.unlink(missing_ok=True)   # tránh đọc nhầm kết quả cũ khi job lỗi
    run_spark("scale_test.py", ["--copies", str(copies)], cores=cores)
    if not result_file.exists():
        return None
    with open(result_file) as f:
        return json.load(f)


def bench_size_scale(repeats: int = REPEATS):
    """
    Cùng một job, tăng dần cỡ dữ liệu, mỗi cỡ chạy với 1 và 2 worker xen kẽ. Trả lời
    câu hỏi: dữ liệu phải lớn cỡ nào thì thêm worker mới đáng.
    """
    for copies in SCALE_COPIES:
        times: dict[int, list[float]] = {1: [], 2: []}
        data_mb = 0
        for trial in range(repeats):
            for n_workers in (1, 2):
                r = run_scale(copies, n_workers)
                if r is None:
                    print(f"[WARN] scale copies={copies} {n_workers} worker không có kết quả, bỏ qua")
                    continue
                data_mb = r["data_mb"]
                times[n_workers].append(r["duration_sec"])
                print(f"  {data_mb:,} MB  {n_workers} worker, trial {trial+1}: {r['duration_sec']:.1f}s")
                write_result({
                    "timestamp":     datetime.now(tz=timezone.utc).isoformat(),
                    "group":         "size_scale",
                    "rate_rps":      0,
                    "fraction":      1.0,
                    "num_workers":   n_workers,
                    "trial":         trial + 1,
                    "throughput_rps": 0,
                    "avg_latency_ms": 0,
                    "duration_sec":  r["duration_sec"],
                    "data_mb":       data_mb,
                })
        if times[1] and times[2]:
            print(f"[bench] {data_mb:,} MB: 1 worker {avg(times[1]):.1f}s, 2 worker {avg(times[2]):.1f}s, "
                  f"speedup {avg(times[1]) / avg(times[2]):.2f}")


# ── Summary ───────────────────────────────────────────────────────────────────
def print_summary():
    if not RESULTS_FILE.exists():
        return
    print(f"\n{'='*70}")
    print(f"KẾT QUẢ ĐO — {RESULTS_FILE}")
    print(f"{'='*70}")
    with open(RESULTS_FILE) as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("run_id") != RUN_ID:
                continue
            g = row["group"]
            if g == "stream":
                print(f"  [stream] rate={row['rate_rps']}r/s  "
                      f"offered={row.get('offered_rps')}r/s  "
                      f"throughput={row['throughput_rps']}r/s  "
                      f"latency={row['avg_latency_ms']}ms")
            elif g == "batch":
                print(f"  [batch]  fraction={row['fraction']}  "
                      f"duration={row['duration_sec']}s")
            elif g == "kmeans":
                print(f"  [kmeans] fraction={row['fraction']}  "
                      f"duration={row['duration_sec']}s")
            elif g == "worker_compare":
                print(f"  [worker] n={row['num_workers']}  "
                      f"duration={row['duration_sec']}s")


# ── Main ─────────────────────────────────────────────────────────────────────
def set_stream(running: bool, max_offsets: int = 5000):
    """
    Bật/tắt spark-stream. Stream giữ cả 2 core của worker nên phải tắt khi chạy job batch.
    Bật với --force-recreate để biến MAX_OFFSETS mới có hiệu lực (container giữ env cũ).
    """
    cmd = ["docker", "compose", "up", "-d", "--force-recreate", "spark-stream"] if running else \
          ["docker", "compose", "stop", "spark-stream"]
    env = {**os.environ, "MAX_OFFSETS": str(max_offsets), "SAMPLE_FRACTION": "0.20"}
    subprocess.run(cmd, cwd=REPO_ROOT, env=env, check=True)
    if running:
        print("  Chờ stream khởi động (60s) ...")
        time.sleep(60)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-stream",         action="store_true")
    parser.add_argument("--skip-worker-compare", action="store_true")
    parser.add_argument("--only-stream", action="store_true",
                        help="Chỉ đo nhóm stream (bỏ batch, K-means, so sánh worker)")
    parser.add_argument("--only-worker-compare", action="store_true",
                        help="Chỉ đo 1 worker vs 2 worker")
    parser.add_argument("--pinned", action="store_true",
                        help="Số đo khi đã ghim CPU: ghi nhóm riêng, không đè số của cấu hình thường")
    parser.add_argument("--only-scale", action="store_true",
                        help="Chỉ đo speedup theo cỡ dữ liệu")
    parser.add_argument("--repeats", type=int, default=REPEATS,
                        help="Số lượt mỗi bên khi so sánh worker / theo cỡ dữ liệu")
    args = parser.parse_args()

    print(f"\n{'='*70}")
    print("TheLook Performance Benchmark")
    print(f"{'='*70}\n")

    workers = count_workers()
    print(f"Spark worker đang chạy: {workers}")

    if args.only_worker_compare:
        set_stream(False)   # stream giữ cả 2 core của worker
        bench_worker_compare(args.repeats,
                             "worker_compare_pinned" if args.pinned else "worker_compare")
        print_summary()
        return

    if args.only_scale:
        set_stream(False)
        bench_size_scale(args.repeats)
        print_summary()
        return

    # ── Nhóm 1: Stream ─────────────────────────────────────────────────────
    if not args.skip_stream:
        print("\n── Nhóm 1: Stream throughput + độ trễ ──────────────────────────")
        for rate in STREAM_RATES:
            print(f"  rate={rate}: MAX_OFFSETS={max_offsets_for(rate):,} mỗi trigger mỗi topic")
            set_stream(True, max_offsets_for(rate))
            wait_drained()
            tps_list, lat_list, off_list = [], [], []
            for trial in range(REPEATS):
                print(f"  rate={rate}  trial={trial+1}/{REPEATS} ...")
                offered, tps, lat = bench_stream(rate, STREAM_DURATION)
                off_list.append(offered)
                tps_list.append(tps)
                lat_list.append(lat)
                write_result({
                    "timestamp":     datetime.now(tz=timezone.utc).isoformat(),
                    "group":         "stream",
                    "rate_rps":      rate,
                    "fraction":      1.0,
                    "num_workers":   workers,
                    "trial":         trial + 1,
                    "throughput_rps": round(tps, 2),
                    "avg_latency_ms": round(lat, 2),
                    "duration_sec":  STREAM_DURATION,
                    "offered_rps":   round(offered, 2),
                })
            print(f"  rate={rate}  avg offered={avg(off_list):.0f}r/s  avg throughput={avg(tps_list):.0f}r/s  avg latency={avg(lat_list):.0f}ms")

    if args.only_stream:
        print_summary()
        print(f"\n[bench] Kết quả đã lưu vào {RESULTS_FILE}")
        return

    # ── Nhóm 2: Batch ──────────────────────────────────────────────────────
    set_stream(False)   # trả core cho job batch / K-means
    print("\n── Nhóm 2: Batch ───────────────────────────────────────────────")
    for fraction in BATCH_FRACTIONS:
        durations = []
        for trial in range(REPEATS):
            print(f"  fraction={fraction}  trial={trial+1}/{REPEATS} ...")
            d = bench_batch(fraction)
            durations.append(d)
            write_result({
                "timestamp":     datetime.now(tz=timezone.utc).isoformat(),
                "group":         "batch",
                "rate_rps":      0,
                "fraction":      fraction,
                "num_workers":   workers,
                "trial":         trial + 1,
                "throughput_rps": 0,
                "avg_latency_ms": 0,
                "duration_sec":  round(d, 2),
            })
        print(f"  fraction={fraction}  avg={avg(durations):.1f}s")

    # ── Nhóm 3: K-means ────────────────────────────────────────────────────
    print("\n── Nhóm 3: K-means ─────────────────────────────────────────────")
    for fraction in KMEANS_FRACTIONS:
        durations = []
        for trial in range(REPEATS):
            print(f"  fraction={fraction}  trial={trial+1}/{REPEATS} ...")
            d = bench_kmeans(fraction)
            durations.append(d)
            write_result({
                "timestamp":     datetime.now(tz=timezone.utc).isoformat(),
                "group":         "kmeans",
                "rate_rps":      0,
                "fraction":      fraction,
                "num_workers":   workers,
                "trial":         trial + 1,
                "throughput_rps": 0,
                "avg_latency_ms": 0,
                "duration_sec":  round(d, 2),
            })
        print(f"  fraction={fraction}  avg={avg(durations):.1f}s")

    # ── Nhóm 4: Worker compare ─────────────────────────────────────────────
    if not args.skip_worker_compare:
        print("\n── Nhóm 4: 1 worker vs 2 worker ───────────────────────────────")
        bench_worker_compare()
        print("\n── Nhóm 5: speedup theo cỡ dữ liệu ─────────────────────────────")
        bench_size_scale()

    print_summary()
    print(f"\n[bench] Kết quả đã lưu vào {RESULTS_FILE}")


if __name__ == "__main__":
    main()
