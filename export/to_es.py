"""
to_es.py — Đẩy chỉ số từ PostgreSQL / file sang Elasticsearch.

Chỉ số:
  pipeline_metrics   kết quả đo của bench.py (perf/results.csv) + từng micro-batch
                     của stream (data/perf/stream_metrics.jsonl)
  customer_segments  mỗi cụm: tên, quy mô, tỷ trọng khách / doanh thu, đặc điểm trung bình
  segment_features   mỗi (cụm, đặc trưng): z-score của trung bình cụm — vẽ bản đồ nhiệt
  customer_profile   mỗi khách: cụm, 8 đặc trưng, khoảng cách tới tâm, nhân khẩu học
  kmeans_silhouette  silhouette theo k (data/perf/kmeans_silhouette_1.0.json)
  sales_daily        doanh thu thuần + số đơn + số đơn trả theo ngày
  sales_monthly      mỗi tháng: doanh thu thuần, số đơn, giá trị TB/đơn, tỷ lệ huỷ / trả
  kpi_summary        một document: 12 tháng gần nhất so với 12 tháng trước đó
  order_items        mỗi món hàng (~182.000), kèm danh mục, thương hiệu, quốc gia, kênh đến
  inventory_items    mỗi đơn vị hàng trong kho (~490.000): kho, đã bán chưa, vốn tồn, lãi gộp, tuổi tồn
  system_health      đèn trạng thái tại thời điểm export (stream, độ trễ, Kafka tồn đọng)
  stream_progress    tiến độ từng query streaming (data/perf/stream_progress.jsonl)
  funnel             phễu theo phiên, mỗi tổ hợp tháng × kênh × loại khách (make funnel)
  behavior_monthly   khách hoạt động và hành vi theo tháng (fact_user_day)
  behavior_segment   hành vi trung bình mỗi khách theo phân khúc
  dq_reconciliation  đối soát raw với mart, mỗi topic một document (make quality)
  dq_rejections      số bản tin bị loại theo lý do
  data_freshness     mỗi nguồn / kết quả được cập nhật lần cuối khi nào

Chạy:
  docker compose --profile exporter run --rm exporter
  chế độ live (make live): đặt LIVE_INTERVAL=10, cứ 10 giây đẩy các chỉ số vận hành
  (micro-batch, tiến độ query, trạng thái, độ tươi), ghi đè theo _id, không xoá.
  hoặc trên host (cần requests + psycopg2):
    ES_HOST=http://localhost:9200 POSTGRES_HOST=localhost DATA_DIR=./data python export/to_es.py

Thoát với mã 1 nếu có bước nào lỗi (index sai mapping, document bị từ chối...),
để `docker compose run` không báo thành công khi dữ liệu không vào được ES.

Biến môi trường:
  ES_HOST         mặc định http://elasticsearch:9200
  POSTGRES_*      giống các job Spark
  SPARK_UI        mặc định http://spark-master:8080 (hỏi trạng thái ứng dụng stream)
  LIVE_INTERVAL   số giây giữa hai vòng đẩy ở chế độ live; 0 (mặc định) = chạy một lần
"""

import csv
import json
import os
import pathlib
import signal
import sys
import time
from contextlib import closing
from datetime import datetime, timezone

import psycopg2
import requests

ES_HOST = os.getenv("ES_HOST", "http://elasticsearch:9200")
RESULTS_CSV = os.getenv("RESULTS_CSV", str(pathlib.Path(__file__).resolve().parent.parent / "perf" / "results.csv"))
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB   = os.getenv("POSTGRES_DB",   "thelook_mart")
PG_USER = os.getenv("POSTGRES_USER", "thelook")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "thelook")

LIVE_INTERVAL = float(os.getenv("LIVE_INTERVAL", "0"))

SPARK_UI = os.getenv("SPARK_UI", "http://spark-master:8080")
STREAM_APP = "TheLook-Streaming"   # appName trong spark/stream_app.py
LATENCY_WARN_SEC, LATENCY_BAD_SEC = 30, 60
BACKLOG_WARN, BACKLOG_BAD = 10_000, 100_000   # bản ghi còn chờ trong Kafka, cộng mọi query

BULK_CHUNK = 1000   # số document mỗi request _bulk

FEATURES = ["recency", "frequency", "monetary", "return_rate",
            "sessions", "views", "add_to_cart", "purchases"]
# Tên hiện trên bản đồ nhiệt của dashboard (số thứ tự giữ đúng thứ tự RFM → hành vi)
FEATURE_LABELS = {
    "recency": "1. Số ngày từ lần mua cuối", "frequency": "2. Số đơn", "monetary": "3. Tổng chi",
    "return_rate": "4. Tỷ lệ trả hàng", "sessions": "5. Số phiên", "views": "6. Lượt xem",
    "add_to_cart": "7. Thêm giỏ", "purchases": "8. Lượt mua",
}


class ExportError(Exception):
    """Lỗi khiến một chỉ số không vào được Elasticsearch."""


# ── Helper ───────────────────────────────────────────────────────────────────
def pg_query(sql: str) -> list[tuple]:
    """Chạy một câu SELECT; kết nối luôn được đóng kể cả khi query lỗi."""
    with closing(psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )) as conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def bulk_index(index: str, docs: list[tuple[str, dict]], log: bool = True):
    """
    NDJSON bulk insert, chia lô BULK_CHUNK document. `docs` là danh sách
    (_id, body) — _id không nằm trong body nên không bị map thành field thừa.
    _bulk trả 200 kể cả khi từng document bị từ chối → đọc `items` để đếm lỗi.
    """
    failed, reasons = 0, []
    for i in range(0, len(docs), BULK_CHUNK):
        lines = []
        for doc_id, body in docs[i:i + BULK_CHUNK]:
            lines.append(json.dumps({"index": {"_index": index, "_id": str(doc_id)}}))
            lines.append(json.dumps(body))
        r = requests.post(
            f"{ES_HOST}/_bulk?refresh=true",
            data=("\n".join(lines) + "\n").encode(),
            headers={"Content-Type": "application/x-ndjson"},
            timeout=60,
        )
        if r.status_code != 200:
            raise ExportError(f"bulk {index}: HTTP {r.status_code} {r.text[:300]}")
        result = r.json()
        if result.get("errors"):
            for item in result["items"]:
                err = item.get("index", {}).get("error")
                if err:
                    failed += 1
                    if len(reasons) < 3:
                        reasons.append(f"{err.get('type')}: {err.get('reason')}")

    ok = len(docs) - failed
    if log or failed:
        print(f"[es] {index}: {ok}/{len(docs)} docs")
    if failed:
        raise ExportError(f"{index}: {failed} document bị từ chối — " + " | ".join(reasons))


def ensure_index(index: str, mapping: dict):
    """
    Tạo index nếu chưa có. Nếu đã có thì áp mapping (thêm field mới); field đổi
    kiểu sẽ bị ES từ chối → báo lỗi rõ thay vì coi mọi HTTP 400 là "đã tồn tại".
    """
    head = requests.head(f"{ES_HOST}/{index}", timeout=10)
    if head.status_code == 404:
        r = requests.put(f"{ES_HOST}/{index}", json=mapping, timeout=10)
        if r.status_code == 200:
            return
        err_type = (r.json().get("error") or {}).get("type") if r.content else None
        if err_type == "resource_already_exists_exception":   # tạo đồng thời
            return
        raise ExportError(f"tạo index {index}: HTTP {r.status_code} {r.text[:300]}")
    if head.status_code != 200:
        raise ExportError(f"kiểm tra index {index}: HTTP {head.status_code}")

    r = requests.put(f"{ES_HOST}/{index}/_mapping", json=mapping["mappings"], timeout=10)
    if r.status_code != 200:
        raise ExportError(
            f"mapping {index} không khớp index hiện có (HTTP {r.status_code}): {r.text[:300]}\n"
            f"  → xoá index rồi chạy lại: curl -X DELETE {ES_HOST}/{index}"
        )


def clear_index(index: str, query: dict | None = None):
    """
    Xoá document (giữ mapping) khớp `query`, mặc định là tất cả — dùng khi tập _id
    có thể nhỏ đi giữa hai lần chạy. Chỉ gọi sau khi đã đọc được nguồn dữ liệu.
    """
    r = requests.post(
        f"{ES_HOST}/{index}/_delete_by_query?refresh=true&conflicts=proceed",
        json={"query": query or {"match_all": {}}}, timeout=60,
    )
    if r.status_code != 200:
        raise ExportError(f"xoá dữ liệu cũ {index}: HTTP {r.status_code} {r.text[:300]}")


def num(value, cast=float):
    """Ô CSV rỗng → None; ô không phải số → ValueError (dòng đó bị bỏ qua)."""
    if value is None or str(value).strip() == "":
        return None
    return cast(float(value))


def without_none(d: dict) -> dict:
    """Bỏ field không đo được thay vì ghi hằng số giả."""
    return {k: v for k, v in d.items() if v is not None}


# ── Mapping ──────────────────────────────────────────────────────────────────
MAPPING_METRICS = {
    "mappings": {
        "properties": {
            "recorded_at":    {"type": "date"},
            "job_name":       {"type": "keyword"},
            "query_name":     {"type": "keyword"},  # stream_*: events | orders
            "rate_rps":       {"type": "integer"},
            "throughput_rps": {"type": "float"},    # chỉ bench_stream: bản ghi / thời gian thật, cộng events + orders
            "batch_rate_rps": {"type": "float"},    # chỉ stream_*: rows / thời gian xử lý của một micro-batch
            "avg_latency_ms": {"type": "float"},
            "duration_sec":   {"type": "float"},    # thời gian chạy của job / micro-batch
            "window_sec":     {"type": "float"},    # cửa sổ đo của bench stream
            "rows":           {"type": "integer"},
            "new_rows":       {"type": "integer"},  # stream_*: bản ghi chưa từng có trong mart
            "duplicate_rows": {"type": "integer"},
            "num_workers":    {"type": "integer"},
            "data_fraction":  {"type": "float"},
            "trial":          {"type": "integer"},
            "run_id":         {"type": "keyword"},   # một lần chạy bench.py
            "offered_rps":    {"type": "float"},    # bench_stream: producer phát thật, cộng 2 topic
            "latency_sec":    {"type": "float"},    # bench_stream: avg_latency_ms / 1000
            "speedup":        {"type": "float"},    # bench_speedup, bench_scale_speedup: 1 worker / N worker
            "data_mb":        {"type": "integer"},  # bench_size_scale: cỡ dữ liệu vào
        }
    }
}

MAPPING_SEGMENTS = {
    "mappings": {
        "properties": {
            "cluster_id":    {"type": "integer"},
            "count":         {"type": "integer"},
            "avg_monetary":  {"type": "float"},
            "avg_recency":   {"type": "float"},
            "avg_frequency": {"type": "float"},
            "avg_sessions":  {"type": "float"},
            "avg_purchases": {"type": "float"},
            "avg_views":     {"type": "float"},
            "avg_add_to_cart": {"type": "float"},
            "avg_return_rate": {"type": "float"},
            "segment_name":  {"type": "keyword"},
            "total_monetary": {"type": "float"},
            "customer_share": {"type": "float"},    # 0–1
            "revenue_share":  {"type": "float"},    # 0–1, theo tổng monetary
        }
    }
}

MAPPING_SEGMENT_FEATURES = {
    "mappings": {
        "properties": {
            "cluster_id":   {"type": "integer"},
            "segment_name": {"type": "keyword"},
            "feature":      {"type": "keyword"},
            "mean":         {"type": "float"},
            "zscore":       {"type": "float"},    # (TB cụm − TB toàn bộ) / độ lệch chuẩn toàn bộ
        }
    }
}

MAPPING_PROFILE = {
    "mappings": {
        "properties": {
            "user_id":        {"type": "long"},
            "cluster_id":     {"type": "integer"},
            "segment_name":   {"type": "keyword"},
            "distance":       {"type": "float"},
            **{f: {"type": "float"} for f in FEATURES},
            "age":            {"type": "integer"},
            "age_group":      {"type": "keyword"},
            "gender":         {"type": "keyword"},
            "country":        {"type": "keyword"},
            "traffic_source": {"type": "keyword"},
            "top_category":   {"type": "keyword"},   # danh mục mua nhiều nhất (bỏ đơn huỷ)
        }
    }
}

MAPPING_SILHOUETTE = {
    "mappings": {
        "properties": {
            "run_at":     {"type": "date"},
            "k":          {"type": "integer"},
            "silhouette": {"type": "float"},
            "selected":   {"type": "keyword"},
        }
    }
}

MAPPING_SALES = {
    "mappings": {
        "properties": {
            "event_date":   {"type": "date", "format": "yyyy-MM-dd"},
            "revenue":      {"type": "float"},     # doanh thu thuần: bỏ Cancelled và hàng đã trả
            "num_orders":   {"type": "integer"},   # số đơn không bị huỷ
            "num_returned": {"type": "integer"},   # số ĐƠN có ít nhất một món bị trả
        }
    }
}


# ── 1. Pipeline metrics ─────────────────────────────────────────────────────
def read_stream_metrics(perf_dir: pathlib.Path) -> list[tuple[str, dict]] | None:
    """
    Mỗi micro-batch một document. Dòng hỏng (ghi dở, rỗng) bị bỏ qua, không làm rơi
    cả file. Trả None nếu file không tồn tại (khác với file có nhưng rỗng).
    """
    sm = perf_dir / "stream_metrics.jsonl"
    if not sm.exists():
        print(f"[to_es] Không thấy {sm}, giữ nguyên metric stream đã có trên ES")
        return None
    docs, skipped = [], 0
    with open(sm) as fp:
        for i, line in enumerate(fp):
            try:
                d = json.loads(line)
                rows = int(d.get("rows", 0))
                dur = d.get("duration_sec")
                docs.append((f"stream_{i}", without_none({
                    "recorded_at":    d["recorded_at"],
                    "job_name":       d.get("job", "stream"),
                    "query_name":     d.get("job", "stream").removeprefix("stream_"),
                    "avg_latency_ms": d.get("avg_latency_ms"),
                    "latency_sec":    d["avg_latency_ms"] / 1000 if d.get("avg_latency_ms") is not None else None,
                    "rows":           rows,
                    "new_rows":       d.get("new_rows"),
                    "duplicate_rows": rows - d["new_rows"] if d.get("new_rows") is not None else None,
                    # Dòng cũ không có thời lượng → không tính (không giả định trigger 10s).
                    # Đây là tốc độ xử lý RIÊNG batch này, không tính thời gian chờ
                    # trigger → để ở field riêng, không trộn với throughput_rps của bench.
                    "duration_sec":   dur,
                    "batch_rate_rps": rows / dur if dur else None,
                    "num_workers":    d.get("num_executors"),
                })))
            except (ValueError, KeyError, TypeError):
                skipped += 1
    if skipped:
        print(f"[to_es] stream_metrics.jsonl: bỏ qua {skipped} dòng hỏng")
    return docs


def read_bench_results() -> list[tuple[str, dict]] | None:
    """
    perf/results.csv của bench.py — nguồn duy nhất cho batch / K-means / bench stream /
    so sánh worker, với timestamp lúc đo và số worker thật. (Không đọc batch_*.json /
    kmeans_*.json nữa: các file đó chỉ giữ lần chạy cuối và không có thời điểm chạy.)
    """
    path = pathlib.Path(RESULTS_CSV)
    if not path.exists():
        print(f"[to_es] Không thấy {path}, giữ nguyên kết quả bench đã có trên ES")
        return None
    docs, skipped = [], 0
    with open(path, newline="") as fp:
        for row in csv.DictReader(fp):
            try:
                group = row["group"]
                duration = num(row["duration_sec"])
                run_id = row["run_id"]
                body = {
                    "recorded_at":    row["timestamp"],
                    "job_name":       f"bench_{group}",
                    "run_id":         run_id,
                    "data_fraction":  num(row["fraction"]),
                    "num_workers":    num(row["num_workers"], int),
                    "trial":          num(row["trial"], int),
                }
                if group == "stream":
                    # duration_sec của dòng stream là cửa sổ đo, không phải thời gian job
                    rate = num(row["rate_rps"], int)
                    lat = num(row["avg_latency_ms"])
                    body.update(rate_rps=rate,
                                throughput_rps=num(row["throughput_rps"]),
                                avg_latency_ms=lat,
                                latency_sec=lat / 1000 if lat is not None else None,
                                # tốc độ producer đo được, cộng hai topic; cùng đơn
                                # vị với throughput (bản ghi Kafka trước lấy mẫu)
                                offered_rps=num(row.get("offered_rps") or None),
                                window_sec=duration)
                else:
                    body["duration_sec"] = duration
                    body["data_mb"] = num(row.get("data_mb") or None, int)
                docs.append((f"bench_{group}_{row['timestamp']}", without_none(body)))
            except (ValueError, KeyError, TypeError):
                skipped += 1
    if skipped:
        print(f"[to_es] results.csv: bỏ qua {skipped} dòng hỏng")
    docs = latest_runs(docs)
    return docs + speedup_docs(docs) + scale_speedup_docs(docs)


def latest_runs(docs: list[tuple[str, dict]]) -> list[tuple[str, dict]]:
    """
    Mỗi nhóm đo (stream, batch, kmeans, worker_compare, size_scale) chỉ giữ lần chạy bench gần
    nhất có nhóm đó. results.csv giữ mọi lần đo, nhưng dashboard chỉ hiện bản mới nhất
    để số của code cũ không trộn vào trung bình.
    """
    newest: dict[str, tuple[str, str]] = {}
    for _, d in docs:
        job, at = d["job_name"], d["recorded_at"]
        if job not in newest or at > newest[job][0]:
            newest[job] = (at, d["run_id"])
    return [(k, d) for k, d in docs if d["run_id"] == newest[d["job_name"]][1]]


def speedup_docs(docs: list[tuple[str, dict]]) -> list[tuple[str, dict]]:
    """
    Speedup = thời gian trung bình 1 worker / thời gian trung bình N worker, chỉ trong
    lần chạy bench gần nhất có đủ cả số đo 1 worker (results.csv giữ mọi lần đo, trộn
    lại thì lần đo cũ kéo lệch kết quả).
    """
    runs: dict[str, dict[int, list[float]]] = {}
    last_seen: dict[str, str] = {}
    for _, d in docs:
        if d["job_name"] == "bench_worker_compare" and d.get("duration_sec") and d.get("num_workers"):
            run = d["run_id"]
            runs.setdefault(run, {}).setdefault(d["num_workers"], []).append(d["duration_sec"])
            last_seen[run] = max(last_seen.get(run, d["recorded_at"]), d["recorded_at"])
    complete = [r for r, t in runs.items() if 1 in t and len(t) > 1]
    if not complete:
        return []
    run = max(complete, key=lambda r: last_seen[r])
    times, latest = runs[run], last_seen[run]
    base = sum(times[1]) / len(times[1])
    return [(f"bench_speedup_{n}", {
        "recorded_at": latest, "job_name": "bench_speedup", "num_workers": n, "run_id": run,
        "speedup": round(base / (sum(v) / len(v)), 3),
    }) for n, v in sorted(times.items())]


def scale_speedup_docs(docs: list[tuple[str, dict]]) -> list[tuple[str, dict]]:
    """Speedup 2 worker ở từng cỡ dữ liệu (docs đã lọc còn lần đo mới nhất)."""
    sizes: dict[int, dict[int, list[float]]] = {}
    meta: dict[int, tuple[str, str]] = {}
    for _, d in docs:
        if d["job_name"] == "bench_size_scale" and d.get("duration_sec") and d.get("data_mb"):
            mb = d["data_mb"]
            sizes.setdefault(mb, {}).setdefault(d["num_workers"], []).append(d["duration_sec"])
            meta[mb] = max(meta.get(mb, ("", "")), (d["recorded_at"], d["run_id"]))
    out = []
    for mb, times in sorted(sizes.items()):
        if 1 not in times or 2 not in times:
            continue
        speedup = (sum(times[1]) / len(times[1])) / (sum(times[2]) / len(times[2]))
        out.append((f"bench_scale_speedup_{mb}", {
            "recorded_at": meta[mb][0], "job_name": "bench_scale_speedup", "run_id": meta[mb][1],
            "data_mb": mb, "num_workers": 2, "speedup": round(speedup, 4),
        }))
    return out


def push_pipeline_metrics():
    ensure_index("pipeline_metrics", MAPPING_METRICS)
    perf_dir = pathlib.Path(os.getenv("DATA_DIR", "/data")) / "perf"
    stream_docs = read_stream_metrics(perf_dir)
    bench_docs  = read_bench_results()
    if stream_docs is None and bench_docs is None:
        # Chạy exporter trước bench, hoặc sai DATA_DIR / RESULTS_CSV: không xoá gì
        print("[to_es] pipeline_metrics: không có file nguồn nào, giữ nguyên index")
        return

    # Mỗi file nguồn chứa toàn bộ lịch sử của nó → chỉ xoá phần document do file
    # đọc được sinh ra, rồi ghi lại. File vắng mặt thì phần của nó được giữ.
    # Luôn xoá document của phiên bản cũ (batch_load / kmeans gắn thời điểm export).
    prefixes = (["stream"] if stream_docs is not None else []) + \
               (["bench_"] if bench_docs is not None else [])
    clear_index("pipeline_metrics", {"bool": {"should":
        [{"prefix": {"job_name": p}} for p in prefixes] +
        [{"terms": {"job_name": ["batch_load", "kmeans"]}}]}})

    docs = (stream_docs or []) + (bench_docs or [])
    if docs:
        bulk_index("pipeline_metrics", docs)
    else:
        print("[to_es] pipeline_metrics: file nguồn rỗng")


# ── 2. Customer segments ────────────────────────────────────────────────────
def name_segments(stats: list[dict]) -> dict[int, str]:
    """
    Đặt tên cụm theo đặc điểm trung bình, không theo số thứ tự (cluster_id có thể
    đổi sau mỗi lần chạy K-means). Hai cụm trùng tên thì thêm số cụm để phân biệt.
    """
    total = sum(c["count"] for c in stats) or 1

    def overall(feature):
        return sum(c[f"avg_{feature}"] * c["count"] for c in stats) / total

    money, freq, views = overall("monetary"), overall("frequency"), overall("views")
    names = {}
    for c in stats:
        if c["avg_return_rate"] >= 0.5:
            name = "Hay trả hàng"
        elif c["avg_frequency"] < 0.2 and c["avg_monetary"] < 0.5 * money:
            name = "Chưa mua / ít hoạt động"
        elif c["avg_monetary"] >= 4 * money:
            name = "VIP"                         # chi tiêu gấp 4 lần trở lên mức chung
        elif c["avg_monetary"] > 1.5 * money and c["avg_frequency"] >= 2 * freq:
            name = "Mua đều"                     # chi khá, quay lại mua nhiều đơn
        elif c["avg_monetary"] > 1.5 * money and c["avg_views"] >= 3 * views:
            name = "Xem nhiều, ít đơn"           # chi khá nhưng phần lớn chỉ 1 đơn, xem rất nhiều
        elif c["avg_monetary"] > 1.5 * money:
            name = "Giá trị cao"
        else:
            name = "Phổ thông"
        names[c["cluster_id"]] = name
    values = list(names.values())
    return {k: f"{v} (cụm {k})" if values.count(v) > 1 else v for k, v in names.items()}


def segment_stats() -> list[dict]:
    """Trung bình 8 đặc trưng, số khách và tổng chi tiêu của từng cụm, kèm tên cụm."""
    avgs = ", ".join(f"AVG(cf.{f})" for f in FEATURES)
    rows = pg_query(f"""
        SELECT cs.cluster_id, COUNT(*), SUM(cf.monetary), {avgs}
        FROM customer_segments cs
        JOIN customer_features cf ON cs.user_id = cf.user_id
        GROUP BY cs.cluster_id
        ORDER BY cs.cluster_id;
    """)
    stats = []
    for r in rows:
        c = {"cluster_id": r[0], "count": r[1], "total_monetary": round(float(r[2] or 0), 2)}
        for f, v in zip(FEATURES, r[3:]):
            c[f"avg_{f}"] = round(float(v or 0), 4)
        stats.append(c)
    names = name_segments(stats)
    n_total = sum(c["count"] for c in stats) or 1
    money = sum(c["total_monetary"] for c in stats) or 1
    for c in stats:
        c["segment_name"] = names[c["cluster_id"]]
        c["customer_share"] = round(c["count"] / n_total, 6)   # làm tròn sớm hơn sẽ lệch số 1 chữ số thập phân
        c["revenue_share"] = round(c["total_monetary"] / money, 6)
    return stats


def push_customer_segments():
    ensure_index("customer_segments", MAPPING_SEGMENTS)
    stats = segment_stats()
    # _id = cluster_id: chạy lại với K nhỏ hơn thì cụm thừa sẽ còn trong index.
    # Query xong mới xoá, để lỗi Postgres không để lại index trống.
    clear_index("customer_segments")
    if stats:
        bulk_index("customer_segments", [(c["cluster_id"], c) for c in stats])


def push_segment_features():
    ensure_index("segment_features", MAPPING_SEGMENT_FEATURES)
    stats = segment_stats()
    cols = ", ".join(f"AVG({f}), STDDEV_POP({f})" for f in FEATURES)
    overall = pg_query(f"SELECT {cols} FROM customer_features;")[0]
    docs = []
    for i, f in enumerate(FEATURES):
        mean, std = float(overall[2 * i] or 0), float(overall[2 * i + 1] or 0)
        for c in stats:
            m = c[f"avg_{f}"]
            docs.append((f"{c['cluster_id']}_{f}", {
                "cluster_id": c["cluster_id"], "segment_name": c["segment_name"],
                "feature": FEATURE_LABELS[f], "mean": m,
                "zscore": round((m - mean) / std, 3) if std else 0.0,
            }))
    clear_index("segment_features")
    if stats:
        bulk_index("segment_features", docs)


def age_group(age) -> str:
    if age is None:
        return "không rõ"
    for upper, label in ((25, "dưới 25"), (35, "25–34"), (45, "35–44"), (55, "45–54")):
        if age < upper:
            return label
    return "55 trở lên"


def push_customer_profile(fetch_size: int = 5000):
    """
    Một document mỗi khách (~100.000). Đọc bằng cursor phía server theo từng lô để
    không nạp cả bảng vào RAM (container exporter chỉ có 256 MB).
    """
    ensure_index("customer_profile", MAPPING_PROFILE)
    names = {c["cluster_id"]: c["segment_name"] for c in segment_stats()}
    feats = ", ".join(f"cf.{f}" for f in FEATURES)
    sql = f"""
        WITH cat AS (
            SELECT DISTINCT ON (user_id) user_id, category FROM (
                SELECT foi.user_id, p.category, COUNT(*) AS n
                FROM fact_order_item foi
                JOIN dim_product p ON p.product_id = foi.product_id
                WHERE foi.status <> 'Cancelled'
                GROUP BY foi.user_id, p.category
            ) t ORDER BY user_id, n DESC, category
        )
        SELECT cs.user_id, cs.cluster_id, cs.distance, {feats},
               u.age, u.gender, u.country, u.traffic_source, cat.category
        FROM customer_segments cs
        JOIN customer_features cf ON cf.user_id = cs.user_id
        JOIN dim_user u           ON u.user_id  = cs.user_id
        LEFT JOIN cat             ON cat.user_id = cs.user_id
    """
    total = 0
    with closing(psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )) as conn, conn.cursor(name="profile") as cur:
        cur.execute(sql)
        rows = cur.fetchmany(fetch_size)
        clear_index("customer_profile")   # đọc được lô đầu rồi mới xoá
        while rows:
            docs = []
            for r in rows:
                user_id, cid, dist = r[0], r[1], r[2]
                values = r[3:3 + len(FEATURES)]
                age, gender, country, source, category = r[3 + len(FEATURES):]
                docs.append((user_id, without_none({
                    "user_id": user_id, "cluster_id": cid, "segment_name": names.get(cid),
                    "distance": float(dist) if dist is not None else None,
                    **{f: float(v) if v is not None else None for f, v in zip(FEATURES, values)},
                    "age": age, "age_group": age_group(age), "gender": gender,
                    "country": country, "traffic_source": source,
                    "top_category": category or "chưa mua",
                })))
            bulk_index("customer_profile", docs, log=False)
            total += len(docs)
            rows = cur.fetchmany(fetch_size)
    print(f"[es] customer_profile: {total} docs")


def push_silhouette():
    path = pathlib.Path(os.getenv("DATA_DIR", "/data")) / "perf" / "kmeans_silhouette_1.0.json"
    if not path.exists():
        print(f"[to_es] Không thấy {path} (chạy make kmeans), bỏ qua silhouette")
        return
    ensure_index("kmeans_silhouette", MAPPING_SILHOUETTE)
    try:
        data = json.loads(path.read_text())
        run_at = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc).isoformat()
        docs = [(r["k"], {"run_at": run_at, "k": r["k"], "silhouette": r["silhouette"],
                          "selected": "được chọn" if r["k"] == data["best_k"] else "khác"})
                for r in data["results"]]
    except (ValueError, KeyError, TypeError) as e:
        raise ExportError(f"{path.name} hỏng: {e}")
    clear_index("kmeans_silhouette")
    bulk_index("kmeans_silhouette", docs)


# ── 3. Sales daily ───────────────────────────────────────────────────────────
def push_sales_daily():
    ensure_index("sales_daily", MAPPING_SALES)
    # Doanh thu thuần khớp với monetary của build_features.py (bỏ Cancelled), và bỏ
    # thêm món đã trả. num_orders và num_returned cùng đơn vị: số đơn.
    rows = pg_query("""
        SELECT
            dd.full_date AS event_date,
            COALESCE(SUM(foi.sale_price) FILTER (
                WHERE foi.status <> 'Cancelled' AND NOT COALESCE(foi.is_returned, FALSE)
            ), 0)                                                         AS revenue,
            COUNT(DISTINCT foi.order_id) FILTER (WHERE foi.status <> 'Cancelled') AS num_orders,
            COUNT(DISTINCT foi.order_id) FILTER (WHERE foi.is_returned)  AS num_returned
        FROM fact_order_item foi
        JOIN dim_date dd ON foi.date_key = dd.date_key
        GROUP BY dd.full_date
        ORDER BY dd.full_date;
    """)
    docs = [
        (str(r[0]), {
            "event_date":   str(r[0]),
            "revenue":      round(float(r[1] or 0), 2),
            "num_orders":   int(r[2] or 0),
            "num_returned": int(r[3] or 0),
        })
        for r in rows
    ]
    clear_index("sales_daily")   # bỏ document cũ tính doanh thu gộp cả đơn huỷ
    if docs:
        bulk_index("sales_daily", docs)


# ── 4. Kinh doanh ───────────────────────────────────────────────────────────
# Đơn "bị huỷ" = mọi món trong đơn đều Cancelled; đơn "trả" = có ít nhất một món bị trả.
# Doanh thu thuần = tổng sale_price, bỏ món Cancelled và món đã trả (như sales_daily).
ORDERS_CTE = """
    WITH orders AS (
        SELECT order_id, user_id, MIN(created_at) AS created_at,
               BOOL_AND(status = 'Cancelled')           AS cancelled,
               BOOL_OR(COALESCE(is_returned, FALSE))    AS returned,
               COALESCE(SUM(sale_price) FILTER (
                   WHERE status <> 'Cancelled' AND NOT COALESCE(is_returned, FALSE)), 0) AS revenue
        FROM fact_order_item
        GROUP BY order_id, user_id
    )
"""

ORDER_AGGS = """
    COALESCE(SUM(revenue), 0),
    COUNT(*) FILTER (WHERE NOT cancelled),
    COUNT(*),
    COUNT(*) FILTER (WHERE cancelled),
    COUNT(*) FILTER (WHERE returned),
    COUNT(DISTINCT user_id) FILTER (WHERE NOT cancelled)
"""


def order_summary(revenue, orders, all_orders, cancelled, returned, buyers) -> dict:
    revenue = float(revenue)
    return without_none({
        "revenue":     round(revenue, 2),
        "num_orders":  orders,
        "aov":         round(revenue / orders, 2) if orders else None,
        "cancel_rate": round(cancelled / all_orders, 4) if all_orders else None,   # / mọi đơn
        "return_rate": round(returned / orders, 4) if orders else None,           # / đơn không huỷ
        "num_buyers":  buyers,
    })


SUMMARY_PROPS = {
    "revenue":     {"type": "double"},
    "num_orders":  {"type": "integer"},
    "aov":         {"type": "float"},
    "cancel_rate": {"type": "float"},
    "return_rate": {"type": "float"},
    "num_buyers":  {"type": "integer"},
}

MAPPING_MONTHLY = {"mappings": {"properties": {
    "month": {"type": "date", "format": "yyyy-MM-dd"}, **SUMMARY_PROPS}}}

KPI_KEYS = list(SUMMARY_PROPS)

MAPPING_KPI = {"mappings": {"properties": {
    **SUMMARY_PROPS,
    **{f"{k}_change": {"type": "float"} for k in KPI_KEYS},
    "period_start": {"type": "date", "format": "yyyy-MM-dd"},
    "period_end":   {"type": "date", "format": "yyyy-MM-dd"},
}}}

MAPPING_ITEMS = {"mappings": {"properties": {
    "order_item_id":  {"type": "long"},
    "order_id":       {"type": "long"},
    "user_id":        {"type": "long"},
    "created_at":     {"type": "date"},
    "status":         {"type": "keyword"},
    "sale_price":     {"type": "float"},
    "net_revenue":    {"type": "float"},
    "returned_flag":  {"type": "byte"},     # 1/0, không ghi cho món Cancelled → AVG = tỷ lệ trả
    "cancelled_flag": {"type": "byte"},     # 1/0 → AVG = tỷ lệ huỷ (các món cùng đơn chung trạng thái)
    "segment_name":   {"type": "keyword"},  # phân khúc của khách (K-means)
    "category":       {"type": "keyword"},
    "brand":          {"type": "keyword"},
    "department":     {"type": "keyword"},
    "country":        {"type": "keyword"},
    "traffic_source": {"type": "keyword"},
}}}


def push_sales_monthly():
    ensure_index("sales_monthly", MAPPING_MONTHLY)
    rows = pg_query(ORDERS_CTE + f"""
        SELECT DATE_TRUNC('month', created_at)::date, {ORDER_AGGS}
        FROM orders GROUP BY 1 ORDER BY 1;
    """)
    # Gắn ngày 15 để múi giờ của trình duyệt không đẩy document sang tháng khác
    docs = [(r[0].strftime("%Y-%m"),
             {"month": r[0].replace(day=15).isoformat(), **order_summary(*r[1:])}) for r in rows]
    clear_index("sales_monthly")
    if docs:
        bulk_index("sales_monthly", docs)


def push_kpi_summary():
    """
    "Hiện tại" = 12 tháng kết thúc ở ngày có đơn mới nhất trong mart (không phải hôm nay:
    dữ liệu mô phỏng dừng ở quá khứ). "Trước" = 12 tháng liền trước đó.
    *_change: doanh thu, số đơn, giá trị TB, số khách là % thay đổi (0.1 = +10%);
    hai tỷ lệ huỷ / trả là chênh lệch điểm phần trăm (0.01 = +1 điểm).
    """
    ensure_index("kpi_summary", MAPPING_KPI)
    rows = pg_query(ORDERS_CTE + f""",
        bounds AS (SELECT MAX(created_at)::date AS last_day FROM orders)
        SELECT p.n, (last_day - p.n * INTERVAL '12 months')::date + 1,
               (last_day - (p.n - 1) * INTERVAL '12 months')::date, {ORDER_AGGS}
        FROM bounds CROSS JOIN (VALUES (1), (2)) AS p(n)
        JOIN orders ON created_at::date >  (last_day - p.n * INTERVAL '12 months')::date
                   AND created_at::date <= (last_day - (p.n - 1) * INTERVAL '12 months')::date
        GROUP BY p.n, last_day ORDER BY p.n;
    """)
    periods = {r[0]: (r[1], r[2], order_summary(*r[3:])) for r in rows}
    clear_index("kpi_summary")
    if 1 not in periods:
        return
    start, end, doc = periods[1]
    doc.update(period_start=start.isoformat(), period_end=end.isoformat())
    previous = periods.get(2, (None, None, {}))[2]
    for key in KPI_KEYS:
        now, before = doc.get(key), previous.get(key)
        if now is None or before is None:
            continue
        if key.endswith("_rate"):
            doc[f"{key}_change"] = round(now - before, 4)
        elif before:
            doc[f"{key}_change"] = round(now / before - 1, 4)
    bulk_index("kpi_summary", [("current", doc)])


def push_order_items(fetch_size: int = 5000):
    """Một document mỗi món hàng, đọc theo lô bằng cursor phía server."""
    ensure_index("order_items", MAPPING_ITEMS)
    names = {c["cluster_id"]: c["segment_name"] for c in segment_stats()}
    sql = """
        SELECT f.order_item_id, f.order_id, f.user_id, f.created_at, f.status,
               f.sale_price, COALESCE(f.is_returned, FALSE),
               p.category, p.brand, p.department, u.country, u.traffic_source, cs.cluster_id
        FROM fact_order_item f
        LEFT JOIN customer_segments cs ON cs.user_id = f.user_id
        LEFT JOIN dim_product p ON p.product_id = f.product_id
        LEFT JOIN dim_user u    ON u.user_id    = f.user_id
    """
    total = 0
    with closing(psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )) as conn, conn.cursor(name="items") as cur:
        cur.execute(sql)
        rows = cur.fetchmany(fetch_size)
        clear_index("order_items")
        while rows:
            docs = []
            for (item_id, order_id, user_id, created, status, price, returned,
                 category, brand, department, country, source, cluster) in rows:
                price = float(price or 0)
                sold = status != "Cancelled"
                docs.append((item_id, without_none({
                    "order_item_id": item_id, "order_id": order_id, "user_id": user_id,
                    "created_at": created.isoformat() if created else None,
                    "status": status, "sale_price": price,
                    "net_revenue": price if sold and not returned else 0.0,
                    "returned_flag": int(returned) if sold else None,
                    "cancelled_flag": int(not sold),
                    "segment_name": names.get(cluster, "chưa phân nhóm"),
                    "category": category, "brand": brand or "không rõ",
                    "department": department, "country": country, "traffic_source": source,
                })))
            bulk_index("order_items", docs, log=False)
            total += len(docs)
            rows = cur.fetchmany(fetch_size)
    print(f"[es] order_items: {total} docs")


# ── 4b. Kho hàng ────────────────────────────────────────────────────────────
MAPPING_INVENTORY = {"mappings": {"properties": {
    "inventory_item_id":   {"type": "long"},
    "product_id":          {"type": "long"},
    "distribution_center": {"type": "keyword"},
    "dc_location":         {"type": "geo_point"},
    "category":            {"type": "keyword"},
    "brand":               {"type": "keyword"},
    "department":          {"type": "keyword"},
    "created_at":          {"type": "date"},     # lúc nhập kho
    "sold_at":             {"type": "date"},
    "sold_flag":           {"type": "integer"},  # trung bình = tỷ lệ bán (sell-through)
    "cost":                {"type": "float"},
    "retail_price":        {"type": "float"},
    "stock_cost":          {"type": "float"},    # vốn còn nằm trong kho: cost nếu chưa bán
    "sold_revenue":        {"type": "float"},    # giá bán niêm yết nếu đã bán
    "gross_margin":        {"type": "float"},    # giá bán - giá vốn nếu đã bán
    "days_to_sell":        {"type": "float"},    # từ nhập kho đến lúc bán
    "age_days":            {"type": "float"},    # chưa bán: đã nằm kho bao lâu
    "age_bucket":          {"type": "keyword"},
}}}

AGE_BUCKETS = [(90, "1. Dưới 3 tháng"), (180, "2. 3–6 tháng"), (365, "3. 6–12 tháng")]


def age_bucket(days: float) -> str:
    for limit, label in AGE_BUCKETS:
        if days < limit:
            return label
    return "4. Trên 1 năm"


def push_inventory_items(fetch_size: int = 5000):
    """
    Một document mỗi đơn vị hàng trong kho. Tuổi tồn kho tính tới mốc cuối của dữ liệu
    (thời điểm nhập hoặc bán muộn nhất), không tới hôm nay, vì TheLook dừng ở 01/2024.
    Lãi gộp dùng giá niêm yết của sản phẩm: kho hàng không nối được tới đơn cụ thể.
    """
    ensure_index("inventory_items", MAPPING_INVENTORY)
    as_of = pg_query("SELECT GREATEST(MAX(created_at), MAX(sold_at)) FROM fact_inventory_item;")[0][0]
    if as_of is None:
        raise ExportError("fact_inventory_item rỗng — chạy make batch trước")
    sql = """
        SELECT i.inventory_item_id, i.product_id, i.created_at, i.sold_at, i.cost,
               p.retail_price, p.category, p.brand, p.department,
               d.name, d.latitude, d.longitude
        FROM fact_inventory_item i
        LEFT JOIN dim_product p             ON p.product_id = i.product_id
        LEFT JOIN dim_distribution_center d ON d.distribution_center_id = i.distribution_center_id
    """
    total = 0
    with closing(psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )) as conn, conn.cursor(name="inventory") as cur:
        cur.execute(sql)
        rows = cur.fetchmany(fetch_size)
        clear_index("inventory_items")
        while rows:
            docs = []
            for (item_id, product_id, created, sold, cost, price, category, brand,
                 department, dc, lat, lon) in rows:
                cost, price = float(cost or 0), float(price or 0)
                doc = {
                    "inventory_item_id": item_id, "product_id": product_id,
                    "distribution_center": dc or "không rõ",
                    "dc_location": {"lat": lat, "lon": lon} if lat is not None else None,
                    "category": category, "brand": brand or "không rõ", "department": department,
                    "created_at": created.isoformat() if created else None,
                    "sold_at": sold.isoformat() if sold else None,
                    "sold_flag": int(sold is not None),
                    "cost": round(cost, 2), "retail_price": round(price, 2),
                }
                if sold is not None:
                    doc.update(stock_cost=0.0, sold_revenue=round(price, 2),
                               gross_margin=round(price - cost, 2), age_bucket="0. Đã bán")
                    if created:
                        doc["days_to_sell"] = round(max((sold - created).total_seconds(), 0) / 86400, 1)
                else:
                    doc.update(stock_cost=round(cost, 2), sold_revenue=0.0, gross_margin=0.0)
                    if created:
                        age = max((as_of - created).total_seconds(), 0) / 86400
                        doc.update(age_days=round(age, 1), age_bucket=age_bucket(age))
                docs.append((item_id, without_none(doc)))
            bulk_index("inventory_items", docs, log=False)
            total += len(docs)
            rows = cur.fetchmany(fetch_size)
    print(f"[es] inventory_items: {total} docs (tuổi tồn kho tính tới {as_of:%Y-%m-%d})")


# ── 5. Trạng thái hệ thống ──────────────────────────────────────────────────
MAPPING_HEALTH = {"mappings": {"properties": {
    "order":      {"type": "integer"},
    "check":      {"type": "keyword"},
    "status":     {"type": "keyword"},
    "detail":     {"type": "keyword"},
    "value_sec":  {"type": "float"},
    "checked_at": {"type": "date"},
}}}


def stream_status() -> tuple[str, str]:
    """Hỏi Spark master xem ứng dụng stream có đang chạy không."""
    try:
        r = requests.get(f"{SPARK_UI}/json/", timeout=5)
        r.raise_for_status()
        apps = r.json().get("activeapps", [])
    except (requests.RequestException, ValueError):
        return "⚪ Không xác định", "Spark không phản hồi"
    for app in apps:
        if app.get("name") == STREAM_APP:
            if app.get("state") == "RUNNING":
                return "🟢 Đang chạy", f"{app.get('cores')} core"
            return "🟡 Chờ tài nguyên", f"trạng thái {app.get('state')}"
    return "🔴 Đã dừng", "không có job stream"


def latency_status(latency_sec: float) -> str:
    if latency_sec > LATENCY_BAD_SEC:
        return "🔴 Quá tải"
    if latency_sec > LATENCY_WARN_SEC:
        return "🟡 Chậm"
    return "🟢 Đạt ngưỡng"


def last_batches() -> dict[str, dict]:
    """Micro-batch cuối cùng của từng query trong stream_metrics.jsonl."""
    perf_dir = pathlib.Path(os.getenv("DATA_DIR", "/data")) / "perf"
    latest = {}
    for _, d in read_stream_metrics(perf_dir) or []:
        if d.get("avg_latency_ms") is not None:
            latest[d["job_name"]] = d     # file ghi nối tiếp → dòng sau mới hơn
    return latest


def read_progress() -> list[dict] | None:
    """Tiến độ query do driver stream ghi. None nếu chưa có file; dòng hỏng bị bỏ qua."""
    path = pathlib.Path(os.getenv("DATA_DIR", "/data")) / "perf" / "stream_progress.jsonl"
    if not path.exists():
        return None
    records = []
    with open(path) as fp:
        for line in fp:
            try:
                d = json.loads(line)
                d["job"], d["recorded_at"]          # bắt buộc
                records.append(d)
            except (ValueError, KeyError, TypeError):
                pass
    return records


def backlog_status() -> tuple[str, str]:
    """Cộng tồn đọng ở lần ghi cuối của từng query."""
    latest = {d["job"]: d for d in read_progress() or [] if d.get("backlog") is not None}
    if not latest:
        return "⚪ Chưa có số đo", "chạy make stream"
    total = sum(d["backlog"] for d in latest.values())
    when = max(d["recorded_at"] for d in latest.values())[:10]
    if total > BACKLOG_BAD:
        status = "🔴 Tồn đọng lớn"
    elif total > BACKLOG_WARN:
        status = "🟡 Đang đuổi"
    else:
        status = "🟢 Đã bắt kịp"
    return status, f"{total:,} bản ghi, ngày {when}"


MAPPING_PROGRESS = {"mappings": {"properties": {
    "job":           {"type": "keyword"},
    "query_name":    {"type": "keyword"},
    "recorded_at":   {"type": "date"},
    "batch_id":      {"type": "long"},
    "input_rows":    {"type": "long"},
    "input_rps":     {"type": "float"},
    "processed_rps": {"type": "float"},
    "trigger_sec":   {"type": "float"},
    "backlog":       {"type": "long"},
    "num_executors": {"type": "integer"},
}}}


def progress_docs(records: list[dict]) -> list[tuple[str, dict]]:
    return [(f"{d['job']}_{d['recorded_at']}", without_none({**d, "query_name": d["job"]}))
            for d in records]


def push_stream_progress():
    ensure_index("stream_progress", MAPPING_PROGRESS)
    records = read_progress()
    if records is None:
        print("[to_es] Chưa có stream_progress.jsonl (chạy make stream), bỏ qua")
        return
    clear_index("stream_progress")
    if records:
        bulk_index("stream_progress", progress_docs(records))


# ── 6. Hành vi và phễu ───────────────────────────────────────────────────────
MAPPING_FUNNEL = {"mappings": {"properties": {
    "level":             {"type": "keyword"},   # cell | step
    "step":              {"type": "keyword"},
    "visitor":           {"type": "keyword"},
    "traffic_source":    {"type": "keyword"},
    "month":             {"type": "date", "format": "yyyy-MM-dd"},
    "sessions":          {"type": "long"},
    "view_sessions":     {"type": "long"},
    "cart_sessions":     {"type": "long"},
    "purchase_sessions": {"type": "long"},
    "bought_sessions":   {"type": "long"},      # phiên có mua, kể cả thiếu bước xem / giỏ
}}}

FUNNEL_STEPS = ["1. Vào phiên", "2. Xem sản phẩm", "3. Thêm vào giỏ", "4. Mua"]


def push_funnel():
    """
    Mỗi tổ hợp (tháng, kênh đến, loại khách) một document "cell" (để tính tỷ lệ) và bốn
    document "step" (để vẽ phễu). Số đếm cộng được nên mọi bộ lọc trên dashboard kết hợp được.
    """
    ensure_index("funnel", MAPPING_FUNNEL)
    rows = pg_query("""
        SELECT month, traffic_source, visitor, SUM(sessions), SUM(view_sessions),
               SUM(cart_sessions), SUM(purchase_sessions), SUM(bought_sessions)
        FROM funnel_sessions GROUP BY 1, 2, 3;
    """)
    if not rows:
        print("[to_es] funnel_sessions trống (chạy make funnel), bỏ qua phễu")
        return
    docs = []
    for month, source, visitor, *counts in rows:
        key = f"{month}_{source}_{visitor}"
        base = without_none({"month": month.replace(day=15).isoformat() if month else None,
                             "traffic_source": source, "visitor": visitor})
        sessions, views, carts, buys, bought = (int(v or 0) for v in counts)
        docs.append((f"cell_{key}", {**base, "level": "cell", "sessions": sessions,
                                     "view_sessions": views, "cart_sessions": carts,
                                     "purchase_sessions": buys, "bought_sessions": bought}))
        for step, n in zip(FUNNEL_STEPS, (sessions, views, carts, buys)):
            docs.append((f"step_{key}_{step}", {**base, "level": "step", "step": step, "sessions": n}))
    clear_index("funnel")
    bulk_index("funnel", docs)


BEHAVIOR = ["sessions", "views", "add_to_cart", "purchases"]

MAPPING_BEHAVIOR_MONTHLY = {"mappings": {"properties": {
    "month":        {"type": "date", "format": "yyyy-MM-dd"},
    "active_users": {"type": "integer"},
    **{f: {"type": "long"} for f in BEHAVIOR},
}}}

MAPPING_BEHAVIOR_SEGMENT = {"mappings": {"properties": {
    "segment_name":      {"type": "keyword"},
    "users":             {"type": "integer"},
    "active_users":      {"type": "integer"},
    "active_share":      {"type": "float"},
    **{f"{f}_per_user": {"type": "float"} for f in BEHAVIOR},   # trên khách có hoạt động
    "purchases_per_cart": {"type": "float"},
}}}


def push_behavior_monthly():
    ensure_index("behavior_monthly", MAPPING_BEHAVIOR_MONTHLY)
    sums = ", ".join(f"SUM({f})" for f in BEHAVIOR)
    rows = pg_query(f"""
        SELECT DATE_TRUNC('month', event_date)::date, COUNT(DISTINCT user_id), {sums}
        FROM fact_user_day GROUP BY 1 ORDER BY 1;
    """)
    docs = [(r[0].strftime("%Y-%m"), {"month": r[0].replace(day=15).isoformat(),
             "active_users": r[1], **{f: int(v) for f, v in zip(BEHAVIOR, r[2:])}}) for r in rows]
    clear_index("behavior_monthly")
    if docs:
        bulk_index("behavior_monthly", docs)


def push_behavior_segment():
    ensure_index("behavior_segment", MAPPING_BEHAVIOR_SEGMENT)
    names = {c["cluster_id"]: c["segment_name"] for c in segment_stats()}
    sums = ", ".join(f"SUM(b.{f})" for f in BEHAVIOR)
    inner = ", ".join(f"SUM({f}) AS {f}" for f in BEHAVIOR)
    rows = pg_query(f"""
        WITH b AS (SELECT user_id, {inner} FROM fact_user_day GROUP BY user_id)
        SELECT cs.cluster_id, COUNT(*), COUNT(b.user_id), {sums}
        FROM customer_segments cs LEFT JOIN b ON b.user_id = cs.user_id
        GROUP BY cs.cluster_id;
    """)
    docs = []
    for cid, users, active, *totals in rows:
        t = {f: int(v or 0) for f, v in zip(BEHAVIOR, totals)}
        docs.append((cid, without_none({
            "segment_name": names.get(cid), "users": users, "active_users": active,
            "active_share": round(active / users, 4) if users else None,
            **{f"{f}_per_user": round(t[f] / active, 3) if active else 0.0 for f in BEHAVIOR},
            "purchases_per_cart": round(t["purchases"] / t["add_to_cart"], 4) if t["add_to_cart"] else None,
        })))
    clear_index("behavior_segment")
    if docs:
        bulk_index("behavior_segment", docs)


def push_system_health(replace: bool = True):
    ensure_index("system_health", MAPPING_HEALTH)
    now = datetime.now(tz=timezone.utc).isoformat()
    status, detail = stream_status()
    checks = [("Stream đang chạy", status, detail, None)]
    batches = last_batches()
    for job, label in (("stream_events", "Độ trễ events"),
                       ("stream_orders", "Độ trễ orders")):
        d = batches.get(job)
        if d is None:
            checks.append((label, "⚪ Chưa có số đo", "chạy make stream", None))
            continue
        sec = d["avg_latency_ms"] / 1000
        checks.append((label, latency_status(sec),
                       f"{sec:.0f} giây, ngày {d['recorded_at'][:10]}",
                       round(sec, 1)))
    checks.append(("Kafka tồn đọng", *backlog_status(), None))
    docs = [(i, without_none({"order": i, "check": c, "status": s, "detail": t,
                              "value_sec": v, "checked_at": now}))
            for i, (c, s, t, v) in enumerate(checks, 1)]
    if replace:
        clear_index("system_health")
    bulk_index("system_health", docs, log=replace)


# ── 7. Chất lượng dữ liệu ───────────────────────────────────────────────────
RECONCILE_COUNTS = ["raw_messages", "unique_records", "duplicate_messages", "valid_records",
                    "expected_in_mart", "in_mart", "missing", "extra", "mismatched"]

MAPPING_RECONCILE = {"mappings": {"properties": {
    "topic":    {"type": "keyword"},
    "status":   {"type": "keyword"},
    "built_at": {"type": "date"},
    "sample_fraction": {"type": "float"},
    **{k: {"type": "long"} for k in RECONCILE_COUNTS},
}}}

MAPPING_REJECTIONS = {"mappings": {"properties": {
    "topic":    {"type": "keyword"},
    "reason":   {"type": "keyword"},
    "valid":    {"type": "keyword"},
    "messages": {"type": "long"},
    "records":  {"type": "long"},
}}}


def utc(value) -> str:
    """Timestamp không kèm múi giờ do Spark ghi (container chạy UTC)."""
    return value.replace(tzinfo=timezone.utc).isoformat()


def push_dq_reconciliation():
    ensure_index("dq_reconciliation", MAPPING_RECONCILE)
    cols = ", ".join(RECONCILE_COUNTS)
    rows = pg_query(f"SELECT topic, built_at, sample_fraction, {cols} FROM dq_reconciliation;")
    if not rows:
        print("[to_es] dq_reconciliation trống (chạy make quality), bỏ qua")
        return
    docs = []
    for topic, built, sample, *values in rows:
        counts = dict(zip(RECONCILE_COUNTS, values))
        bad = (counts["missing"] or 0) + (counts["extra"] or 0) + (counts["mismatched"] or 0)
        docs.append((topic, without_none({
            "topic": topic, "built_at": utc(built), "sample_fraction": sample,
            "status": "🟢 Khớp" if bad == 0 else "🔴 Lệch", **counts})))
    clear_index("dq_reconciliation")
    bulk_index("dq_reconciliation", docs)


def push_dq_rejections():
    ensure_index("dq_rejections", MAPPING_REJECTIONS)
    rows = pg_query("SELECT topic, reason, messages, records FROM dq_rejections;")
    if not rows:
        print("[to_es] dq_rejections trống (chạy make quality), bỏ qua")
        return
    clear_index("dq_rejections")
    bulk_index("dq_rejections", [
        (f"{t}_{r}", {"topic": t, "reason": r, "messages": m, "records": n,
                      "valid": "hợp lệ" if r == "Hợp lệ" else "bị loại"})
        for t, r, m, n in rows])


MAPPING_FRESHNESS = {"mappings": {"properties": {
    "order":      {"type": "integer"},
    "item":       {"type": "keyword"},
    "status":     {"type": "keyword"},
    "updated":    {"type": "keyword"},
    "age_hours":  {"type": "float"},
}}}


def freshness_doc(order: int, item: str, when: datetime | None, now: datetime) -> dict:
    """🟢 trong 24 giờ, 🟡 trong 7 ngày (hạn lưu Kafka), 🔴 lâu hơn."""
    if when is None:
        return {"order": order, "item": item, "status": "⚪ Chưa có", "updated": "—"}
    hours = max((now - when).total_seconds() / 3600, 0)
    status = "🟢 Mới" if hours <= 24 else "🟡 Hơn 1 ngày" if hours <= 168 else "🔴 Hơn 7 ngày"
    return {"order": order, "item": item, "status": status,
            "updated": f"{when:%Y-%m-%d %H:%M} UTC", "age_hours": round(hours, 1)}


def push_data_freshness(replace: bool = True):
    ensure_index("data_freshness", MAPPING_FRESHNESS)
    now = datetime.now(tz=timezone.utc)

    def scalar(sql):
        rows = pg_query(sql)
        value = rows[0][0] if rows else None
        return value.replace(tzinfo=timezone.utc) if value else None

    batches = last_batches()

    def batch_time(job):
        return datetime.fromisoformat(batches[job]["recorded_at"]) if job in batches else None

    silhouette = pathlib.Path(os.getenv("DATA_DIR", "/data")) / "perf" / "kmeans_silhouette_1.0.json"
    items = [
        ("Raw events: bản tin mới nhất",
         scalar("SELECT last_kafka_ts FROM dq_reconciliation WHERE topic = 'events';")),
        ("Raw orders: bản tin mới nhất",
         scalar("SELECT last_kafka_ts FROM dq_reconciliation WHERE topic = 'orders';")),
        ("Mart events: micro-batch cuối", batch_time("stream_events")),
        ("Mart orders: micro-batch cuối", batch_time("stream_orders")),
        ("Phân khúc khách hàng (K-means)",
         datetime.fromtimestamp(silhouette.stat().st_mtime, tz=timezone.utc)
         if silhouette.exists() else None),
        ("Tỷ lệ chuyển đổi", scalar("SELECT built_at FROM funnel_coverage;")),
        ("Đối soát chất lượng", scalar("SELECT MIN(built_at) FROM dq_reconciliation;")),
    ]
    if replace:
        clear_index("data_freshness")
    bulk_index("data_freshness",
               [(i, freshness_doc(i, item, when, now)) for i, (item, when) in enumerate(items, 1)],
               log=replace)


# ── Chế độ live ──────────────────────────────────────────────────────────────
def push_new(index: str, docs: list[tuple[str, dict]], sent: dict) -> int:
    """Chỉ gửi document chưa gửi hoặc đã đổi nội dung kể từ vòng trước."""
    new = [(i, d) for i, d in docs if sent.get((index, i)) != d]
    if new:
        bulk_index(index, new, log=False)
        sent.update({(index, i): d for i, d in new})   # chỉ nhớ khi gửi thành công
    return len(new)


def live_round(sent: dict) -> tuple[list[str], list[str]]:
    """Một vòng đẩy chỉ số vận hành. Trả về (số mới theo index, lỗi)."""
    perf_dir = pathlib.Path(os.getenv("DATA_DIR", "/data")) / "perf"
    counts, errors = [], []

    def metrics():
        ensure_index("pipeline_metrics", MAPPING_METRICS)
        n = push_new("pipeline_metrics", read_stream_metrics(perf_dir) or [], sent)
        counts.append(f"{n} micro-batch")

    def progress():
        ensure_index("stream_progress", MAPPING_PROGRESS)
        docs = progress_docs(read_progress() or [])
        counts.append(f"{push_new('stream_progress', docs, sent)} dòng tiến độ")

    # Không xoá trước khi ghi (_id cố định) → dashboard không bị trống giữa hai vòng
    for name, step in [("pipeline_metrics", metrics),
                       ("stream_progress",  progress),
                       ("system_health",    lambda: push_system_health(replace=False)),
                       ("data_freshness",   lambda: push_data_freshness(replace=False))]:
        try:
            step()
        except (ExportError, psycopg2.Error, requests.RequestException, OSError) as e:
            errors.append(f"{name}: {e}")
    return counts, errors


def run_live(interval: float):
    """Lặp đến khi bị dừng. Một vòng lỗi chỉ in ra, vòng sau thử lại."""
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    print(f"[live] Cập nhật mỗi {interval:g} giây. Ctrl+C để dừng.", flush=True)
    sent: dict = {}
    try:
        while True:
            started = time.time()
            counts, errors = live_round(sent)
            print(f"[live {datetime.now(tz=timezone.utc):%H:%M:%S} UTC] mới: {', '.join(counts)} "
                  f"({time.time() - started:.1f}s)", flush=True)
            for e in errors:
                print(f"[ERR] {e}", flush=True)
            time.sleep(max(interval - (time.time() - started), 1))
    except KeyboardInterrupt:
        print("\n[live] Đã dừng.")


# ── Main ─────────────────────────────────────────────────────────────────────
def wait_es(retries=10, delay=5):
    for i in range(retries):
        try:
            r = requests.get(f"{ES_HOST}/_cluster/health", timeout=5)
            if r.status_code == 200:
                status = r.json().get("status", "red")
                if status != "red":   # yellow là bình thường với cụm một node
                    print(f"[to_es] Elasticsearch sẵn sàng (status={status})")
                    return True
        except requests.RequestException:
            pass
        print(f"[to_es] Chờ Elasticsearch... ({i+1}/{retries})")
        time.sleep(delay)
    return False


def main():
    if not wait_es():
        print("[to_es] Elasticsearch không phản hồi. Thoát.")
        sys.exit(1)

    if LIVE_INTERVAL > 0:
        run_live(LIVE_INTERVAL)
        return

    failed = []
    # Mỗi bước độc lập: một bước lỗi không chặn các bước sau
    for name, step in [("pipeline_metrics",  push_pipeline_metrics),
                       ("customer_segments", push_customer_segments),
                       ("segment_features",  push_segment_features),
                       ("customer_profile",  push_customer_profile),
                       ("kmeans_silhouette", push_silhouette),
                       ("sales_daily",       push_sales_daily),
                       ("sales_monthly",     push_sales_monthly),
                       ("kpi_summary",       push_kpi_summary),
                       ("order_items",       push_order_items),
                       ("inventory_items",   push_inventory_items),
                       ("system_health",     push_system_health),
                       ("stream_progress",   push_stream_progress),
                       ("funnel",            push_funnel),
                       ("behavior_monthly",  push_behavior_monthly),
                       ("behavior_segment",  push_behavior_segment),
                       ("dq_reconciliation", push_dq_reconciliation),
                       ("dq_rejections",     push_dq_rejections),
                       ("data_freshness",    push_data_freshness)]:
        print(f"[to_es] Đang đẩy {name} ...")
        try:
            step()
        except (ExportError, psycopg2.Error, requests.RequestException) as e:
            print(f"[ERR] {name}: {e}")
            failed.append(name)

    if failed:
        print(f"[to_es] Lỗi ở: {', '.join(failed)}")
        sys.exit(1)
    print(f"[to_es] Xong ({datetime.now(tz=timezone.utc):%H:%M:%S} UTC). Mở Kibana tại http://localhost:5601")


if __name__ == "__main__":
    main()
