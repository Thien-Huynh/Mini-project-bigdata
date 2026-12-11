"""
make_assets.py: sinh bảng (results/*.tex) và biểu đồ (figures/*.pdf) cho report.tex.

Nguồn: data/raw/*.csv, perf/results.csv, data/perf/*.json(l), PostgreSQL mart,
ảnh chụp dashboard Kibana. Không sửa dữ liệu nào.

Chạy ở thư mục gốc dự án, khi PostgreSQL đang bật (make up):
    python3 reports/make_assets.py
"""

import json
import os
import pathlib
import sys

import matplotlib

matplotlib.use("pgf")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.ticker import FuncFormatter

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "reports"
RAW = ROOT / "data" / "raw"
PERF = ROOT / "data" / "perf"

os.environ.setdefault("POSTGRES_HOST", "localhost")
sys.path.insert(0, str(ROOT / "export"))
import to_es  # noqa: E402  dùng lại cách tính và đặt tên cụm của dashboard

BLUE, ORANGE, MUTED = "#257de0", "#f47230", "#b8bcc2"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
TZ = "Asia/Ho_Chi_Minh"


# ── Định dạng ────────────────────────────────────────────────────────────────
def num(x, d=0):
    """Số cho LaTeX: hàng nghìn cách bằng \\, và dấu thập phân là dấu chấm."""
    return f"{x:,.{d}f}".replace(",", r"\,")


def pct(x, d=1):
    return f"{100 * x:.{d}f}\\%"


def table(name, spec, header, rows, midrules=()):
    lines = [rf"\begin{{tabular}}{{{spec}}}", r"\toprule", " & ".join(header) + r" \\", r"\midrule"]
    for i, row in enumerate(rows):
        if i in midrules:
            lines.append(r"\midrule")
        lines.append(" & ".join(row) + r" \\")
    lines += [r"\bottomrule", r"\end{tabular}%"]
    (OUT / "results" / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"  results/{name}")


def setup_style():
    # Chữ trong biểu đồ do lualatex dựng, nên cùng họ font Latin Modern với báo cáo.
    plt.rcParams.update({
        "pgf.texsystem": "lualatex", "pgf.rcfonts": False,
        "pgf.preamble": r"\usepackage{fontspec}",
        "font.family": "sans-serif", "font.size": 9, "axes.unicode_minus": False,
        "text.color": INK, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
        "axes.edgecolor": MUTED, "axes.linewidth": 0.6, "axes.spines.top": False,
        "axes.spines.right": False, "grid.color": GRID, "grid.linewidth": 0.6,
        "axes.titlesize": 9.5, "axes.titleweight": "bold", "axes.titlelocation": "left",
        "legend.frameon": False, "legend.fontsize": 8.5, "axes.axisbelow": True,
    })


def save(fig, name):
    fig.savefig(OUT / "figures" / name, bbox_inches="tight", metadata={"CreationDate": None})
    plt.close(fig)
    print(f"  figures/{name}")


# ── Dữ liệu ──────────────────────────────────────────────────────────────────
DATASET = [
    ("events", "Hành vi theo phiên", "Streaming"),
    ("orders", "Đơn hàng và trạng thái", "Streaming"),
    ("order_items", "Món hàng trong đơn", "Streaming"),
    ("users", "Khách hàng", "Batch"),
    ("products", "Sản phẩm", "Batch"),
    ("inventory_items", "Tồn kho", "Batch"),
    ("distribution_centers", "Kho phân phối", "Batch"),
]


def dataset_table():
    rows, total_rows, total_mb = [], 0, 0.0
    for name, what, mode in DATASET:
        path = RAW / f"{name}.csv"
        n = sum(len(c) for c in pd.read_csv(path, usecols=[0], chunksize=200_000))
        cols = len(pd.read_csv(path, nrows=0).columns)
        mb = path.stat().st_size / 1024 ** 2
        total_rows, total_mb = total_rows + n, total_mb + mb
        rows.append([rf"\texttt{{\detokenize{{{name}}}}}", what, num(n), num(cols),
                     num(mb, 1) if mb >= 0.05 else "$<$0.1", mode])
    rows.append(["Tổng", "", num(total_rows), "", num(total_mb, 1), ""])
    table("dataset.tex", "llrrrl", ["Bảng", "Nội dung", "Số dòng", "Số cột", "MB", "Chế độ nạp"],
          rows, midrules=(len(DATASET),))


def eda_figure():
    events = pd.read_csv(RAW / "events.csv", usecols=["event_type", "user_id"])
    orders = pd.read_csv(RAW / "orders.csv", usecols=["status", "created_at"])
    created = pd.to_datetime(orders["created_at"], format="mixed", utc=True)
    monthly = created.dt.strftime("%Y-%m").value_counts().sort_index()
    last = created.max()
    if last.day < last.days_in_month:          # tháng cuối chưa đủ ngày thì bỏ
        monthly = monthly.iloc[:-1]

    fig = plt.figure(figsize=(6.4, 4.6), layout="constrained")
    grid = fig.add_gridspec(2, 2, height_ratios=[1.1, 1])
    for ax, series, title in [
        (fig.add_subplot(grid[0, 0]), events["event_type"].value_counts(), "Sự kiện theo loại (nghìn)"),
        (fig.add_subplot(grid[0, 1]), orders["status"].value_counts(), "Đơn theo trạng thái (nghìn)"),
    ]:
        series = series.sort_values()
        ax.barh(series.index, series.values / 1000, color=BLUE, height=0.62)
        for y, v in enumerate(series.values / 1000):
            ax.text(v, y, f" {num(v)}", va="center", fontsize=7.5, color=INK2)
        ax.set_title(title)
        ax.set_xlim(0, series.max() / 1000 * 1.18)
        ax.set_xticks([])
        ax.spines["bottom"].set_visible(False)
        ax.tick_params(length=0)
    ax = fig.add_subplot(grid[1, :])
    ax.plot(pd.to_datetime(monthly.index), monthly.values, color=BLUE, linewidth=1.8)
    ax.set_title("Số đơn theo tháng đặt")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: num(v)))
    ax.set_ylim(0)
    ax.grid(axis="y")
    save(fig, "eda_overview.pdf")
    print(f"    event ẩn danh: {events['user_id'].isna().sum():,}/{len(events):,}; "
          f"đơn từ {created.min():%Y-%m-%d} đến {last:%Y-%m-%d}")


# ── EDA khách hàng (mục 5) ───────────────────────────────────────────────────
def customer_features():
    cols = ["user_id"] + to_es.FEATURES
    rows = to_es.pg_query(f"SELECT {', '.join(cols)} FROM customer_features")
    return pd.DataFrame(rows, columns=cols).astype(float)


def profile_figure():
    """Chân dung khách hàng và doanh thu theo danh mục, tính từ CSV gốc."""
    users = pd.read_csv(RAW / "users.csv", usecols=["age", "country", "traffic_source"])
    items = pd.read_csv(RAW / "order_items.csv", usecols=["product_id", "status", "sale_price"])
    products = pd.read_csv(RAW / "products.csv", usecols=["id", "category"])
    net = items[~items["status"].isin(["Cancelled", "Returned"])]
    category = net.merge(products, left_on="product_id", right_on="id").groupby("category")["sale_price"].sum()
    countries = users["country"].value_counts(normalize=True).head(8)
    sources = users["traffic_source"].value_counts(normalize=True)

    fig, axes = plt.subplots(2, 2, figsize=(6.4, 5.0), layout="constrained")
    ax = axes[0, 0]
    lo, hi = int(users["age"].min()), int(users["age"].max())
    ax.hist(users["age"], bins=[a - 0.5 for a in range(lo, hi + 2)], color=BLUE, edgecolor="white", linewidth=0.4)
    ax.set_title("Số khách theo tuổi (nghìn người)")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: num(v / 1000, 1)))
    ax.grid(axis="y")
    for ax, series, title in [
        (axes[0, 1], countries, "Tám quốc gia nhiều khách hàng nhất"),
        (axes[1, 0], sources, "Kênh đăng ký của khách"),
        (axes[1, 1], (category / category.sum()).nlargest(8), "Tám danh mục doanh thu cao nhất"),
    ]:
        series = series.sort_values()
        labels = [str(i).replace("&", r"\&") for i in series.index]
        ax.barh(labels, series.values, color=BLUE, height=0.65)
        for y, v in enumerate(series.values):
            ax.text(v, y, f" {pct(v)}", va="center", fontsize=7.5, color=INK2)
        ax.set_title(title)
        ax.set_xlim(0, series.max() * 1.25)
        ax.set_xticks([])
        ax.spines["bottom"].set_visible(False)
        ax.tick_params(length=0, labelsize=8)
    save(fig, "customer_profile.pdf")


def feature_distribution_figure(d):
    fig, axes = plt.subplots(2, 4, figsize=(6.4, 3.6), layout="constrained")
    for ax, f in zip(axes.flat, to_es.FEATURES):
        x = d[f]
        if f in ("recency", "monetary"):
            bins = 30
            x = x.clip(upper=500) if f == "monetary" else x
        elif f == "return_rate":
            bins = [i / 10 for i in range(11)]
        else:                                   # đặc trưng đếm: mỗi cột một giá trị, gộp phần đuôi
            top = int(x.quantile(0.99))
            x = x.clip(upper=top)
            bins = [i - 0.5 for i in range(top + 2)]
        ax.hist(x, bins=bins, color=BLUE, edgecolor="white", linewidth=0.4)
        ax.set_title(rf"\texttt{{\detokenize{{{f}}}}}", fontsize=8.5)
        ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v / 1000:.0f}k" if v else "0"))
        ax.tick_params(labelsize=7, length=2)
        ax.grid(axis="y")
    save(fig, "feature_dist.pdf")
    print("    tỷ lệ bằng 0:", (d[to_es.FEATURES] == 0).mean().round(3).to_dict())
    print(f"    recency gán thay thế: {(d['recency'] == d['recency'].max()).mean():.3f}")


def correlation_figure(d):
    corr = d[to_es.FEATURES].corr()
    names = [rf"\texttt{{\detokenize{{{f}}}}}" for f in to_es.FEATURES]
    cmap = LinearSegmentedColormap.from_list("bd", [ORANGE, "#f0efec", BLUE])
    fig, ax = plt.subplots(figsize=(5.0, 3.9), layout="constrained")
    for i, row in enumerate(corr.to_numpy()):
        for j, v in enumerate(row):
            ax.add_patch(plt.Rectangle((j, i), 1, 1, facecolor=cmap((v + 1) / 2), edgecolor="white", linewidth=1.5))
            ax.text(j + 0.5, i + 0.5, f"{v:.2f}", ha="center", va="center", fontsize=7.5,
                    color="white" if abs(v) > 0.65 else INK)
    n = len(names)
    ax.set_xlim(0, n)
    ax.set_ylim(n, 0)
    ax.set_xticks([i + 0.5 for i in range(n)], names, rotation=40, ha="right", fontsize=7.5)
    ax.set_yticks([i + 0.5 for i in range(n)], names, fontsize=7.5)
    ax.tick_params(length=0)
    for side in ax.spines.values():
        side.set_visible(False)
    save(fig, "feature_corr.pdf")
    print(f"    views == 2 x add_to_cart: {(d['views'] == 2 * d['add_to_cart']).mean():.3f}")


def concentration_figure(d):
    money = d["monetary"].sort_values(ascending=False).to_numpy()
    share = money.cumsum() / money.sum()
    x = [(i + 1) / len(share) for i in range(len(share))]
    fig, ax = plt.subplots(figsize=(4.4, 2.8), layout="constrained")
    ax.plot(x, share, color=BLUE, linewidth=2)
    ax.plot([0, 1], [0, 1], color=INK2, linewidth=0.9, linestyle=(0, (4, 3)))
    ax.text(0.62, 0.55, "phân bố đều", fontsize=7.5, color=INK2, rotation=30)
    for p in (0.1, 0.2, 0.5):
        v = share[int(p * len(share)) - 1]
        ax.plot(p, v, "o", color=BLUE, markersize=6)
        ax.annotate(f"{pct(p, 0)} khách: {pct(v)}", (p, v), xytext=(8, -9), textcoords="offset points",
                    fontsize=8)
    percent = FuncFormatter(lambda v, _: f"{100 * v:.0f}\\%")
    ax.xaxis.set_major_formatter(percent)
    ax.yaxis.set_major_formatter(percent)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1.05)
    ax.set_xlabel("Khách, xếp từ chi tiêu cao nhất")
    ax.set_ylabel("Doanh thu thuần cộng dồn")
    ax.grid(axis="y")
    save(fig, "revenue_concentration.pdf")


def segment_share_figure():
    stats = sorted(to_es.segment_stats(), key=lambda c: c["count"])
    y = range(len(stats))
    fig, ax = plt.subplots(figsize=(6.0, 3.1), layout="constrained")
    for offset, key, color, label in ((0.19, "customer_share", BLUE, "Tỷ lệ khách"),
                                      (-0.19, "revenue_share", ORANGE, "Tỷ lệ doanh thu thuần")):
        ax.barh([i + offset for i in y], [c[key] for c in stats], height=0.36, color=color, label=label)
        for i, c in zip(y, stats):
            ax.text(c[key], i + offset, f" {pct(c[key])}", va="center", fontsize=7.5, color=INK2)
    ax.set_yticks(list(y), [c["segment_name"] for c in stats])
    ax.set_xlim(0, 0.5)
    ax.set_xticks([])
    ax.spines["bottom"].set_visible(False)
    ax.tick_params(length=0)
    ax.legend(loc="lower right")
    save(fig, "segment_share.pdf")


# ── Phân khúc ────────────────────────────────────────────────────────────────
FEATURE_VI = {
    "recency": ("Số ngày từ đơn cuối", 0), "frequency": ("Số đơn", 2),
    "monetary": ("Doanh thu thuần mỗi khách", 1), "return_rate": ("Tỷ lệ trả hàng", None),
    "sessions": ("Số phiên", 1), "views": ("Số lượt xem", 1),
    "add_to_cart": ("Số lần thêm giỏ", 1), "purchases": ("Số sự kiện mua", 2),
}


def segment_tables():
    stats = sorted(to_es.segment_stats(), key=lambda c: -c["count"])
    table("segments.tex", "lrrrrrr",
          ["Nhóm", "Số khách", "Khách", "Doanh thu", "Chi tiêu TB", "Số đơn TB", "Tỷ lệ trả"],
          [[c["segment_name"], num(c["count"]), pct(c["customer_share"]), pct(c["revenue_share"]),
            num(c["avg_monetary"], 1), num(c["avg_frequency"], 2), pct(c["avg_return_rate"])]
           for c in stats])

    def head(name):
        words = name.split()
        if len(words) < 3:
            return name
        mid = (len(words) + 1) // 2
        return rf"\shortstack[r]{{{' '.join(words[:mid])}\\{' '.join(words[mid:])}}}"

    rows = []
    for f in to_es.FEATURES:
        label, digits = FEATURE_VI[f]
        rows.append([label] + [pct(c[f"avg_{f}"]) if digits is None else num(c[f"avg_{f}"], digits)
                               for c in stats])
    table("clusters.tex", "l" + "r" * len(stats),
          ["Đặc trưng"] + [head(c["segment_name"]) for c in stats], rows)


def silhouette_figure():
    res = json.loads((PERF / "kmeans_silhouette_1.0.json").read_text())
    ks = [r["k"] for r in res["results"]]
    vals = [r["silhouette"] for r in res["results"]]
    fig, ax = plt.subplots(figsize=(4.2, 2.5))
    ax.bar(ks, vals, width=0.62, color=[BLUE if k == res["best_k"] else MUTED for k in ks])
    for k, v in zip(ks, vals):
        ax.text(k, v + 0.01, f"{v:.3f}", ha="center", va="bottom", fontsize=8,
                fontweight="bold" if k == res["best_k"] else "normal")
    ax.set_xlabel("Số cụm k")
    ax.set_ylabel("Silhouette")
    ax.set_ylim(0, 0.72)
    ax.grid(axis="y")
    ax.tick_params(axis="x", length=0)
    save(fig, "silhouette.pdf")


# ── Độ ổn định phân cụm ──────────────────────────────────────────────────────
def reconciliation_table():
    fields = ["raw_messages", "duplicate_messages", "unique_records", "valid_records",
              "expected_in_mart", "in_mart", "missing", "extra", "mismatched"]
    data = {r[0]: dict(zip(fields, r[1:])) for r in to_es.pg_query(
        f"SELECT topic, {', '.join(fields)} FROM dq_reconciliation")}
    anon = dict(to_es.pg_query(
        "SELECT topic, SUM(records) FROM dq_rejections WHERE reason <> 'Hợp lệ' GROUP BY topic"))
    labels = ["Bản tin trong tầng raw", "Bản tin trùng", "Bản ghi duy nhất", "Bản ghi hợp lệ",
              "Phải có trong mart (theo mẫu)", "Đang có trong mart", "Thiếu", "Thừa", "Lệch nội dung"]

    def cell(v):
        return "--" if v is None else num(v)

    rows = [[label, cell(data["events"][f]), cell(data["orders"][f])] for label, f in zip(labels, fields)]
    rows.insert(3, ["Bị loại vì khách ẩn danh", cell(anon.get("events", 0)), cell(anon.get("orders", 0))])
    table("reconciliation.tex", "lrr", ["Chỉ tiêu", "events", "orders"], rows, midrules=(7,))


# ── Phễu ─────────────────────────────────────────────────────────────────────
def funnel_report_table():
    rows = to_es.pg_query(
        "SELECT visitor, SUM(sessions), SUM(view_sessions), SUM(cart_sessions), SUM(purchase_sessions) "
        "FROM funnel_sessions GROUP BY visitor ORDER BY visitor")
    data = [(v, [int(x) for x in rest]) for v, *rest in rows]
    data.append(("Tổng", [sum(col) for col in zip(*(d for _, d in data))]))
    table("funnel.tex", "lrrrrr",
          ["Loại phiên", "Số phiên", "Có xem", "Có thêm giỏ", "Có mua", "Tỷ lệ chuyển đổi"],
          [[name, num(n), num(view), num(cart), num(buy), pct(buy / n)]
           for name, (n, view, cart, buy) in data], midrules=(len(data) - 1,))


# ── Hiệu năng ────────────────────────────────────────────────────────────────
def latest_runs():
    """Mỗi nhóm đo chỉ lấy lần chạy mới nhất, giống dashboard."""
    r = pd.read_csv(ROOT / "perf" / "results.csv")
    return {g: d[d["run_id"] == d["run_id"].max()] for g, d in r.groupby("group")}


def mean_range(s, d=1):
    return f"{num(s.mean(), d)} ({num(s.min(), d)}--{num(s.max(), d)})"


def perf_tables(runs):
    rows = []
    for rate, d in runs["stream"].groupby("rate_rps"):
        rows.append([num(rate), num(d["offered_rps"].mean()), num(d["throughput_rps"].mean()),
                     num(d["avg_latency_ms"].mean() / 1000, 1)])
    table("stream.tex", "rrrr",
          ["Tốc độ đặt mỗi topic", "Tải thật (2 topic)", "Xử lý được", "Độ trễ TB (giây)"], rows)

    rows = []
    for frac, d in runs["batch"].groupby("fraction"):
        k = runs["kmeans"]
        rows.append([pct(frac, 0), mean_range(d["duration_sec"]),
                     mean_range(k[k["fraction"] == frac]["duration_sec"])])
    table("batch_kmeans.tex", "rrr",
          ["Tỷ lệ dữ liệu", "Batch (giây)", "K-means (giây)"], rows)

    def compare(label, d):
        t = d.groupby("num_workers")["duration_sec"]
        mean = t.mean()
        return [label, num(len(d) // 2), num(mean[1], 1), num(mean[2], 1), num(mean[1] / mean[2], 2)]

    rows = [compare("Job batch", runs["worker_compare"]),
            compare("Job batch, ghim CPU", runs["worker_compare_pinned"])]
    for mb, d in runs["size_scale"].groupby("data_mb"):
        rows.append(compare(f"Đếm sự kiện, {size_label(mb)}", d))
    table("scaling.tex", "lrrrr",
          ["Phép đo", "Số lần", "1 worker (giây)", "2 worker (giây)", "Speedup"], rows, midrules=(2,))


def size_label(mb):
    return f"{mb:.0f} MB" if mb < 1000 else f"{mb / 1000:.1f} GB"


def trials_table(runs):
    rows, mids = [], []

    def add(label, series, d=1, scale=1):
        s = series / scale
        rows.append([label, "; ".join(num(v, d) for v in s), num(s.mean(), d)])

    for rate, d in runs["stream"].groupby("rate_rps"):
        add(f"Stream {num(rate)}/s: xử lý được (bản ghi/s)", d["throughput_rps"], 0)
        add(f"Stream {num(rate)}/s: độ trễ (s)", d["avg_latency_ms"], 1, 1000)
    mids.append(len(rows))
    for group, name in (("batch", "Batch"), ("kmeans", "K-means")):
        for frac, d in runs[group].groupby("fraction"):
            add(f"{name} {pct(frac, 0)} (s)", d["duration_sec"])
    mids.append(len(rows))
    for group, name in (("worker_compare", "Job batch"), ("worker_compare_pinned", "Job batch ghim CPU")):
        for w, d in runs[group].groupby("num_workers"):
            add(f"{name}, {w} worker (s)", d["duration_sec"])
    mids.append(len(rows))
    for (mb, w), d in runs["size_scale"].groupby(["data_mb", "num_workers"]):
        add(f"{size_label(mb)}, {w} worker (s)", d["duration_sec"])
    table("trials.tex", "llr", ["Phép đo", "Từng lần", "Trung bình"], rows, midrules=tuple(mids))


def speedup_figure(runs):
    t = runs["size_scale"].groupby(["data_mb", "num_workers"])["duration_sec"].mean().unstack()
    labels = [size_label(mb) for mb in t.index]
    x = range(len(t))
    fig, (a, b) = plt.subplots(1, 2, figsize=(6.4, 2.7), layout="constrained",
                               gridspec_kw={"width_ratios": [1.35, 1]})
    for offset, w, color in ((-0.19, 1, BLUE), (0.19, 2, ORANGE)):
        a.bar([i + offset for i in x], t[w], width=0.36, color=color, label=f"{w} worker")
        for i, v in zip(x, t[w]):
            a.text(i + offset, v + 0.8, f"{v:.1f}", ha="center", va="bottom", fontsize=7.5)
    a.set_title("Thời gian chạy (giây)")
    a.set_ylim(0, t.to_numpy().max() * 1.18)
    a.legend(loc="upper left")
    s = t[1] / t[2]
    b.plot(list(x), s, color=BLUE, linewidth=2, marker="o", markersize=7)
    for i, v in zip(x, s):
        b.annotate(f"{v:.2f}", (i, v), xytext=(0, 8), textcoords="offset points", ha="center", fontsize=8)
    b.axhline(1, color=INK2, linewidth=0.9, linestyle=(0, (4, 3)))
    b.text(len(t) - 0.65, 0.985, "bằng nhau", ha="right", va="top", fontsize=7.5, color=INK2)
    b.set_title("Speedup (1 worker / 2 worker)")
    b.set_ylim(0.6, 1.6)
    b.set_xlim(-0.35, len(t) - 0.65)
    for ax in (a, b):
        ax.set_xticks(list(x), labels)
        ax.grid(axis="y")
        ax.tick_params(axis="x", length=0)
    save(fig, "speedup.pdf")


def read_jsonl(path):
    out = []
    for line in path.read_text().splitlines():
        try:
            out.append(json.loads(line))
        except ValueError:
            pass
    return pd.DataFrame(out)


def local_time(col):
    return pd.to_datetime(col, utc=True, format="ISO8601").dt.tz_convert(TZ).dt.tz_localize(None)


def broken_line(series, gap="150s"):
    """Chèn NaN vào khoảng không có số đo để đường không nối qua lúc stream dừng."""
    holes = series.index[series.index.to_series().diff() > pd.Timedelta(gap)]
    if len(holes):
        series = pd.concat([series, pd.Series(float("nan"), index=holes - pd.Timedelta("1s"))]).sort_index()
    return series


def backlog_figure(start="2026-12-05 09:53", end="2026-12-05 10:25"):
    """Thí nghiệm quá tải rồi giảm tải (05/12, giờ địa phương), cùng số liệu với slide Vận hành.

    Bắt đầu từ 09:53, sau khi nhánh raw đã đọc bù xong dữ liệu cũ trong Kafka.
    """
    def window(df):
        df = df.assign(t=local_time(df["recorded_at"]))
        return df[(df["t"] >= start) & (df["t"] < end)]

    p = window(read_jsonl(PERF / "stream_progress.jsonl")).dropna(subset=["backlog"])
    m = window(read_jsonl(PERF / "stream_metrics.jsonl")).dropna(subset=["avg_latency_ms"])
    m = m[m["job"] == "stream_events"]

    fig, (a, b) = plt.subplots(2, 1, figsize=(6.4, 3.9), sharex=True, layout="constrained")
    for job, label, color in (("events", "Nhánh mart", BLUE), ("raw_events", "Nhánh raw", ORANGE)):
        d = p[p["job"] == job]
        peak = d.groupby(d["t"].dt.floor("min"))["backlog"].max()
        a.plot(broken_line(peak) / 1e6, color=color, linewidth=1.8, label=label)
    a.set_title("Kafka tồn đọng, topic events (triệu bản ghi)")
    # Ứng dụng khởi động lại (batch_id đếm lại từ 0): tồn đọng về 0 vì bị bỏ qua, không phải đã xử lý.
    mart = p[p["job"] == "events"].sort_values("t")
    restarts = mart["t"][mart["batch_id"].diff() < 0]
    a.set_ylim(0)
    a.legend(loc="upper right")
    latency = m.groupby(m["t"].dt.floor("min"))["avg_latency_ms"].mean() / 1000
    b.plot(broken_line(latency), color=BLUE, linewidth=1.8, marker="o", markersize=3.5)
    b.axhline(to_es.LATENCY_BAD_SEC, color=INK2, linewidth=0.9, linestyle=(0, (4, 3)))
    b.text(0.995, to_es.LATENCY_BAD_SEC + 4, f"ngưỡng {to_es.LATENCY_BAD_SEC} giây",
           transform=b.get_yaxis_transform(), ha="right", va="bottom", fontsize=7.5, color=INK2)
    b.set_title("Độ trễ trung bình của nhánh mart, topic events (giây)")
    b.set_ylim(0)
    b.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    for ax in (a, b):
        ax.grid(axis="y")
        for t in restarts:
            ax.axvline(t, color=INK2, linewidth=0.9, linestyle=(0, (1, 2)))
    for t in restarts:
        a.annotate("khởi động lại", (t, a.get_ylim()[1]), xytext=(3, -2), textcoords="offset points",
                   ha="left", va="top", fontsize=7.5, color=INK2)
    save(fig, "backlog.pdf")


def dashboard_image():
    """Chụp phần đầu trang Tổng quan trên Kibana (cần Kibana đang chạy và Playwright)."""
    from playwright.sync_api import sync_playwright
    url = os.getenv("KIBANA_HOST", "http://localhost:5601") + "/app/dashboards#/view/thelook-overview"
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="chrome")
        page = browser.new_page(viewport={"width": 1600, "height": 1000}, device_scale_factor=2)
        page.goto(url)
        page.wait_for_selector(".lnsExpressionRenderer", timeout=60_000)
        page.wait_for_timeout(8_000)   # chờ mọi biểu đồ vẽ xong
        page.add_style_tag(content=".euiGlobalToastList { display: none !important; }")   # ẩn thông báo
        # Lấy từ thanh điều hướng đến hết biểu đồ so cùng kỳ (3 hàng panel đầu)
        top = page.locator(".react-grid-item").first.bounding_box()["y"]
        yoy = page.locator(".react-grid-item").nth(8).bounding_box()
        page.screenshot(path=str(OUT / "figures" / "dashboard_overview.png"),
                        clip={"x": 0, "y": top, "width": 1600, "height": yoy["y"] + yoy["height"] - top})
        browser.close()
    print("  figures/dashboard_overview.png")


def main():
    (OUT / "results").mkdir(exist_ok=True)
    (OUT / "figures").mkdir(exist_ok=True)
    setup_style()
    runs = latest_runs()
    dataset_table()
    eda_figure()
    profile_figure()
    features = customer_features()
    feature_distribution_figure(features)
    correlation_figure(features)
    concentration_figure(features)
    segment_share_figure()
    segment_tables()
    silhouette_figure()
    reconciliation_table()
    funnel_report_table()
    perf_tables(runs)
    trials_table(runs)
    speedup_figure(runs)
    backlog_figure()
    dashboard_image()


if __name__ == "__main__":
    main()
