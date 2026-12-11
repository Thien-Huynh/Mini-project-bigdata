"""
build_dashboard.py — Tạo data view, biểu đồ Lens và các trang dashboard Kibana qua API.

Tám trang, nối với nhau bằng thanh điều hướng ở đầu mỗi trang. Mỗi trang trả lời một
câu hỏi, cùng một bố cục: điều hướng → ô lọc → thẻ số → biểu đồ chính → chi tiết.
  thelook-overview  tổng quan: thẻ số so cùng kỳ, doanh thu năm nay / năm trước
  thelook-business  kinh doanh: danh mục, thương hiệu, quốc gia, tỷ lệ trả
  thelook-inventory kho hàng: vốn tồn, tỷ lệ bán, lãi gộp, tuổi tồn kho theo kho
  thelook-segments  khách hàng: các nhóm K-means, chân dung, gợi ý hành động
  thelook-behavior  hành vi và tỷ lệ chuyển đổi: phiên → xem → giỏ → mua
  thelook-ops       vận hành pipeline: đèn trạng thái, đồng hồ độ trễ, tồn đọng
  thelook-quality   chất lượng dữ liệu: đối soát raw với mart
  thelook-perf      hiệu năng và mở rộng

Tương tác: ô lọc ở đầu trang, bấm vào biểu đồ để lọc, và drilldown sang trang khác
(bấm vào biểu đồ rồi chọn "Xem ..." ).

Chạy lại được nhiều lần (ghi đè theo id cố định):
  python export/build_dashboard.py
  KIBANA_HOST=http://localhost:5601 python export/build_dashboard.py
"""

import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from functools import partial

import requests

KIBANA = os.getenv("KIBANA_HOST", "http://localhost:5601")
ES = os.getenv("ES_URL", "http://localhost:9200")   # chỉ để lấy khoảng 12 tháng gần nhất
HEADERS = {"kbn-xsrf": "true", "Content-Type": "application/json"}

DV_METRICS = "dv-pipeline-metrics"
DV_SEGMENTS = "dv-customer-segments"
DV_FEATURES = "dv-segment-features"
DV_PROFILE = "dv-customer-profile"
DV_SILHOUETTE = "dv-kmeans-silhouette"
DV_ITEMS = "dv-order-items"
DV_HEALTH = "dv-system-health"
DV_PROGRESS = "dv-stream-progress"
DV_FUNNEL = "dv-funnel"
DV_BEHAVIOR = "dv-behavior-monthly"
DV_BEHAVIOR_SEG = "dv-behavior-segment"
DV_RECONCILE = "dv-dq-reconciliation"
DV_REJECT = "dv-dq-rejections"
DV_FRESH = "dv-data-freshness"
DV_INVENTORY = "dv-inventory-items"

DATA_VIEWS = [
    (DV_METRICS, "pipeline_metrics", "Pipeline Metrics", "recorded_at"),
    (DV_SEGMENTS, "customer_segments", "Customer Segments", None),
    (DV_FEATURES, "segment_features", "Segment Features", None),
    (DV_PROFILE, "customer_profile", "Customer Profile", None),
    (DV_SILHOUETTE, "kmeans_silhouette", "KMeans Silhouette", None),
    (DV_ITEMS, "order_items", "Order Items", "created_at"),
    (DV_HEALTH, "system_health", "System Health", None),
    (DV_PROGRESS, "stream_progress", "Stream Progress", "recorded_at"),
    (DV_FUNNEL, "funnel", "Funnel", "month"),
    (DV_BEHAVIOR, "behavior_monthly", "Behavior Monthly", "month"),
    (DV_BEHAVIOR_SEG, "behavior_segment", "Behavior Segment", None),
    (DV_RECONCILE, "dq_reconciliation", "DQ Reconciliation", None),
    (DV_REJECT, "dq_rejections", "DQ Rejections", None),
    (DV_FRESH, "data_freshness", "Data Freshness", None),
    (DV_INVENTORY, "inventory_items", "Inventory Items", "created_at"),
]

OVERVIEW_ID = "thelook-overview"
BUSINESS_ID = "thelook-business"
SEGMENTS_ID = "thelook-segments"
BEHAVIOR_ID = "thelook-behavior"
OPS_ID = "thelook-ops"
QUALITY_ID = "thelook-quality"
PERF_ID = "thelook-perf"
INVENTORY_ID = "thelook-inventory"

PAGES = [(OVERVIEW_ID, "Tổng quan"), (BUSINESS_ID, "Kinh doanh"), (INVENTORY_ID, "Kho hàng"),
         (SEGMENTS_ID, "Khách hàng"), (BEHAVIOR_ID, "Hành vi và tỷ lệ chuyển đổi"), (OPS_ID, "Vận hành"),
         (QUALITY_ID, "Chất lượng dữ liệu"), (PERF_ID, "Hiệu năng")]

# Id biểu đồ do file này sinh ra (kể cả bản cũ) đều bắt đầu bằng một trong các tiền tố này
LENS_PREFIXES = ("viz-", "ov-", "biz-", "inv-", "seg-", "beh-", "dq-", "ops-", "perf-")
LEGACY_DASHBOARDS = ("thelook-topic6",)

GREEN, YELLOW, RED, BLUE, PURPLE, GREY = "#209280", "#d6bf57", "#cc5642", "#257de0", "#7b61c9", "#98a2b3"

# Bảng màu phân loại, dùng theo đúng thứ tự (đã chạy validate_palette.js: đạt cả kiểm tra mù màu)
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
# Mỗi nhóm khách một màu cố định ở mọi trang, xếp theo chi tiêu giảm dần
SEGMENTS = ["VIP", "Mua đều", "Xem nhiều, ít đơn", "Phổ thông", "Hay trả hàng", "Chưa mua / ít hoạt động"]
SEGMENT_COLORS = dict(zip(SEGMENTS, SERIES))
# Thang một màu nhạt → đậm cho biến có thứ bậc (tuổi tồn kho: càng lâu càng đậm)
RAMP = ["#b6d5f8", "#6aabf1", "#2370cd", "#0e3d7e"]
WHITE = "#ffffff"                                # nền thẻ số không mang trạng thái
# Nền nhạt cho thẻ số, cùng sắc với SERIES: xanh dương, cam, xanh lá, vàng, hồng
TINTS = ["#e3eefc", "#fde8dc", "#d9f3ea", "#fcf0cf", "#fbe3ee"]
GOOD_BG, WARN_BG, BAD_BG = "#cfe8e3", "#f5ecc4", "#f0b9ac"   # nền thẻ số có ngưỡng

# Khoảng thời gian của dữ liệu TheLook, để biểu đồ tháng không thừa các năm trống.
# Dừng ở 12/2023: tháng 01/2024 chỉ có vài ngày, vẽ vào sẽ thành một cú lao dốc giả.
# Mốc cuối là trưa 31/12 (UTC): ở múi giờ từ UTC-12 đến UTC+11 vẫn là ngày 31/12, nên biểu đồ
# không mọc thêm một cột 01/2024 chỉ vài giờ (Kibana chia tháng theo giờ của trình duyệt).
DATA_RANGE = ("2019-01-01T00:00:00.000Z", "2023-12-31T12:00:00.000Z")


def recent_year() -> tuple[str, str]:
    """12 tháng tính đến ngày có đơn mới nhất (theo kpi_summary của to_es.py)."""
    start, end = "2023-01-22", "2024-01-21"
    try:
        hit = requests.get(f"{ES}/kpi_summary/_search", timeout=5).json()["hits"]["hits"][0]["_source"]
        start, end = hit["period_start"], hit["period_end"]
        date.fromisoformat(start), date.fromisoformat(end)
    except (requests.RequestException, KeyError, IndexError, ValueError):
        print(f"[dashboard] không đọc được kpi_summary, dùng khoảng {start} → {end}")
    return f"{start}T00:00:00.000Z", f"{end}T23:59:59.000Z"


# ── Data views ───────────────────────────────────────────────────────────────
def create_data_view(dv_id, title, name, time_field=None):
    body = {"data_view": {"id": dv_id, "title": title, "name": name}, "override": True}
    if time_field:
        body["data_view"]["timeFieldName"] = time_field
    r = requests.post(f"{KIBANA}/api/data_views/data_view", headers=HEADERS, json=body, timeout=30)
    if r.status_code != 200:
        sys.exit(f"[ERR] data view {name}: {r.status_code} {r.text[:300]}")
    print(f"[data view] {name}")


# ── Cột Lens ─────────────────────────────────────────────────────────────────
def terms(field, label, numeric=False, size=20):
    return {
        "label": label, "dataType": "number" if numeric else "string",
        "operationType": "terms", "scale": "ordinal", "sourceField": field, "isBucketed": True,
        "params": {"size": size, "orderBy": {"type": "alphabetical", "fallback": False},
                   "orderDirection": "asc", "otherBucket": False, "missingBucket": False},
    }


def ranked(field, label, size=10, by="y", direction="desc"):
    """Cột chia nhóm lấy `size` giá trị lớn nhất (hoặc nhỏ nhất) theo cột số `by`."""
    col = terms(field, label, size=size)
    col["params"].update(orderBy={"type": "column", "columnId": by}, orderDirection=direction)
    return col


def most_common(field, label, size=10):
    """Cột chia nhóm lấy `size` giá trị có nhiều dòng nhất (không phụ thuộc cột số nào)."""
    col = terms(field, label, size=size)
    col["params"].update(orderBy={"type": "custom"}, orderDirection="desc",
                         orderAgg={**count(), "customLabel": True})
    return col


def date_histogram(field, label, interval="auto", empty=True):
    return {
        "label": label, "dataType": "date", "operationType": "date_histogram",
        "sourceField": field, "isBucketed": True, "scale": "interval",
        "params": {"interval": interval, "includeEmptyIntervals": empty},
    }


def metric(op, field, label, pattern="0,0", kql=None, shift=None):
    col = {"label": label, "dataType": "number", "operationType": op,
           "sourceField": field, "isBucketed": False, "scale": "ratio",
           "params": {"format": {"id": "custom", "params": {"decimals": 0, "pattern": pattern}}}}
    if op == "sum":
        col["params"]["emptyAsNull"] = False
    if kql:
        col["filter"] = {"query": kql, "language": "kuery"}
    if shift:
        col["timeShift"] = shift
    return col


def count(label="Số lượng", kql=None):
    return metric("count", "___records___", label, kql=kql)


def last_value(field, label, time_field, pattern="0,0", kql=None):
    col = metric("last_value", field, label, pattern, kql=kql or f"{field}: *")
    col["params"]["sortField"] = time_field
    return col


def static(value, label=""):
    return {"label": label or str(value), "dataType": "number", "operationType": "static_value",
            "isBucketed": False, "isStaticValue": True, "scale": "ratio",
            "params": {"value": str(value)}, "references": []}


class Ratio:
    """Công thức a / b (change=True: a / b - 1). a, b là cột số của Lens."""

    def __init__(self, a, b, label, pattern="0.0%", change=False):
        self.a, self.b, self.label, self.pattern, self.change = a, b, label, pattern, change

    def columns(self, cid):
        """Lens lưu công thức thành: các cột nguồn → cột math → cột formula."""
        def text(c):
            args = [] if c["sourceField"] == "___records___" else [c["sourceField"]]
            if "filter" in c:
                args.append("kql='%s'" % c["filter"]["query"].replace("'", "\\'"))
            if "timeShift" in c:
                args.append(f"shift='{c['timeShift']}'")
            return f"{c['operationType']}({', '.join(args)})"

        formula = f"{text(self.a)} / {text(self.b)}" + (" - 1" if self.change else "")
        ids = [f"{cid}X0", f"{cid}X1", f"{cid}X2"]
        ast = {"type": "function", "name": "divide", "args": ids[:2]}
        if self.change:
            ast = {"type": "function", "name": "subtract", "args": [ast, 1]}
        base = {"dataType": "number", "isBucketed": False, "scale": "ratio"}
        return {
            ids[0]: {**self.a, "label": f"{cid} a"},
            ids[1]: {**self.b, "label": f"{cid} b"},
            ids[2]: {**base, "label": f"{cid} math", "operationType": "math",
                     "params": {"tinymathAst": ast}, "references": ids[:2]},
            cid: {**base, "label": self.label, "operationType": "formula",
                  "params": {"formula": formula, "isFormulaBroken": False,
                             "format": {"id": "custom",
                                        "params": {"decimals": 1, "pattern": self.pattern}}},
                  "references": [ids[2]]},
        }


# ── Khung đối tượng Lens ─────────────────────────────────────────────────────
def lens(title, vis_type, visualization, layers, query=""):
    """layers: {layer_id: (data_view, {column_id: cột hoặc Ratio}, tuỳ chọn thêm)}."""
    datasource, refs = {}, []
    for layer_id, spec in layers.items():
        dv_id, columns = spec[0], spec[1]
        flat = {}
        for cid, col in columns.items():
            flat.update(col.columns(cid) if isinstance(col, Ratio) else {cid: col})
        # customLabel: hiện đúng nhãn tiếng Việt thay vì "Average of ..." / "Top 20 values of ..."
        flat = {k: {**c, "customLabel": True} for k, c in flat.items()}
        # Lens yêu cầu mọi cột chia nhóm đứng trước cột số trong columnOrder
        order = sorted(flat, key=lambda k: not flat[k]["isBucketed"])
        datasource[layer_id] = {"columns": flat, "columnOrder": order, "incompleteColumns": {},
                                **(spec[2] if len(spec) > 2 else {})}
        refs.append({"type": "index-pattern", "id": dv_id,
                     "name": f"indexpattern-datasource-layer-{layer_id}"})
    return {"type": "lens", "references": refs, "attributes": {
        "title": title, "visualizationType": vis_type,
        "state": {"visualization": visualization,
                  "query": {"query": query, "language": "kuery"}, "filters": [],
                  "datasourceStates": {"formBased": {"layers": datasource}}},
    }}


def ignore_filters(obj):
    """Biểu đồ đọc index không có field của ô lọc: không áp bộ lọc chung của trang."""
    for layer in obj["attributes"]["state"]["datasourceStates"]["formBased"]["layers"].values():
        layer["ignoreGlobalFilters"] = True
    return obj


def xy(title, dv_id, series, x_col, y_cols, split_col=None, query="", colors=None,
       legend="right", values=False, y_title=None):
    if isinstance(y_cols, tuple):          # kết quả của split(): (cột số, màu)
        y_cols, colors = y_cols
    columns = {"x": x_col, **y_cols}
    layer = {"layerId": "l1", "layerType": "data", "seriesType": series,
             "xAccessor": "x", "accessors": list(y_cols)}
    if split_col:
        columns["s"] = split_col
        layer["splitAccessor"] = "s"
    if colors:
        layer["yConfig"] = [{"forAccessor": k, "color": c} for k, c in colors.items()]
    vis = {"legend": {"isVisible": legend is not None, "position": legend or "right"},
           "valueLabels": "show" if values else "hide", "preferredSeriesType": series,
           "fittingFunction": "Linear", "layers": [layer],
           # Ghi tiêu đề trục x tường minh, nếu không Lens tự thêm " per month"
           "xTitle": x_col["label"]}
    if y_title is not None:
        vis["yTitle"] = y_title
    return lens(title, "lnsXY", vis, {"l1": (dv_id, columns)}, query)


def split(field, values, make, labels=None, colors=None):
    """
    Thay cho split_col khi màu phải cố định theo giá trị: mỗi giá trị một cột số có
    bộ lọc riêng. Trả về (y_cols, colors) để truyền vào xy().
    make(label, kql) tạo cột số; labels: tên hiện trên chú thích (mặc định là giá trị).
    """
    labels = labels or values
    colors = colors or SERIES
    y_cols, color_map = {}, {}
    for i, (value, label, color) in enumerate(zip(values, labels, colors)):
        kql = f'{field}: "{value}"' if isinstance(value, str) else f"{field}: {value}"
        y_cols[f"y{i}"] = make(label, kql)
        color_map[f"y{i}"] = color
    return y_cols, color_map


def by_segment(make):
    """Một cột số cho mỗi nhóm khách, màu theo SEGMENT_COLORS."""
    return split("segment_name", SEGMENTS, make)


def with_thresholds(obj, dv_id, lines, fill=False):
    """Thêm đường ngưỡng nằm ngang [(giá trị, nhãn, màu)]; fill=True tô vùng phía trên."""
    state = obj["attributes"]["state"]
    columns, y_config = {}, []
    for i, (value, label, color) in enumerate(lines):
        columns[f"t{i}"] = {**static(value, label), "customLabel": True}
        y_config.append({"forAccessor": f"t{i}", "color": color, "axisMode": "left",
                         "textVisibility": True, "lineStyle": "dashed",
                         **({"fill": "above"} if fill else {})})
    state["datasourceStates"]["formBased"]["layers"]["ref"] = {
        "columns": columns, "columnOrder": list(columns), "incompleteColumns": {}}
    state["visualization"]["layers"].append(
        {"layerId": "ref", "layerType": "referenceLine", "accessors": list(columns), "yConfig": y_config})
    obj["references"].append(
        {"type": "index-pattern", "id": dv_id, "name": "indexpattern-datasource-layer-ref"})
    return obj


def pie(title, dv_id, groups, y_col, shape="donut", query=""):
    columns = {f"g{i}": g for i, g in enumerate(groups)}
    vis = {"shape": shape, "layers": [{
        "layerId": "l1", "layerType": "data", "primaryGroups": list(columns), "metrics": ["y"],
        "numberDisplay": "percent", "categoryDisplay": "default", "legendDisplay": "default",
        "nestedLegend": len(groups) > 1,
    }]}
    return lens(title, "lnsPie", vis, {"l1": (dv_id, {**columns, "y": y_col})}, query)


def palette(stops, continuity="above"):
    """Tô màu theo giá trị: stops = [(cận dưới, màu), ...] tăng dần."""
    top = stops[-1][0] + max(1, abs(stops[-1][0]))
    bounds = [s[0] for s in stops[1:]] + [top]
    return {"type": "palette", "name": "custom", "params": {
        "name": "custom", "rangeType": "number", "rangeMin": stops[0][0], "rangeMax": None,
        "continuity": continuity, "reverse": False, "steps": len(stops), "maxSteps": 5,
        "progression": "fixed",
        "colorStops": [{"stop": v, "color": c} for v, c in stops],
        "stops": [{"stop": b, "color": c} for b, (_, c) in zip(bounds, stops)],
    }}


def card(title, dv_id, y_col, secondary=None, prefix=None, trend=None, color=None,
         thresholds=None, breakdown=None, query="", subtitle=None, max_cols=4):
    """
    Ô số lớn. secondary: dòng phụ; trend: field thời gian để vẽ đường xu hướng;
    color: nền nhạt (TINTS) để phân biệt các thẻ; thresholds: nền theo trạng thái.
    """
    vis = {"layerId": "l1", "layerType": "data", "metricAccessor": "y"}
    # Thẻ đơn hiện tên ngay trong ô (panel ẩn tiêu đề, xem build_dashboard); thẻ chia nhóm thì không
    if breakdown is None:
        if isinstance(y_col, Ratio):
            y_col = Ratio(y_col.a, y_col.b, title, y_col.pattern, y_col.change)
        else:
            y_col = {**y_col, "label": title}
    columns = {"y": y_col}
    if secondary is not None:
        columns["c"] = secondary
        vis["secondaryMetricAccessor"] = "c"
        if prefix:
            vis["secondaryPrefix"] = prefix
    if breakdown is not None:
        columns["b"] = breakdown
        vis.update(breakdownByAccessor="b", maxCols=max_cols)
    # Nền màu chỉ để báo trạng thái (theo ngưỡng); thẻ thường dùng nền trung tính
    if not thresholds:
        vis["color"] = color or WHITE
    if thresholds:
        vis["palette"] = palette(thresholds)
    if subtitle:
        vis["subtitle"] = subtitle
    layers = {"l1": (dv_id, columns)}
    if trend:
        vis.update(trendlineLayerId="t", trendlineLayerType="metricTrendline",
                   trendlineTimeAccessor="tx", trendlineMetricAccessor="ty")
        copy = Ratio(y_col.a, y_col.b, y_col.label, y_col.pattern, y_col.change) \
            if isinstance(y_col, Ratio) else dict(y_col)
        layers["t"] = (dv_id, {"tx": date_histogram(trend, "Thời gian"), "ty": copy},
                       {"linkToLayers": ["l1"]})
    return lens(title, "lnsMetric", vis, layers, query)


def gauge(title, dv_id, y_col, maximum, thresholds, label):
    vis = {"layerId": "l1", "layerType": "data", "shape": "arc", "metricAccessor": "y",
           "minAccessor": "mn", "maxAccessor": "mx", "colorMode": "palette",
           "palette": palette(thresholds), "ticksPosition": "bands",
           "labelMajorMode": "custom", "labelMajor": label}
    return lens(title, "lnsGauge", vis,
                {"l1": (dv_id, {"y": y_col, "mn": static(0), "mx": static(maximum)})})


def table(title, dv_id, bucket_cols, metric_cols, hidden=(), colors=None, sort=None, query=""):
    """colors: {cột: stops} tô nền ô theo giá trị; sort: (cột, "asc"|"desc")."""
    columns = {**bucket_cols, **metric_cols}
    config = []
    for c in columns:
        item = {"columnId": c, "hidden": c in hidden}
        if colors and c in colors:
            item.update(colorMode="cell", palette=palette(colors[c]))
        config.append(item)
    vis = {"layerId": "l1", "layerType": "data", "columns": config}
    if sort:
        vis["sorting"] = {"columnId": sort[0], "direction": sort[1]}
    return lens(title, "lnsDatatable", vis, {"l1": (dv_id, columns)}, query)


def heatmap(title, dv_id, x_col, y_col, v_col, stops=None):
    vis = {"shape": "heatmap", "layerId": "l1", "layerType": "data",
           "xAccessor": "x", "yAccessor": "y", "valueAccessor": "v",
           "legend": {"isVisible": True, "position": "right", "type": "heatmap_legend"},
           "gridConfig": {"type": "heatmap_grid", "isCellLabelVisible": True,
                          "isXAxisLabelVisible": True, "isYAxisLabelVisible": True}}
    if stops:
        vis["palette"] = palette(stops)
    return lens(title, "lnsHeatmap", vis, {"l1": (dv_id, {"x": x_col, "y": y_col, "v": v_col})})


# ── Trang tổng quan ──────────────────────────────────────────────────────────
SOLD = "not status: Cancelled"


def revenue(label="Doanh thu thuần", pattern="0,0", shift=None):
    return metric("sum", "net_revenue", label, pattern, shift=shift)


def orders(label="Số đơn", shift=None):
    return metric("unique_count", "order_id", label, kql=SOLD, shift=shift)


def month():
    return date_histogram("created_at", "Tháng", "1M")


def yoy(make):
    """% thay đổi so với cùng kỳ năm trước của một chỉ số `make(shift)`."""
    return Ratio(make(None), make("1y"), "So cùng kỳ", "+0.0%", change=True)


def health_table():
    return ignore_filters(table(
        "Trạng thái hệ thống", DV_HEALTH,
        {"a": ranked("check", "Hạng mục", by="o", direction="asc"),
         "b": ranked("status", "Trạng thái", 1, "o"), "c": ranked("detail", "Chi tiết", 1, "o")},
        {"o": metric("max", "order", "TT")}, hidden=("o",)))


def segment_share(title):
    """% khách và % chi tiêu của từng nhóm, xếp theo % chi tiêu giảm dần."""
    return ignore_filters(xy(
        title, DV_SEGMENTS, "bar_horizontal", ranked("segment_name", "Nhóm", 10, by="y2"),
        {"y1": metric("max", "customer_share", "% khách", "0%"),
         "y2": metric("max", "revenue_share", "% chi tiêu", "0%")},
        colors={"y1": GREY, "y2": GREEN}, legend="top", values=True, y_title="Tỷ trọng"))


STEPS = ["1. Vào phiên", "2. Xem sản phẩm", "3. Thêm vào giỏ", "4. Mua"]


def overview_visualizations():
    I = DV_ITEMS
    buyers = lambda shift: metric("unique_count", "user_id", "Khách có mua", kql=SOLD, shift=shift)
    sold_orders = lambda shift: orders(shift=shift)
    money = lambda shift: revenue(shift=shift)
    aov = Ratio(revenue(), orders(), "Giá trị TB mỗi đơn", "0,0.00")
    return [
        ("ov-kpi-revenue", card("Doanh thu thuần (USD)", I, revenue(pattern="0,0.00a"),
                                secondary=yoy(money), prefix="so cùng kỳ:", trend="created_at", color=TINTS[0])),
        ("ov-kpi-orders", card("Số đơn", I, orders(), secondary=yoy(sold_orders),
                               prefix="so cùng kỳ:", trend="created_at", color=TINTS[1])),
        ("ov-kpi-aov", card("Giá trị trung bình mỗi đơn (USD)", I, aov, trend="created_at", color=TINTS[2])),
        ("ov-kpi-buyers", card("Khách có mua", I, buyers(None), secondary=yoy(buyers),
                               prefix="so cùng kỳ:", trend="created_at", color=TINTS[4])),
        ("ov-health", health_table()),
        ("ov-yoy", xy("Doanh thu theo tháng so với năm trước (USD)", I, "area", month(),
                      {"y": revenue("Kỳ đang xem"), "p": revenue("Cùng kỳ năm trước", shift="1y")},
                      colors={"y": BLUE, "p": GREY}, legend="top", y_title="Doanh thu")),
        ("ov-segments", segment_share("Tỷ trọng khách và chi tiêu theo nhóm")),
        ("ov-category", xy("Top 5 danh mục theo doanh thu (USD)", I, "bar_horizontal",
                           ranked("category", "Danh mục", 5), {"y": revenue(pattern="0,0.0a")},
                           colors={"y": BLUE}, legend=None, values=True, y_title="")),
        ("ov-funnel", ignore_filters(xy(
            "Số phiên qua từng bước mua", DV_FUNNEL, "bar_horizontal_stacked",
            terms("step", "Bước"),
            split("step", STEPS, lambda label, kql: metric("sum", "sessions", label, "0,0a", kql=kql),
                   colors=RAMP[::-1]),
            query="level: step", legend=None, values=True, y_title="Phiên"))),
    ]


# ── Trang kinh doanh ─────────────────────────────────────────────────────────
def business_visualizations():
    I = DV_ITEMS
    return_rate = lambda: metric("average", "returned_flag", "Tỷ lệ trả", "0.0%")
    cancel_rate = metric("average", "cancelled_flag", "Tỷ lệ huỷ", "0.0%")
    return [
        ("biz-kpi-revenue", card("Doanh thu thuần (USD)", I, revenue(pattern="0,0.00a"), trend="created_at", color=TINTS[0])),
        ("biz-kpi-orders", card("Số đơn", I, orders(), trend="created_at", color=TINTS[1])),
        ("biz-kpi-cancel", card("Tỷ lệ món bị huỷ", I, cancel_rate, trend="created_at", color=TINTS[3])),
        ("biz-kpi-return", card("Tỷ lệ món bị trả", I, return_rate(), trend="created_at", color=TINTS[4])),
        # Chỉ vẽ doanh thu: số đơn đi gần như trùng khớp, vẽ chung sẽ cần trục thứ hai
        ("biz-trend", xy("Doanh thu thuần theo tháng (USD)", I, "bar_stacked", month(),
                         split("department", ["Women", "Men"],
                                lambda label, kql: metric("sum", "net_revenue", label, kql=kql),
                                labels=["Nữ", "Nam"], colors=[SERIES[4], SERIES[0]]),
                         legend="bottom", y_title="USD")),
        ("biz-country-trend", xy("Doanh thu theo tháng, top 5 quốc gia (USD)", I, "line", month(),
                                 {"y": revenue()}, split_col=ranked("country", "Quốc gia", 5),
                                 legend="bottom", y_title="USD")),
        ("biz-treemap", pie("Doanh thu theo ngành hàng và danh mục", I,
                            [ranked("department", "Ngành hàng", 3), ranked("category", "Danh mục", 12)],
                            revenue(), shape="treemap")),
        ("biz-country", xy("Top 10 quốc gia theo doanh thu (USD)", I, "bar_horizontal",
                           ranked("country", "Quốc gia", 10), {"y": revenue(pattern="0,0.0a")},
                           colors={"y": BLUE}, legend=None, values=True, y_title="")),
        # Tỷ lệ trả không tô màu: mọi thương hiệu đều quanh 10–12%, tô màu chỉ tạo khác biệt giả
        ("biz-brand", table(
            "Top 15 thương hiệu theo doanh thu (USD)", I, {"a": ranked("brand", "Thương hiệu", 15)},
            {"y": revenue(), "n": orders(), "r": return_rate()}, sort=("y", "desc"))),
        ("biz-source", xy("Doanh thu theo kênh đến (USD)", I, "bar_horizontal",
                          ranked("traffic_source", "Kênh đến"), {"y": revenue(pattern="0,0.0a")},
                          colors={"y": BLUE}, legend=None, values=True, y_title="")),
    ]


# ── Trang kho hàng ───────────────────────────────────────────────────────────
UNSOLD = "sold_flag: 0"
OLD_STOCK = 'age_bucket: "4. Trên 1 năm"'
MARGIN_STOPS = [(0, "#f0b9ac"), (0.45, "#f5ecc4"), (0.55, "#cfe8e3")]   # biên lãi thấp tô đỏ


def flow_by_month(title, dv_id):
    """Hai đường trên cùng trục tháng: nhập kho (theo created_at) và bán ra (theo sold_at)."""
    layers = [
        {"layerId": "l1", "layerType": "data", "seriesType": "line", "xAccessor": "x",
         "accessors": ["y"], "yConfig": [{"forAccessor": "y", "color": GREY}]},
        {"layerId": "l2", "layerType": "data", "seriesType": "line", "xAccessor": "x2",
         "accessors": ["y2"], "yConfig": [{"forAccessor": "y2", "color": GREEN}]},
    ]
    vis = {"legend": {"isVisible": True, "position": "top"}, "valueLabels": "hide",
           "preferredSeriesType": "line", "fittingFunction": "Linear", "layers": layers,
           "yTitle": "Đơn vị hàng", "xTitle": "Tháng"}
    return lens(title, "lnsXY", vis, {
        "l1": (dv_id, {"x": date_histogram("created_at", "Tháng", "1M"), "y": count("Nhập kho")}),
        "l2": (dv_id, {"x2": date_histogram("sold_at", "Tháng", "1M"),
                       "y2": count("Bán ra", kql="sold_flag: 1")}),
    })


def inventory_visualizations():
    V = DV_INVENTORY
    stock = lambda pattern="0,0": metric("sum", "stock_cost", "Vốn tồn", pattern)
    sell = lambda: metric("average", "sold_flag", "Tỷ lệ bán", "0.0%")
    margin = lambda: Ratio(metric("sum", "gross_margin", "Lãi gộp"),
                           metric("sum", "sold_revenue", "Doanh thu"), "Biên lãi gộp", "0.0%")
    ages = ["1. Dưới 3 tháng", "2. 3–6 tháng", "3. 6–12 tháng", "4. Trên 1 năm"]
    age_cols, age_colors = split(
        "age_bucket", ages, lambda label, kql: metric("sum", "stock_cost", label, "0,0.0a", kql=kql),
        labels=[a[3:] for a in ages], colors=RAMP)
    # Tỷ lệ bán và số ngày đến khi bán gần như bằng nhau giữa các kho và danh mục
    # (dữ liệu mô phỏng), nên chỉ để ở thẻ số, không lặp lại thành cột trong bảng.
    return [
        ("inv-kpi-stock", card("Vốn tồn kho (USD giá vốn)", V, stock("0,0.00a"), color=TINTS[0])),
        ("inv-kpi-units", card("Đơn vị chưa bán", V, count("Chưa bán", kql=UNSOLD), color=TINTS[1])),
        ("inv-kpi-sell", card("Tỷ lệ bán (đã bán / đã nhập)", V, sell(), color=TINTS[2])),
        ("inv-kpi-margin", card("Biên lãi gộp hàng đã bán", V, margin(), color=TINTS[3])),
        # Thẻ duy nhất có nền cảnh báo: tồn trên 1 năm từ 30% trở lên là đáng lo
        ("inv-kpi-old", card("Vốn tồn nằm kho trên 1 năm", V,
                             Ratio(metric("sum", "stock_cost", "Tồn trên 1 năm", kql=OLD_STOCK),
                                   stock(), "Tồn trên 1 năm", "0%"),
                             thresholds=[(0, GOOD_BG), (0.15, WARN_BG), (0.30, BAD_BG)])),
        ("inv-dc", table(
            "10 kho theo vốn tồn (USD)", V,
            {"a": ranked("distribution_center", "Kho", 10, "s")},
            {"s": stock(), "u": count("Chưa bán", kql=UNSOLD), "n": count("Đã nhập"), "m": margin()},
            sort=("s", "desc"))),
        ("inv-age", xy("Vốn chưa bán theo tuổi tồn kho (USD)", V, "bar_horizontal_stacked",
                       ranked("distribution_center", "Kho", 10, by="y3"), age_cols, colors=age_colors,
                       query=UNSOLD, legend="bottom", y_title="Vốn tồn (USD)")),
        ("inv-flow", flow_by_month("Nhập kho và bán ra theo tháng", V)),
        ("inv-category", table(
            "Vốn tồn và biên lãi theo danh mục", V,
            {"a": ranked("category", "Danh mục", 26, "s")},
            {"s": stock(), "u": count("Chưa bán", kql=UNSOLD), "m": margin()},
            colors={"m": MARGIN_STOPS}, sort=("s", "desc"))),
        ("inv-slow", xy("Top 10 thương hiệu tồn trên 1 năm (USD)", V, "bar_horizontal",
                        ranked("brand", "Thương hiệu", 10), {"y": stock("0,0.0a")},
                        query=UNSOLD + " and " + OLD_STOCK, colors={"y": RED},
                        legend=None, values=True, y_title="")),
    ]


# ── Trang khách hàng ─────────────────────────────────────────────────────────
SEGMENT_ACTIONS = """| Nhóm | Gợi ý |
|---|---|
| **VIP** | Chăm sóc riêng, ưu tiên giao hàng, giới thiệu hàng mới |
| **Mua đều** | Chương trình thành viên, ưu đãi theo lịch mua |
| **Xem nhiều, ít đơn** | Nhắc giỏ hàng, gợi ý sản phẩm đã xem để mua lại |
| **Phổ thông** | Gợi ý mua kèm, tích điểm để mua thường hơn |
| **Chưa mua / ít hoạt động** | Mã giảm giá đơn đầu, email kích hoạt |
| **Hay trả hàng** | Xem lại size và mô tả sản phẩm, hỏi lý do trả |

*Gợi ý để thảo luận, không phải kết quả tính từ dữ liệu.*"""


def segment_visualizations():
    F, P, K = DV_FEATURES, DV_PROFILE, DV_SILHOUETTE
    name = lambda: terms("segment_name", "Nhóm")
    people = lambda: count("Số khách")

    cat_cols, cat_colors = by_segment(lambda label, kql: count(label, kql=kql))
    sil_cols, sil_colors = split("selected", ["được chọn", "khác"],
                                 lambda label, kql: metric("max", "silhouette", label, "0.000", kql=kql),
                                 labels=["k được chọn", "k khác"], colors=[BLUE, GREY])
    spender = ranked("user_id", "Mã khách", 12, "m")
    spender["dataType"] = "number"
    spender["params"]["format"] = {"id": "custom", "params": {"decimals": 0, "pattern": "0"}}
    return [
        ("seg-tiles", card("Số khách theo nhóm", P, people(),
                           secondary=metric("sum", "monetary", "Tổng chi", "0,0.0a"), prefix="tổng chi:",
                           breakdown=ranked("segment_name", "Nhóm", 6), max_cols=3)),
        ("seg-heat", ignore_filters(heatmap(
            "Đặc trưng trung bình theo nhóm (z-score)", F,
            terms("feature", "Đặc trưng"), name(),
            metric("average", "zscore", "z-score", "0.0"),
            stops=[(-3, "#6092c0"), (-0.5, "#f1f4fa"), (0.5, "#f0b9ac"), (1.5, "#cc5642")]))),
        # Bỏ khách chưa mua: thanh "chưa mua" quá dài làm các danh mục khác bị ép lại
        ("seg-category", xy("Danh mục mua nhiều nhất theo nhóm (số khách)", P,
                            "bar_horizontal_stacked", most_common("top_category", "Danh mục", 10),
                            cat_cols, colors=cat_colors, query='not top_category: "chưa mua"',
                            legend="bottom", y_title="Số khách")),
        ("seg-top", table(
            "Khách chi tiêu cao nhất", P,
            {"a": spender, "b": ranked("segment_name", "Nhóm", 1, "m"),
             "c": ranked("country", "Quốc gia", 1, "m")},
            {"m": metric("max", "monetary", "Chi tiêu", "0,0"),
             "n": metric("max", "frequency", "Số đơn"),
             "o": metric("max", "return_rate", "Tỷ lệ trả", "0%")}, sort=("m", "desc"))),
        ("seg-silhouette", ignore_filters(xy(
            "Silhouette theo số cụm k", K, "bar_stacked",
            terms("k", "Số cụm k", numeric=True),
            sil_cols, colors=sil_colors, legend="top", values=True, y_title="Silhouette"))),
        ("seg-share", segment_share("Tỷ trọng khách và chi tiêu")),
    ]


# ── Trang hành vi và tỷ lệ chuyển đổi ────────────────────────────────────────────────────
CELL = "level: cell"


def behavior_visualizations():
    F, B, S = DV_FUNNEL, DV_BEHAVIOR, DV_BEHAVIOR_SEG
    total = lambda field, label: metric("sum", field, label, "0,0", kql=CELL)

    def rate(num, den, label):
        return Ratio(total(num, label), total(den, label), label)

    conversion = lambda: rate("purchase_sessions", "sessions", "Chuyển đổi")
    # Cùng hai màu cho "Đăng nhập" / "Ẩn danh" ở biểu đồ chuyển đổi và ở biểu đồ theo tháng
    visitors = ["Đăng nhập", "Ẩn danh"]
    funnel_cols, funnel_colors = split(
        "visitor", visitors, lambda label, kql: metric("sum", "sessions", label, "0,0a", kql=kql))
    month_cols, month_colors = split(
        "visitor", visitors, lambda label, kql: metric("sum", "sessions", label, "0,0", kql=f"{CELL} and {kql}"))
    return [
        ("beh-kpi-sessions", card("Số phiên", F, total("sessions", "Phiên"), trend="month", color=TINTS[0])),
        ("beh-kpi-cart", card("Xem → thêm giỏ", F, rate("cart_sessions", "view_sessions", "Tỷ lệ"), color=TINTS[1])),
        ("beh-kpi-buy", card("Giỏ → mua", F, rate("purchase_sessions", "cart_sessions", "Tỷ lệ"), color=TINTS[3])),
        ("beh-kpi-conv", card("Tỷ lệ chuyển đổi", F, conversion(), color=TINTS[2])),
        ("beh-funnel", xy("Số phiên qua từng bước mua", F, "bar_horizontal_stacked",
                          terms("step", "Bước"), funnel_cols, colors=funnel_colors, query="level: step",
                          legend="bottom", values=True, y_title="Phiên")),
        # Không vẽ tỷ lệ chuyển đổi theo tháng: nó tăng chỉ vì phần phiên đăng nhập tăng dần,
        # biểu đồ này cho thấy trực tiếp nguyên nhân đó.
        ("beh-month", xy("Số phiên theo tháng", F, "bar_stacked",
                         date_histogram("month", "Tháng", "1M"), month_cols, colors=month_colors,
                         legend="top", y_title="Phiên")),
        ("beh-active", ignore_filters(xy(
            "Khách đăng nhập hoạt động theo tháng", B, "area",
            date_histogram("month", "Tháng", "1M"),
            {"y": metric("sum", "active_users", "Khách")}, colors={"y": BLUE}, legend=None,
            y_title="Khách"))),
        ("beh-segment", ignore_filters(xy(
            "Hành vi trung bình mỗi khách theo nhóm", S, "bar",
            ranked("segment_name", "Nhóm", 10, by="y3"),
            {"y1": metric("max", "views_per_user", "Lượt xem", "0.0"),
             "y2": metric("max", "add_to_cart_per_user", "Thêm giỏ", "0.0"),
             "y3": metric("max", "purchases_per_user", "Mua", "0.0")},
            colors={"y1": RAMP[0], "y2": RAMP[1], "y3": RAMP[3]}, legend="top", values=True,
            y_title="Lần"))),
    ]


# ── Trang vận hành ──────────────────────────────────────────────────────────
LATENCY_STOPS = [(0, GREEN), (30, YELLOW), (60, RED)]


def ops_visualizations():
    M, G = DV_METRICS, DV_PROGRESS
    batches = "job_name: stream_events or job_name: stream_orders"
    when = lambda: date_histogram("recorded_at", "Thời điểm")
    job = lambda: terms("query_name", "Query")

    def per_batch(title, field, label):
        return xy(title, M, "line", when(), {"y": metric("average", field, label, "0,0.0")},
                  split_col=job(), query=batches, legend="top")

    return [
        ("ops-health", health_table()),
        ("ops-gauge", gauge("Độ trễ gần nhất", M,
                            last_value("latency_sec", "Độ trễ (giây)", "recorded_at", "0.0",
                                       kql="latency_sec: * and (" + batches + ")"),
                            90, LATENCY_STOPS, "giây")),
        ("ops-kpi-backlog", card("Kafka tồn đọng", G,
                                 last_value("backlog", "Bản ghi chờ", "recorded_at"),
                                 thresholds=[(0, "#cfe8e3"), (10000, "#f5ecc4"), (100000, "#f0b9ac")])),
        ("ops-kpi-executors", card("Executor đang chạy", G,
                                   last_value("num_executors", "Executor", "recorded_at"), color=TINTS[0])),
        ("ops-latency", with_thresholds(
            per_batch("Độ trễ theo thời gian (giây)", "latency_sec", "Độ trễ"),
            M, [(30, "30s", YELLOW), (60, "60s", RED)], fill=True)),
        ("ops-duration", with_thresholds(
            per_batch("Thời gian xử lý mỗi micro-batch (giây)", "duration_sec", "Thời gian"),
            M, [(10, "trigger 10s", RED)])),
        ("ops-backlog", xy("Bản ghi chờ trong Kafka", G, "area_stacked", when(),
                           {"y": metric("max", "backlog", "Tồn đọng")}, split_col=job(), legend="top")),
        ("ops-rate", xy("Tải vào và tốc độ xử lý (bản ghi/giây)", G, "line", when(),
                        {"y1": metric("average", "input_rps", "Dữ liệu đến"),
                         "y2": metric("average", "processed_rps", "Xử lý được")},
                        colors={"y1": GREY, "y2": GREEN}, legend="top", y_title="bản ghi/giây")),
        ("ops-batches", table(
            "Micro-batch gần nhất", M,
            {"a": date_histogram("recorded_at", "Thời điểm", "10s", empty=False), "b": job()},
            {"c": metric("sum", "rows", "Bản ghi"), "d": metric("sum", "new_rows", "Ghi mới"),
             "e": metric("sum", "duplicate_rows", "Trùng, bỏ qua"),
             "f": metric("max", "duration_sec", "Xử lý (giây)", "0.0"),
             "g": metric("max", "latency_sec", "Độ trễ (giây)", "0.0")},
            colors={"g": [(0, "#cfe8e3"), (30, "#f5ecc4"), (60, "#f0b9ac")]},
            sort=("a", "desc"), query=batches)),
    ]


def ops_time_range():
    """
    Stream đang chạy (có số đo trong 2 phút qua) → xem 30 phút gần nhất. Đã dừng lâu hơn
    → khoảng thời gian của lần chạy gần nhất, để mở trang ra không bị trống. Hai lần
    chạy cách nhau dưới 30 phút được gộp làm một. Chạy lại make dashboard để cập nhật.
    """
    live = ("now-30m", "now")
    if os.getenv("OPS_LIVE") == "1":     # make live: luôn xem theo giờ hiện tại
        return live
    # Đọc từ Elasticsearch (thứ trang thật sự vẽ), chỉ lấy micro-batch có dữ liệu: stream
    # chạy không tải vẫn ghi tiến độ mỗi vài giây, nhưng các biểu đồ sẽ trống.
    try:
        hits = requests.post(f"{ES}/pipeline_metrics/_search", timeout=5, json={
            "size": 2000, "sort": [{"recorded_at": "desc"}], "_source": ["recorded_at"],
            "query": {"bool": {"filter": [
                {"terms": {"job_name": ["stream_events", "stream_orders"]}},
                {"range": {"rows": {"gt": 0}}}]}},
        }).json()["hits"]["hits"]
        times = [datetime.fromisoformat(h["_source"]["recorded_at"].replace("Z", "+00:00"))
                 for h in hits]
    except (requests.RequestException, KeyError, ValueError, TypeError):
        return live
    if not times:
        return live
    times.sort()
    if datetime.now(tz=timezone.utc) - times[-1] < timedelta(minutes=2):
        return live
    start = times[-1]
    for t in reversed(times):
        if start - t > timedelta(minutes=30):
            break
        start = t
    pad = timedelta(minutes=1)
    return tuple(t.strftime("%Y-%m-%dT%H:%M:%S.000Z") for t in (start - pad, times[-1] + pad))


# ── Trang chất lượng dữ liệu ────────────────────────────────────────────────
def quality_visualizations():
    R, J, A, M = DV_RECONCILE, DV_REJECT, DV_FRESH, DV_METRICS
    value = lambda field, label: metric("max", field, label)
    topic = lambda: terms("topic", "Topic")
    zero_is_good = [(0, "#cfe8e3"), (1, "#f0b9ac")]

    def check(title, field):
        return card(title, R, metric("sum", field, "Phải là 0"), thresholds=zero_is_good)

    return [
        ("dq-missing", check("Thiếu trong mart", "missing")),
        ("dq-extra", check("Thừa so với raw", "extra")),
        ("dq-mismatch", check("Lệch giá trị", "mismatched")),
        ("dq-duplicate", card("Bản tin trùng đã chặn", R,
                              metric("sum", "duplicate_messages", "Do phát lại", "0,0.0a"), color=TINTS[1])),
        ("dq-flow", xy("Thành phần bản tin raw", R, "bar_horizontal_stacked", topic(),
                       {"y1": value("unique_records", "Bản ghi khác nhau"),
                        "y2": value("duplicate_messages", "Bản tin trùng")},
                       colors={"y1": GREEN, "y2": GREY}, legend="top", y_title="")),
        # Cột thay cho biểu đồ tròn: một miếng 93% làm nhãn các miếng còn lại không đọc được
        ("dq-reasons", ignore_filters(xy(
            "Bản ghi hợp lệ và bị loại", J, "bar_horizontal",
            ranked("reason", "Lý do"), {"y": metric("sum", "records", "Bản ghi", "0,0")},
            colors={"y": BLUE}, legend=None, values=True, y_title=""))),
        ("dq-reconcile", table(
            "Đối soát raw và mart", R,
            {"t": topic(), "s": terms("status", "Kết quả")},
            {"a": value("raw_messages", "Bản tin raw"), "b": value("unique_records", "Bản ghi khác nhau"),
             "c": value("valid_records", "Hợp lệ"), "d": value("expected_in_mart", "Phải có trong mart"),
             "e": value("in_mart", "Mart đang có"), "f": value("missing", "Thiếu"),
             "g": value("extra", "Thừa"),
             "h": metric("max", "sample_fraction", "Tỷ lệ lấy mẫu", "0%")},
            colors={"f": zero_is_good})),
        ("dq-fresh", ignore_filters(table(
            "Độ mới của dữ liệu", A,
            {"a": ranked("item", "Hạng mục", by="o", direction="asc"),
             "b": ranked("status", "Trạng thái", 1, "o"), "c": ranked("updated", "Cập nhật lần cuối", 1, "o")},
            {"o": metric("max", "order", "TT")}, hidden=("o",)))),
        ("dq-received", ignore_filters(xy(
            "Ghi mới và bản trùng mỗi micro-batch", M, "bar_stacked",
            date_histogram("recorded_at", "Thời điểm"),
            {"y1": metric("sum", "new_rows", "Ghi mới"),
             "y2": metric("sum", "duplicate_rows", "Trùng, bỏ qua")},
            query="new_rows: *", colors={"y1": GREEN, "y2": GREY}, legend="top", y_title="Bản ghi"))),
    ]


# ── Trang hiệu năng ──────────────────────────────────────────────────────────
BENCH_STREAM = "job_name: bench_stream"


def perf_visualizations():
    M = DV_METRICS
    jobs = "job_name: bench_batch or job_name: bench_kmeans"
    workers = "job_name: bench_worker_compare"
    rate = lambda: terms("rate_rps", "Tốc độ phát mỗi topic", numeric=True)

    def kpi(title, col, thresholds=None, color=None):
        return ignore_filters(card(title, M, col, thresholds=thresholds, color=color))

    latency_bg = [(0, GOOD_BG), (30, WARN_BG), (60, BAD_BG)]
    stream = lambda op, field, label, pattern="0,0": metric(op, field, label, pattern, kql=BENCH_STREAM)
    job_cols, job_colors = split(
        "job_name", ["bench_batch", "bench_kmeans"],
        lambda label, kql: metric("average", "duration_sec", label, "0.0", kql=kql),
        labels=["Batch ETL", "K-means"])
    worker_cols, worker_colors = split(
        "num_workers", [1, 2], lambda label, kql: metric("average", "duration_sec", label, "0.0", kql=kql),
        labels=["1 worker", "2 worker"], colors=[GREY, BLUE])
    return [
        ("perf-kpi-max", kpi("Thông lượng cao nhất (bản ghi/giây)",
                             metric("max", "throughput_rps", "bản ghi/giây", kql=BENCH_STREAM), color=TINTS[0])),
        ("perf-kpi-lat1", kpi("Độ trễ TB ở 1.000 bản ghi/giây (giây)",
                              metric("average", "latency_sec", "giây", "0.0",
                                     kql=BENCH_STREAM + " and rate_rps: 1000"), latency_bg)),
        ("perf-kpi-lat10", kpi("Độ trễ TB ở 10.000 bản ghi/giây (giây)",
                               metric("average", "latency_sec", "giây", "0.0",
                                      kql=BENCH_STREAM + " and rate_rps: 10000"), latency_bg)),
        # Dưới 1 là 2 worker chậm hơn 1 worker: nền đỏ nhạt
        ("perf-speedup", kpi("Speedup 2 worker (job batch)",
                             metric("max", "speedup", "lần (1.00 = không nhanh hơn)", "0.00",
                                    kql="job_name: bench_speedup and num_workers: 2"),
                             [(0, BAD_BG), (1, GOOD_BG)])),
        # Cột thay cho đường: trục x là 3 mức tải rời rạc, đường nối sẽ gợi độ dốc không có thật
        ("perf-throughput", xy(
            "Tải vào và xử lý được theo mức phát (bản ghi/giây)", M, "bar", rate(),
            {"y1": stream("average", "offered_rps", "Tải đưa vào"),
             "y2": stream("average", "throughput_rps", "Xử lý được (TB 3 lần)"),
             "y3": stream("min", "throughput_rps", "Xử lý được (lần thấp nhất)")},
            colors={"y1": GREY, "y2": GREEN, "y3": "#8fd3c4"}, legend="top", query=BENCH_STREAM,
            values=True, y_title="bản ghi/giây")),
        ("perf-latency", with_thresholds(xy(
            "Độ trễ theo mức phát (giây)", M, "bar", rate(),
            {"y1": stream("min", "latency_sec", "Thấp nhất", "0.0"),
             "y2": stream("average", "latency_sec", "Trung bình", "0.0"),
             "y3": stream("max", "latency_sec", "Cao nhất", "0.0")}, query=BENCH_STREAM,
            colors={"y1": RAMP[0], "y2": RAMP[2], "y3": RAMP[3]}, legend="top", values=True,
            y_title="giây"),
            M, [(30, "30s", YELLOW), (60, "60s", RED)])),
        ("perf-fraction", xy(
            "Thời gian theo tỷ lệ dữ liệu (giây)", M, "bar",
            terms("data_fraction", "Tỷ lệ dữ liệu", numeric=True), job_cols, colors=job_colors,
            query=jobs, legend="top", values=True, y_title="giây")),
        ("perf-workers", xy(
            "1 worker và 2 worker (giây)", M, "bar",
            terms("num_workers", "Số worker", numeric=True),
            {"y": metric("average", "duration_sec", "Thời gian", "0.0")}, query=workers,
            colors={"y": PURPLE}, legend=None, values=True, y_title="giây")),
        ("perf-scale-time", xy(
            "Thời gian theo cỡ dữ liệu (giây)", M, "bar",
            terms("data_mb", "Dữ liệu vào (MB)", numeric=True),
            worker_cols, colors=worker_colors,
            query="job_name: bench_size_scale", legend="top", values=True, y_title="giây")),
        ("perf-scale-speedup", with_thresholds(xy(
            "Speedup theo cỡ dữ liệu", M, "bar",
            terms("data_mb", "Dữ liệu vào (MB)", numeric=True),
            {"y": metric("average", "speedup", "Speedup", "0.00")},
            query="job_name: bench_scale_speedup", colors={"y": PURPLE}, legend=None,
            values=True, y_title="lần"), M, [(1, "= 1 worker", RED)])),
        ("perf-stream-table", table(
            "Chi tiết đo streaming", M,
            {"a": rate(), "b": terms("trial", "Lần", numeric=True)},
            {"c": metric("average", "throughput_rps", "Thông lượng"),
             "d": metric("average", "latency_sec", "Độ trễ (giây)", "0.0")}, query=BENCH_STREAM)),
        ("perf-job-table", table(
            "Chi tiết đo batch và K-means", M,
            {"a": terms("job_name", "Job"), "b": terms("data_fraction", "Tỷ lệ", numeric=True),
             "c": terms("num_workers", "Worker", numeric=True), "e": terms("trial", "Lần", numeric=True)},
            {"d": metric("average", "duration_sec", "Thời gian (giây)", "0.0")},
            query=jobs + " or " + workers)),
    ]


# ── Bố cục ───────────────────────────────────────────────────────────────────
# (id biểu đồ, x, y, w, h) trên lưới 48 cột. "md:..." là panel chữ.
NAV_HEIGHT = 2       # thanh tab
SECTION_HEIGHT = 2


def sections(*parts):
    """[(tiêu đề khu, [(id, x, y, w, h)])] → bố cục phẳng; y tính trong từng khu."""
    out, top = [], 0
    for title, items in parts:
        out.append((f"md:section:{title}", 0, top, 48, SECTION_HEIGHT))
        top += SECTION_HEIGHT
        out += [(vid, x, top + y, w, h) for vid, x, y, w, h in items]
        top += max(y + h for _, _, y, _, h in items)
    return out


KPI = 7   # chiều cao thẻ số

OVERVIEW_LAYOUT = sections(
    ("Chỉ số chính", [("ov-kpi-revenue", 0, 0, 8, KPI), ("ov-kpi-orders", 8, 0, 8, KPI),
                      ("ov-kpi-aov", 16, 0, 8, KPI), ("ov-kpi-buyers", 24, 0, 8, KPI),
                      ("ov-health", 32, 0, 16, KPI)]),
    ("Xu hướng doanh thu", [("ov-yoy", 0, 0, 48, 13)]),
    ("Phân bổ", [("ov-segments", 0, 0, 16, 13), ("ov-category", 16, 0, 16, 13),
                 ("ov-funnel", 32, 0, 16, 13)]),
)

BUSINESS_LAYOUT = sections(
    ("Chỉ số chính", [("biz-kpi-revenue", 0, 0, 12, KPI), ("biz-kpi-orders", 12, 0, 12, KPI),
                      ("biz-kpi-cancel", 24, 0, 12, KPI), ("biz-kpi-return", 36, 0, 12, KPI)]),
    ("Xu hướng", [("biz-trend", 0, 0, 24, 14), ("biz-country-trend", 24, 0, 24, 14)]),
    ("Phân bổ", [("biz-treemap", 0, 0, 24, 18), ("biz-country", 24, 0, 24, 18)]),
    ("Chi tiết", [("biz-brand", 0, 0, 28, 20), ("biz-source", 28, 0, 20, 20)]),
)

INVENTORY_LAYOUT = sections(
    ("Chỉ số chính", [("inv-kpi-stock", 0, 0, 10, KPI), ("inv-kpi-units", 10, 0, 10, KPI),
                      ("inv-kpi-sell", 20, 0, 10, KPI), ("inv-kpi-margin", 30, 0, 9, KPI),
                      ("inv-kpi-old", 39, 0, 9, KPI)]),
    ("Kho phân phối", [("inv-dc", 0, 0, 26, 16), ("inv-age", 26, 0, 22, 16)]),
    ("Xu hướng", [("inv-flow", 0, 0, 48, 13)]),
    ("Danh mục và thương hiệu", [("inv-category", 0, 0, 26, 20), ("inv-slow", 26, 0, 22, 20)]),
)

SEGMENT_LAYOUT = sections(
    ("Nhóm khách", [("seg-tiles", 0, 0, 48, 10)]),                      # 6 nhóm: 2 hàng × 3 ô, đủ chỗ cho tổng chi
    ("Đặc điểm từng nhóm", [("seg-heat", 0, 0, 30, 18), ("md:actions", 30, 0, 18, 18)]),
    ("Chi tiết", [("seg-category", 0, 0, 24, 17), ("seg-top", 24, 0, 24, 17)]),
    ("Tỷ trọng và chất lượng phân cụm", [("seg-share", 0, 0, 24, 12), ("seg-silhouette", 24, 0, 24, 12)]),
)

BEHAVIOR_LAYOUT = sections(
    ("Chỉ số chính", [("beh-kpi-sessions", 0, 0, 12, KPI), ("beh-kpi-cart", 12, 0, 12, KPI),
                      ("beh-kpi-buy", 24, 0, 12, KPI), ("beh-kpi-conv", 36, 0, 12, KPI)]),
    ("Chuyển đổi", [("beh-funnel", 0, 0, 28, 15), ("beh-active", 28, 0, 20, 15)]),
    ("Xu hướng", [("beh-month", 0, 0, 48, 13)]),
    ("Theo nhóm khách", [("beh-segment", 0, 0, 48, 14)]),
)

OPS_LAYOUT = sections(
    ("Trạng thái", [("ops-health", 0, 0, 20, 11), ("ops-gauge", 20, 0, 12, 11),
                    ("ops-kpi-backlog", 32, 0, 8, 11), ("ops-kpi-executors", 40, 0, 8, 11)]),
    ("Xu hướng", [("ops-latency", 0, 0, 24, 13), ("ops-duration", 24, 0, 24, 13),
                  ("ops-backlog", 0, 13, 24, 13), ("ops-rate", 24, 13, 24, 13)]),
    ("Chi tiết", [("ops-batches", 0, 0, 48, 15)]),
)

QUALITY_LAYOUT = sections(
    ("Kết quả đối soát", [("dq-missing", 0, 0, 12, KPI), ("dq-extra", 12, 0, 12, KPI),
                          ("dq-mismatch", 24, 0, 12, KPI), ("dq-duplicate", 36, 0, 12, KPI)]),
    ("Thành phần dữ liệu", [("dq-flow", 0, 0, 28, 12), ("dq-reasons", 28, 0, 20, 12)]),
    ("Chi tiết", [("dq-reconcile", 0, 0, 48, 8), ("dq-fresh", 0, 8, 20, 14),
                  ("dq-received", 20, 8, 28, 14)]),
)

PERF_LAYOUT = sections(
    ("Chỉ số chính", [("perf-kpi-max", 0, 0, 12, KPI), ("perf-kpi-lat1", 12, 0, 12, KPI),
                      ("perf-kpi-lat10", 24, 0, 12, KPI), ("perf-speedup", 36, 0, 12, KPI)]),
    ("Streaming", [("perf-throughput", 0, 0, 24, 15), ("perf-latency", 24, 0, 24, 15)]),
    ("Batch", [("perf-fraction", 0, 0, 28, 14), ("perf-workers", 28, 0, 20, 14),
               ("perf-scale-time", 0, 14, 28, 14), ("perf-scale-speedup", 28, 14, 20, 14)]),
    ("Chi tiết", [("perf-stream-table", 0, 0, 20, 18), ("perf-job-table", 20, 0, 28, 18)]),
)

MARKDOWN = {"md:actions": (SEGMENT_ACTIONS, "Gợi ý hành động theo nhóm")}

# ── Ô lọc và drilldown ───────────────────────────────────────────────────────
# Ô lọc: (field, nhãn, data view). Chỉ dùng field mà các biểu đồ chịu lọc đều có.
OVERVIEW_CONTROLS = [("country", "Quốc gia", DV_ITEMS), ("traffic_source", "Kênh đến", DV_ITEMS)]
BUSINESS_CONTROLS = [("department", "Ngành hàng", DV_ITEMS), ("category", "Danh mục", DV_ITEMS),
                     ("brand", "Thương hiệu", DV_ITEMS), ("country", "Quốc gia", DV_ITEMS),
                     ("traffic_source", "Kênh đến", DV_ITEMS), ("segment_name", "Nhóm khách", DV_ITEMS)]
INVENTORY_CONTROLS = [("distribution_center", "Kho", DV_INVENTORY),
                      ("department", "Ngành hàng", DV_INVENTORY), ("category", "Danh mục", DV_INVENTORY)]
SEGMENT_CONTROLS = [("segment_name", "Nhóm", DV_PROFILE), ("age_group", "Tuổi", DV_PROFILE),
                    ("gender", "Giới tính", DV_PROFILE), ("country", "Quốc gia", DV_PROFILE),
                    ("traffic_source", "Kênh đến", DV_PROFILE)]
BEHAVIOR_CONTROLS = [("traffic_source", "Kênh đến", DV_FUNNEL), ("visitor", "Loại khách", DV_FUNNEL)]
OPS_CONTROLS = [("query_name", "Query", DV_PROGRESS)]
PERF_CONTROLS = [("job_name", "Nhóm đo", DV_METRICS)]

# {biểu đồ: (trang đích, tên hành động)} — bấm vào biểu đồ rồi chọn tên hành động
DRILLDOWNS = {
    "ov-health": (OPS_ID, "Xem trang Vận hành"),
    "ov-category": (BUSINESS_ID, "Xem trang Kinh doanh"),
    "ov-segments": (SEGMENTS_ID, "Xem trang Khách hàng"),
    "ov-funnel": (BEHAVIOR_ID, "Xem trang Hành vi"),
    "seg-tiles": (BUSINESS_ID, "Xem nhóm này mua gì"),
    "biz-segment": (SEGMENTS_ID, "Xem chân dung nhóm này"),
    "ops-health": (QUALITY_ID, "Xem Chất lượng dữ liệu"),
}

QUESTIONS = {
    OVERVIEW_ID: "Tình hình kinh doanh trong 12 tháng gần nhất",
    BUSINESS_ID: "Doanh thu theo sản phẩm, thị trường và nhóm khách",
    INVENTORY_ID: "Vốn tồn, tỷ lệ bán và tuổi tồn kho",
    SEGMENTS_ID: "Phân khúc khách hàng bằng K-means",
    BEHAVIOR_ID: "Hành vi truy cập và tỷ lệ chuyển đổi",
    OPS_ID: "Tình trạng vận hành của pipeline streaming",
    QUALITY_ID: "Đối soát tầng raw với Data Mart",
    PERF_ID: "Kết quả đo hiệu năng và khả năng mở rộng",
}

# Giải thích hiện trong biểu tượng (i) cạnh tiêu đề biểu đồ
DESCRIPTIONS = {
    "ov-health": "Chụp tại thời điểm chạy make export. Chi tiết ở trang Vận hành.",
    "ov-yoy": "12 tháng tính đến ngày có đơn mới nhất; đường xám là cùng kỳ năm trước.",
    "ov-segments": "Bấm một nhóm để mở trang Khách hàng.",
    "ov-category": "Bấm một danh mục để mở trang Kinh doanh đã lọc sẵn.",
    "ov-funnel": "Tính từ tầng raw, gồm cả phiên ẩn danh. Bấm để mở trang Hành vi.",
    "biz-trend": "Doanh thu thuần không gồm đơn huỷ và hàng đã trả. Dừng ở 12/2023 vì 01/2024 "
                 "chưa đủ tháng.",
    "biz-country-trend": "Năm quốc gia có doanh thu cao nhất trong khoảng thời gian đang xem.",
    "biz-treemap": "Bấm một ô để lọc cả trang theo ngành hàng hoặc danh mục.",
    "biz-brand": "Tỷ lệ trả của các thương hiệu đều xấp xỉ 10–12% (dữ liệu mô phỏng).",
    "inv-dc": "Biên lãi gộp = (giá niêm yết − giá vốn) / giá niêm yết, tính trên hàng đã bán.",
    "inv-age": "Tuổi tồn kho tính đến mốc cuối của dữ liệu (01/2024).",
    "inv-category": "Ô đỏ: biên lãi gộp dưới 45%.",
    "inv-slow": "Chỉ tính hàng chưa bán đã nằm kho trên 1 năm.",
    "seg-tiles": "Bấm một ô để lọc cả trang, hoặc chọn \"Xem nhóm này mua gì\" để mở trang Kinh doanh.",
    "seg-heat": "Trung bình của nhóm so với mức chung, tính bằng z-score: đỏ là cao hơn, xanh là thấp hơn.",
    "seg-category": "Không gồm khách chưa mua.",
    "seg-silhouette": "K-means thử k từ 3 đến 8 và chọn k có silhouette cao nhất.",
    "beh-funnel": "Mỗi phiên tính một lần; một bước chỉ được tính khi phiên đã qua bước trước. "
                  "Trong dữ liệu mô phỏng, phiên ẩn danh không có lượt mua.",
    "beh-month": "Tỷ lệ chuyển đổi tăng theo thời gian do tỷ trọng phiên đăng nhập tăng dần.",
    "ops-health": "Chạy make live để trang tự cập nhật mỗi 10 giây.",
    "ops-latency": "Từ lúc producer phát đến lúc ghi xong vào mart. Vàng: trên 30 giây; đỏ: trên 60 giây.",
    "ops-duration": "Vượt đường 10 giây nghĩa là micro-batch xử lý lâu hơn chu kỳ trigger.",
    "ops-backlog": "Số bản ghi đã vào Kafka nhưng stream chưa đọc.",
    "dq-flow": "Đối soát bằng make quality trên toàn bộ tầng raw.",
    "dq-reasons": "Bản ghi của khách ẩn danh bị loại khỏi mart theo thiết kế.",
    "dq-reconcile": "Thiếu và thừa phải bằng 0.",
    "perf-throughput": "Tải vào là tốc độ producer phát đo được, cộng cả hai topic.",
    "perf-latency": "Vàng: trên 30 giây; đỏ: trên 60 giây.",
    "perf-workers": "Hai worker chạy trên cùng một máy nên dùng chung CPU và ổ đĩa.",
    "perf-scale-speedup": "Trên 1 nghĩa là 2 worker nhanh hơn 1 worker.",
}


def markdown_panel(panel_id, text, x, y, w, h, title=""):
    return {
        "version": "8.11.0", "type": "visualization", "panelIndex": panel_id,
        "gridData": {"x": x, "y": y, "w": w, "h": h, "i": panel_id},
        "embeddableConfig": {"hidePanelTitles": not title, "title": title, "savedVis": {
            "title": title, "type": "markdown", "description": "", "uiState": {},
            "params": {"markdown": text, "openLinksInNewTab": False, "fontSize": 12},
            "data": {"aggs": [], "searchSource": {}},
        }},
    }


def nav_panel(current):
    """Thanh tab (panel Links của Kibana, tự đánh dấu trang đang mở)."""
    pid = f"nav-{current}"   # id riêng mỗi trang, tránh Kibana giữ lại panel của trang trước
    links = [{"id": f"{pid}-{i}", "order": i, "type": "dashboardLink", "destination": page_id,
              "label": label,
              # mỗi trang giữ khoảng thời gian và bộ lọc riêng của nó
              "options": {"openInNewTab": False, "useCurrentFilters": False,
                          "useCurrentDateRange": False}}
             for i, (page_id, label) in enumerate(PAGES)]
    return {"version": "8.11.0", "type": "links", "panelIndex": pid,
            "gridData": {"x": 0, "y": 0, "w": 48, "h": NAV_HEIGHT, "i": pid},
            "embeddableConfig": {"hidePanelTitles": True, "enhancements": {},
                                 "attributes": {"title": "", "layout": "horizontal", "links": links}}}


def build_dashboard(dash_id, title, layout, controls=(), refresh_ms=None, time_range=DATA_RANGE,
                    single_cards=frozenset()):
    panels, refs = [nav_panel(dash_id)], []
    for i, (vid, x, y, w, h) in enumerate(layout):
        pid = f"{dash_id}-{i}"   # duy nhất giữa các trang, nếu trùng Kibana trộn panel khi chuyển trang
        if vid.startswith("md:section:"):
            panels.append(markdown_panel(pid, "#### " + vid.split(":", 2)[2], x, y + NAV_HEIGHT, w, h))
            continue
        if vid in MARKDOWN:
            text, md_title = MARKDOWN[vid]
            panels.append(markdown_panel(pid, text, x, y + NAV_HEIGHT, w, h, md_title))
            continue
        panel = {"version": "8.11.0", "type": "lens", "panelIndex": pid,
                 "gridData": {"x": x, "y": y + NAV_HEIGHT, "w": w, "h": h, "i": pid},
                 "embeddableConfig": {}, "panelRefName": f"panel_{pid}"}
        refs.append({"name": f"{pid}:panel_{pid}", "type": "lens", "id": vid})
        if vid in single_cards:
            panel["embeddableConfig"]["hidePanelTitles"] = True
        if vid in DESCRIPTIONS:
            panel["embeddableConfig"]["description"] = DESCRIPTIONS[vid]
        if vid in DRILLDOWNS:
            target, name = DRILLDOWNS[vid]
            event = f"dd-{pid}"
            panel["embeddableConfig"]["enhancements"] = {"dynamicActions": {"events": [{
                "eventId": event, "triggers": ["FILTER_TRIGGER"],
                "action": {"name": name, "factoryId": "DASHBOARD_TO_DASHBOARD_DRILLDOWN",
                           "config": {"useCurrentFilters": True, "useCurrentDateRange": True,
                                      "openInNewTab": False}}}]}}
            refs.append({"type": "dashboard", "id": target,
                         "name": f"{pid}:drilldown:DASHBOARD_TO_DASHBOARD_DRILLDOWN:{event}:dashboardId"})
        panels.append(panel)

    attributes = {
        "title": title,
        "description": QUESTIONS[dash_id],
        "panelsJSON": json.dumps(panels),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": True, "syncCursor": True,
                                   "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": time_range[0], "timeTo": time_range[1],
        "refreshInterval": {"pause": refresh_ms is None, "value": refresh_ms or 60_000},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
            {"query": {"query": "", "language": "kuery"}, "filter": []})},
    }
    if controls:
        config = {}
        for i, (field, label, dv_id) in enumerate(controls):
            cid = f"{dash_id}-c{i}"
            config[cid] = {"order": i, "width": "small", "grow": True, "type": "optionsListControl",
                           "explicitInput": {"id": cid, "fieldName": field, "title": label,
                                             "dataViewId": dv_id}}
            refs.append({"name": f"controlGroup_{cid}:optionsListDataView",
                         "type": "index-pattern", "id": dv_id})
        attributes["controlGroupInput"] = {
            "controlStyle": "oneLine", "chainingSystem": "HIERARCHICAL",
            "panelsJSON": json.dumps(config),
            "ignoreParentSettingsJSON": json.dumps({
                "ignoreFilters": False, "ignoreQuery": False,
                "ignoreTimerange": False, "ignoreValidations": False}),
        }
    return {"type": "dashboard", "id": dash_id, "attributes": attributes, "references": refs}


def remove_obsolete(current: set[str]):
    """Xoá trang và biểu đồ do phiên bản cũ của file này tạo ra mà nay không còn dùng."""
    r = requests.get(f"{KIBANA}/api/saved_objects/_find?type=lens&per_page=1000&fields=title",
                     headers=HEADERS, timeout=30)
    stale = [("lens", o["id"]) for o in r.json().get("saved_objects", [])
             if o["id"].startswith(LENS_PREFIXES) and o["id"] not in current]
    for kind, oid in stale + [("dashboard", d) for d in LEGACY_DASHBOARDS]:
        res = requests.delete(f"{KIBANA}/api/saved_objects/{kind}/{oid}", headers=HEADERS, timeout=30)
        if res.status_code == 200:
            print(f"[xoá bản cũ] {kind} {oid}")


def main():
    for dv in DATA_VIEWS:
        create_data_view(*dv)

    visuals = (overview_visualizations() + business_visualizations() + inventory_visualizations()
               + segment_visualizations()
               + behavior_visualizations() + ops_visualizations() + quality_visualizations()
               + perf_visualizations())
    always = ("2018-01-01T00:00:00.000Z", "now")
    cards = frozenset(vid for vid, o in visuals
                      if o["attributes"]["visualizationType"] == "lnsMetric"
                      and "breakdownByAccessor" not in o["attributes"]["state"]["visualization"])
    page = partial(build_dashboard, single_cards=cards)
    dashboards = [
        page(OVERVIEW_ID, "TheLook — Tổng quan", OVERVIEW_LAYOUT, OVERVIEW_CONTROLS,
                        refresh_ms=300_000, time_range=recent_year()),
        page(BUSINESS_ID, "TheLook — Kinh doanh", BUSINESS_LAYOUT, BUSINESS_CONTROLS),
        page(INVENTORY_ID, "TheLook — Kho hàng", INVENTORY_LAYOUT, INVENTORY_CONTROLS),
        page(SEGMENTS_ID, "TheLook — Khách hàng và phân khúc", SEGMENT_LAYOUT,
                        SEGMENT_CONTROLS),
        page(BEHAVIOR_ID, "TheLook — Hành vi và tỷ lệ chuyển đổi", BEHAVIOR_LAYOUT, BEHAVIOR_CONTROLS),
        page(OPS_ID, "TheLook — Vận hành pipeline", OPS_LAYOUT, OPS_CONTROLS,
                        refresh_ms=10_000, time_range=ops_time_range()),
        page(QUALITY_ID, "TheLook — Chất lượng dữ liệu", QUALITY_LAYOUT,
                        time_range=ops_time_range()),
        page(PERF_ID, "TheLook — Hiệu năng và mở rộng", PERF_LAYOUT, PERF_CONTROLS,
                        time_range=always),
    ]
    objects = [{"id": vid, **obj} for vid, obj in visuals] + dashboards
    r = requests.post(f"{KIBANA}/api/saved_objects/_bulk_create?overwrite=true",
                      headers=HEADERS, json=objects, timeout=60)
    if r.status_code != 200:
        sys.exit(f"[ERR] bulk_create: {r.status_code} {r.text[:500]}")
    errors = [o for o in r.json()["saved_objects"] if "error" in o]
    for e in errors:
        print(f"[ERR] {e['id']}: {e['error']}")
    print(f"[saved objects] {len(objects) - len(errors)}/{len(objects)} OK")
    if errors:
        sys.exit(1)
    remove_obsolete({vid for vid, _ in visuals})
    for pid, label in PAGES:
        print(f"{label}: {KIBANA}/app/dashboards#/view/{pid}")


if __name__ == "__main__":
    main()
