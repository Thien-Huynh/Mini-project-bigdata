# TheLook Big Data Pipeline — Topic 6

Pipeline phân tích thương mại điện tử theo khung Topic 6: sinh stream, Kafka, Spark, K-means, Kibana, đánh giá hiệu năng.

Dataset: [Looker Ecommerce BigQuery — Kaggle](https://www.kaggle.com/datasets/mustafakeser4/looker-ecommerce-bigquery-dataset)

---

## Kiến trúc

```
CSV TheLook
├── batch_load.py  →  Parquet (lake/raw)  →  PostgreSQL dim_*
└── replay.py      →  Kafka (events, orders)
                         └── stream_app.py  ┬─ nhánh raw:  Parquet nguyên bản tin (lake/raw/kafka_*)
                                            └─ nhánh mart: lọc, lấy mẫu, join
                                                 →  Parquet (lake/staging)
                                                 →  PostgreSQL fact_*
                                                  └── build_features.py
                                                        └── kmeans_customers.py
                                                              └── customer_segments
                                                                    └── to_es.py → Elasticsearch → Kibana
```

---

## Yêu cầu

- Docker Desktop ≥ 24, cấp **6 GB RAM**
- Tải 7 file CSV từ Kaggle vào `data/raw/`:
  `users.csv`, `products.csv`, `inventory_items.csv`, `distribution_centers.csv`,
  `events.csv`, `orders.csv`, `order_items.csv`

Hai tầng dữ liệu:

| Tầng | Nơi lưu | Nội dung | Dùng để |
|---|---|---|---|
| Raw | `data/lake/raw/` (Parquet) | Dimension từ CSV; bản tin Kafka nguyên vẹn (chưa parse, không lọc, không lấy mẫu), chia theo ngày nhận | Xử lý lại khi đổi logic, kể cả sau khi Kafka xoá dữ liệu (7 ngày) |
| Mart | PostgreSQL (star schema) | Đã làm sạch, chống trùng, có khoá | Báo cáo, đặc trưng cho K-means, Kibana |

Mỗi topic có hai query đọc độc lập, mỗi query một checkpoint. Nhánh raw dùng file sink
của Spark nên ghi exactly-once. Bốn query chạy chung một ứng dụng: query nào lỗi (PostgreSQL
sập, bản tin hỏng) thì driver ghi lỗi và tự khởi động lại riêng query đó, chờ tăng dần tới
5 phút; các query khác, gồm nhánh raw, vẫn chạy. Driver chết hẳn (hết bộ nhớ) thì cả bốn
dừng cho tới khi Docker khởi động lại container.
Tắt nhánh raw bằng `make stream RAW=0` (để so sánh hiệu năng).

Producer mặc định bỏ event của khách chưa đăng nhập. Phễu chuyển đổi (`make funnel`) cần các event
này trong tầng raw: phát bằng `make produce ANON=include`. Nhánh mart vẫn lọc bỏ chúng.

---

## Cách chạy

Mọi lệnh được gom trong [`Makefile`](Makefile). Gõ `make` để xem danh sách lệnh.

### Sơ đồ các bước

```
make check-data        kiểm tra CSV
      │
make up                bật hạ tầng
      │
make db-init           tạo schema PostgreSQL
      │
make batch             nạp dimension  (bắt buộc trước stream)
      │
make stream  ──┐       Spark Streaming chạy nền
make produce ──┘       phát CSV vào Kafka (Ctrl+C để dừng)
      │
make analytics         features → kmeans → export → dashboard
      │
make bench             đo hiệu năng → Kibana
```

### Chạy lần đầu

| Bước | Lệnh | Làm gì |
|---|---|---|
| 0 | `make check-data` | Kiểm tra đủ 7 file CSV trong `data/raw/` |
| 0 | `make host-deps` | Cài `requests`, `psycopg2` trên máy (cho `dashboard` và `bench`) |
| 1 | `make up` | Bật Kafka, Spark (1 master + 2 worker), PostgreSQL, Elasticsearch, Kibana |
| 2 | `make db-init` | Tạo / cập nhật schema từ `sql/mart.sql` (chạy lại bao nhiêu lần cũng an toàn) |
| 3 | `make batch` | Nạp bảng dimension. **Bắt buộc trước bước 4** vì stream chỉ giữ bản ghi có user / product / ngày trong dim |
| 4a | `make stream` | Bật Spark Streaming chạy nền. Xem log bằng `make stream-logs` |
| 4b | `make produce` | Phát CSV vào Kafka. Chạy đến hết file hoặc Ctrl+C để dừng |
| 5 | `make analytics` | `features` → `kmeans` → `export` → `dashboard` |
| 6 | `make bench` | Đo hiệu năng, ghi `perf/results.csv`, tự đẩy kết quả lên Kibana |

Sau bước 5: mở http://localhost:5601 → Dashboards.

### Đổi tham số

```bash
make batch FRACTION=0.5
make produce RATE=5000 TOPIC=orders
make kmeans K=5
```

| Tham số | Mặc định | Dùng cho |
|---|---|---|
| `FRACTION` | `1.0` | `batch`, `features`, `kmeans`. Dưới 1 là chạy đo thử: lấy mẫu theo băm khoá (chạy lại ra cùng tập), ghi sang `lake/raw_sample/`, `customer_features_sample`, `customer_segments_sample`; bảng đầy đủ mà dashboard dùng không bị đè |
| `RATE` | `1000` | `produce` (bản ghi/giây mỗi topic) |
| `TOPIC` | `both` | `produce` (`events` / `orders` / `both`) |
| `ANON` | `skip` | `produce` (event ẩn danh: `skip` / `include` / `only`) |
| `K` | `auto` | `kmeans` (`auto` = chọn theo silhouette, k từ 3 đến 8) |

### Lệnh tiện ích

| Lệnh | Làm gì |
|---|---|
| `make status` | Xem container và địa chỉ web (Spark UI :8080, Kibana :5601) |
| `make stream-stop` | Dừng Spark Streaming |
| `make funnel` | Tính phễu theo phiên từ tầng raw (sau `make stream-stop`), rồi `make export` để lên Kibana |
| `make quality` | Đối soát tầng raw với mart, đếm bản ghi bị loại theo lý do (sau `make stream-stop`), rồi `make export` |
| `make stream-lag` | Xem Kafka còn bao nhiêu bản ghi chưa xử lý |
| `make live` | Trang Vận hành tự cập nhật mỗi 10 giây trong lúc stream chạy (`INTERVAL=10`), Ctrl+C để dừng |
| `make build` | Build lại image sau khi sửa Dockerfile |
| `make db-reset-results` | Xoá rồi tạo lại `customer_features` / `customer_segments` (khi bị phiên bản cũ ghi đè, mất PK) |
| `make bench-full` | Đo thêm 1 vs 2 worker và speedup theo cỡ dữ liệu (giới hạn core bằng `spark.cores.max`) |
| `make bench-scale` | Chỉ đo speedup 2 worker khi dữ liệu tăng 375 MB → 6 GB (5 lượt, khoảng 20 phút, tạm tắt stream) |
| `make bench-workers` | So 1 và 2 worker khi mỗi worker ghim một CPU riêng (`docker-compose.bench.yml`); ghi nhóm đo riêng |
| `make test` | Chạy test: lấy mẫu, phễu, câu upsert mart (trên bảng tạm), producer, bench |
| `make down` | Dừng mọi container, giữ dữ liệu |

### Ghi chú

- `mart.sql` chỉ tự chạy khi volume `pg_data` còn trống, nên với database cũ hãy chạy `make db-init` để có các bảng mới (`event_seen`, `user_day_session`, `stg_events`, `stg_order_items`).
- Kafka dùng 3 partition mỗi topic. Topic cũ 1 partition được `replay.py` tự tăng lên 3 ở lần chạy kế tiếp.
- `make -n <lệnh>` in ra lệnh docker thật sự mà không chạy, tiện để xem hoặc copy.
- Bảo mật: mật khẩu mặc định, Elasticsearch và Spark không xác thực, Kafka không mã hoá. Mọi cổng
  chỉ mở trên `127.0.0.1` nên máy khác cùng mạng không vào được; đủ cho máy cá nhân, không dùng
  cấu hình này trên máy chủ chung.
- Đo stream (`make bench`): giới hạn đọc mỗi trigger đặt theo tốc độ phát (gấp 3 lượng phát
  trong 10 giây), throughput đếm bản ghi đọc từ Kafka trước khi lấy mẫu, và mỗi lượt chờ tồn
  đọng về 0 rồi mới đo lượt sau. Mỗi lần chạy bench có `run_id` riêng trong `results.csv`.

---

## Cấu trúc thư mục

```
Makefile                lệnh chạy dự án (make để xem)
docker-compose.yml
spark/
  Dockerfile            ảnh Spark kèm Kafka và JDBC connector
  batch_load.py         batch 4 bảng dimension
  data_quality.py       đối soát raw với mart → PostgreSQL
  build_funnel.py       phễu theo phiên từ tầng raw → PostgreSQL
  stream_app.py         Structured Streaming: bốn query (raw và mart)
  build_features.py     xây customer_features
  kmeans_customers.py   K-means MLlib
producer/
  Dockerfile
  replay.py             phát lại CSV vào Kafka
sql/
  mart.sql              schema PostgreSQL (dim + fact + customer_*)
export/
  to_es.py              đẩy chỉ số, phân khúc, hồ sơ khách sang Elasticsearch
  build_dashboard.py    tạo 8 trang dashboard Kibana
  kibana_dashboard.md   hướng dẫn dựng dashboard
perf/
  bench.py              đo throughput, latency, batch, K-means, 1 vs 2 worker, speedup theo cỡ dữ liệu
  stream_lag.py         xem Kafka còn bao nhiêu bản ghi chưa xử lý
  results.csv           kết quả đo (tự sinh)
tests/                  make test
reports/                báo cáo (report.tex, report.pdf), hình và bảng kết quả
data/
  raw/                  CSV TheLook (tự tải, không commit)
  lake/
    raw/                Parquet dimension + kafka_events/, kafka_orders/ (bản tin Kafka nguyên vẹn)
    staging/            Parquet events + order_items, mỗi micro-batch một thư mục
                        (query_id=…/batch_id=…), batch chạy lại ghi đè chứ không nhân bản
  perf/                 JSON kết quả từng job
checkpoints/            Spark checkpoint
```

---

## Điểm đánh giá hiệu năng cần chụp

- Spark UI → Executors: thấy 2 executor (worker-1, worker-2)
- Spark UI → Stages: thấy nhiều partition chia cho cả hai
- Stream log: `avg_latency_ms` < 5000ms ở rate 1000
- `perf/results.csv`: so sánh thời gian batch 25% vs 50% vs 100%
- K-means silhouette: `data/perf/kmeans_silhouette_1.0.json`
