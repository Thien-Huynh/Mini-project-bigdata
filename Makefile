# =============================================================
# TheLook Big Data Pipeline — lệnh chạy dự án
#
#   make            xem danh sách lệnh
#   make <lệnh>     chạy một bước
#
# Tham số đổi được trên dòng lệnh, ví dụ:
#   make batch FRACTION=0.5
#   make produce RATE=5000 TOPIC=orders
#   make kmeans K=5
# =============================================================

# FRACTION  tỷ lệ dữ liệu cho batch / features / kmeans
# RATE      bản ghi/giây producer phát vào mỗi topic
# TOPIC     events | orders | both
# K         số cụm K-means, hoặc auto (chọn theo silhouette)
FRACTION ?= 1.0
RATE     ?= 1000
TOPIC    ?= both
# ANON      event của khách ẩn danh: skip | include | only (cần cho phễu ở tầng raw)
ANON     ?= skip
K        ?= auto
# INTERVAL  số giây giữa hai lần cập nhật của make live
INTERVAL ?= 10
# RAW       1 = stream ghi thêm nhánh raw (Parquet nguyên bản tin Kafka), 0 = tắt
RAW      ?= 1
# Python trên máy (cho dashboard và bench): dùng .venv của dự án nếu đã tạo bằng
# make host-deps, tránh lỗi "externally-managed-environment" của Python Homebrew
VENV     := .venv
PYTHON   ?= $(if $(wildcard $(VENV)/bin/python),$(VENV)/bin/python,python3)

COMPOSE := docker compose
PSQL    := $(COMPOSE) exec -T postgres psql -U thelook -d thelook_mart
INFRA   := kafka spark-master spark-worker-1 spark-worker-2 postgres elasticsearch kibana

# Một lệnh spark-submit dùng chung cho mọi job batch (driver tên spark-job)
SPARK_SUBMIT := $(COMPOSE) run --rm --name spark-job spark-stream \
	spark-submit --master spark://spark-master:7077 \
	--conf spark.driver.host=spark-job \
	--conf spark.driver.bindAddress=0.0.0.0 \
	--conf spark.executor.memory=512m \
	--conf spark.executor.memoryOverhead=128m \
	--conf spark.sql.shuffle.partitions=8

CSV_FILES := users products inventory_items distribution_centers events orders order_items

.DEFAULT_GOAL := help
.PHONY: help check-data host-deps build up status down db-init db-reset-results \
	batch stream stream-logs stream-stop stream-lag stream-reset raw-count funnel quality produce features kmeans export dashboard \
	analytics bench bench-full bench-workers bench-scale live test

## ── Chuẩn bị ─────────────────────────────────────────────────

help: ## Xem danh sách lệnh
	@awk 'BEGIN {FS = ":.*## "} \
		/^## / {printf "\n\033[1m%s\033[0m\n", substr($$0, 4)} \
		/^[a-zA-Z_-]+:.*## / {printf "  \033[36mmake %-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@echo ""
	@echo "Thứ tự chạy lần đầu: check-data → up → db-init → batch → stream → produce → analytics → bench"
	@echo ""

check-data: ## Kiểm tra đủ 7 file CSV trong data/raw
	@missing=0; for f in $(CSV_FILES); do \
		if [ -f data/raw/$$f.csv ]; then echo "  ok      data/raw/$$f.csv"; \
		else echo "  THIẾU   data/raw/$$f.csv"; missing=1; fi; \
	done; \
	if [ $$missing = 1 ]; then echo "→ Tải từ Kaggle: looker-ecommerce-bigquery-dataset"; exit 1; fi

host-deps: ## Tạo .venv và cài thư viện Python (cho dashboard và bench)
	python3 -m venv $(VENV)
	$(VENV)/bin/python -m pip install -q --upgrade pip
	$(VENV)/bin/python -m pip install -r export/requirements.txt
	@echo "→ Đã cài vào $(VENV); make dashboard / bench sẽ tự dùng môi trường này"

build: ## Build lại image Spark, producer và exporter
	$(COMPOSE) build spark-master spark-stream producer
	$(COMPOSE) --profile exporter build exporter

## ── 1. Hạ tầng ───────────────────────────────────────────────

up: ## Khởi động Kafka, Spark (2 worker), PostgreSQL, Elasticsearch, Kibana
	$(COMPOSE) up -d $(INFRA)
	@$(MAKE) --no-print-directory status

status: ## Xem container đang chạy và các địa chỉ web
	@$(COMPOSE) ps
	@echo ""
	@echo "  Spark UI   http://localhost:8080"
	@echo "  Kibana     http://localhost:5601"
	@echo "  Adminer    http://localhost:8088   (chạy: docker compose up -d adminer)"

down: ## Dừng toàn bộ container (giữ nguyên dữ liệu)
	$(COMPOSE) down

## ── 2. Database ──────────────────────────────────────────────

db-init: ## Tạo / cập nhật schema PostgreSQL từ sql/mart.sql (chạy lại an toàn)
	$(PSQL) < sql/mart.sql

db-reset-results: ## Xoá customer_features/segments rồi tạo lại đúng schema
	$(PSQL) -c "DROP TABLE IF EXISTS customer_features, customer_segments;"
	$(PSQL) < sql/mart.sql

## ── 3. Batch ─────────────────────────────────────────────────

batch: ## Nạp bảng dimension (FRACTION=1.0). Bắt buộc trước stream
	$(SPARK_SUBMIT) /app/batch_load.py --fraction $(FRACTION)

## ── 4. Streaming ─────────────────────────────────────────────

stream: ## Bật Spark Streaming chạy nền (RAW=0 để tắt nhánh raw)
	RAW_ENABLED=$(RAW) $(COMPOSE) up -d spark-stream
	@echo "→ Xem log: make stream-logs   (đợi dòng [events batch 0] / [orders batch 0])"

stream-logs: ## Theo dõi log Spark Streaming (Ctrl+C để thoát, stream vẫn chạy)
	$(COMPOSE) logs -f spark-stream

stream-stop: ## Dừng Spark Streaming
	$(COMPOSE) stop spark-stream

stream-lag: ## Xem stream (cả nhánh mart và nhánh raw) đã xử lý hết dữ liệu trong Kafka chưa
	python3 perf/stream_lag.py

stream-reset: ## Xoá checkpoint stream (khi lỗi OffsetOutOfRange), đọc lại Kafka từ đầu
	@echo "Checkpoint trỏ tới offset Kafka đã bị xoá (retention 7 ngày) → đọc lại từ offset cũ nhất."
	@echo "An toàn: ghi PostgreSQL là idempotent (event_seen, ON CONFLICT)."
	@echo "Không xoá checkpoint nhánh raw: xoá nó mà giữ data/lake/raw/kafka_* thì Spark"
	@echo "bỏ qua các batch mới (trùng số batch cũ) → mất dữ liệu raw mà không báo lỗi."
	@echo "Nhánh raw đã đặt failOnDataLoss=false nên tự đọc tiếp, không cần reset."
	$(COMPOSE) stop spark-stream
	rm -rf checkpoints/events checkpoints/orders
	@echo "→ Đã xoá checkpoint nhánh mart. Chạy lại: make stream"

produce: ## Phát CSV vào Kafka (RATE=1000 TOPIC=both ANON=skip). Ctrl+C để dừng
	$(COMPOSE) --profile producer run --rm producer \
		python replay.py --rate $(RATE) --topic $(TOPIC) --anonymous $(ANON)

raw-count: ## Đếm số bản tin đã chép vào tầng raw (Parquet) theo topic và ngày nhận (chạy sau stream-stop)
	$(SPARK_SUBMIT) /app/raw_count.py

## ── 5. Phân tích ─────────────────────────────────────────────

features: ## Xây bảng customer_features (FRACTION=1.0)
	$(SPARK_SUBMIT) /app/build_features.py --fraction $(FRACTION)

kmeans: ## Chạy K-means, ghi customer_segments (FRACTION=1.0 K=auto)
	$(SPARK_SUBMIT) /app/kmeans_customers.py --fraction $(FRACTION) --k $(K)

funnel: db-init ## Phễu theo phiên từ tầng raw → PostgreSQL (chạy sau stream-stop)
	$(SPARK_SUBMIT) /app/build_funnel.py

quality: db-init ## Đối soát raw với mart, đếm bản ghi bị loại (chạy sau stream-stop)
	SPARK_DRIVER_MEM_LIMIT=1280m $(SPARK_SUBMIT) --driver-memory 640m --conf spark.sql.shuffle.partitions=32 /app/data_quality.py

## ── 6. Hiển thị ──────────────────────────────────────────────

export: ## Đẩy metrics, segments, sales sang Elasticsearch
	$(COMPOSE) --profile exporter run --rm exporter

live: ## Trang Vận hành tự cập nhật (INTERVAL=10 giây). Ctrl+C để dừng
	OPS_LIVE=1 $(PYTHON) export/build_dashboard.py
	@echo "→ Mở http://localhost:5601/app/dashboards#/view/thelook-ops"
	$(COMPOSE) --profile exporter run --rm -e LIVE_INTERVAL=$(INTERVAL) exporter

dashboard: ## Tạo data view và dashboard Kibana (cần make host-deps)
	$(PYTHON) export/build_dashboard.py

analytics: features kmeans export dashboard ## Chạy liền: features → kmeans → export → dashboard

## ── 7. Đo hiệu năng ──────────────────────────────────────────

bench: ## Đo stream, batch, K-means (bỏ phần so sánh worker)
	RAW_ENABLED=$(RAW) $(PYTHON) perf/bench.py --skip-worker-compare
	@$(MAKE) --no-print-directory export

bench-full: ## Đo đầy đủ, gồm 1 vs 2 worker và speedup theo cỡ dữ liệu
	RAW_ENABLED=$(RAW) $(PYTHON) perf/bench.py
	@$(MAKE) --no-print-directory export

PINNED := COMPOSE_FILE=docker-compose.yml:docker-compose.bench.yml

bench-workers: ## Đo 1 vs 2 worker, mỗi worker ghim một CPU riêng (tạm tắt stream)
	$(PINNED) $(COMPOSE) up -d $(INFRA)
	@sleep 45
	$(PINNED) $(PYTHON) perf/bench.py --only-worker-compare --pinned --repeats 5; rc=$$?; \
	$(COMPOSE) up -d $(INFRA); exit $$rc
	@$(MAKE) --no-print-directory export

bench-scale: ## Đo speedup 2 worker khi dữ liệu tăng 375 MB → 6 GB (tạm tắt stream)
	$(PYTHON) perf/bench.py --only-scale --repeats 5
	@$(MAKE) --no-print-directory export

## ── 8. Kiểm thử ──────────────────────────────────────────────

test: db-init ## Chạy test: lấy mẫu, phễu, câu upsert mart, producer, bench (cần make up)
	$(COMPOSE) run --rm -T -v ./tests:/tests -e PYTHONWARNINGS=ignore::ResourceWarning \
		spark-stream spark-submit --master local[2] /tests/test_spark.py
	$(COMPOSE) --profile producer run --rm -T -v ./tests:/tests -v ./producer:/app producer \
		python /tests/test_producer.py
	$(PYTHON) -m unittest -v tests/test_host.py
