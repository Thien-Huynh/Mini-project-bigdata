-- =============================================================
-- TheLook Data Mart — schema dạng sao
-- Chạy: psql -U thelook -d thelook_mart -f mart.sql
-- =============================================================

-- Dimension: khách hàng
CREATE TABLE IF NOT EXISTS dim_user (
    user_id          BIGINT PRIMARY KEY,
    age              INT,
    gender           VARCHAR(20),
    country          VARCHAR(100),
    state            VARCHAR(100),
    city             VARCHAR(100),
    traffic_source   VARCHAR(100),
    created_at       TIMESTAMP
);

-- Dimension: sản phẩm
CREATE TABLE IF NOT EXISTS dim_product (
    product_id              BIGINT PRIMARY KEY,
    category                VARCHAR(100),
    brand                   VARCHAR(100),
    department              VARCHAR(100),
    name                    VARCHAR(255),
    cost                    NUMERIC(12,2),
    retail_price            NUMERIC(12,2),
    distribution_center_id  BIGINT
);

-- Dimension: kho phân phối (10 kho, có toạ độ)
CREATE TABLE IF NOT EXISTS dim_distribution_center (
    distribution_center_id  BIGINT PRIMARY KEY,
    name                    VARCHAR(100),
    latitude                DOUBLE PRECISION,
    longitude               DOUBLE PRECISION
);

-- Dimension: ngày
CREATE TABLE IF NOT EXISTS dim_date (
    date_key   INT PRIMARY KEY,   -- YYYYMMDD
    full_date  DATE,
    year       INT,
    month      INT,
    day        INT,
    quarter    INT,
    weekday    INT                -- theo Spark dayofweek: 1=CN, 2=T2, ..., 7=T7
);

-- Fact: một dòng = một món hàng trong đơn
CREATE TABLE IF NOT EXISTS fact_order_item (
    order_item_id  BIGINT PRIMARY KEY,
    order_id       BIGINT,
    user_id        BIGINT REFERENCES dim_user(user_id),
    product_id     BIGINT REFERENCES dim_product(product_id),
    date_key       INT REFERENCES dim_date(date_key),
    status         VARCHAR(50),
    sale_price     NUMERIC(12,2),
    is_returned    BOOLEAN DEFAULT FALSE,
    created_at     TIMESTAMP,
    shipped_at     TIMESTAMP,
    delivered_at   TIMESTAMP,
    returned_at    TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_foi_user    ON fact_order_item(user_id);
CREATE INDEX IF NOT EXISTS idx_foi_date    ON fact_order_item(date_key);
CREATE INDEX IF NOT EXISTS idx_foi_status  ON fact_order_item(status);

-- Fact: một dòng = một đơn vị hàng nhập kho (batch_load.py, từ inventory_items.csv).
-- sold_at rỗng = còn trong kho. Giá bán và danh mục lấy từ dim_product.
CREATE TABLE IF NOT EXISTS fact_inventory_item (
    inventory_item_id       BIGINT PRIMARY KEY,
    product_id              BIGINT REFERENCES dim_product(product_id),
    distribution_center_id  BIGINT REFERENCES dim_distribution_center(distribution_center_id),
    created_at              TIMESTAMP,   -- lúc nhập kho
    sold_at                 TIMESTAMP,   -- lúc bán, NULL nếu chưa bán
    cost                    NUMERIC(12,2)
);

CREATE INDEX IF NOT EXISTS idx_fii_dc      ON fact_inventory_item(distribution_center_id);
CREATE INDEX IF NOT EXISTS idx_fii_product ON fact_inventory_item(product_id);

-- Fact: hành vi click mỗi khách mỗi ngày (gom từ stream events)
CREATE TABLE IF NOT EXISTS fact_user_day (
    user_id      BIGINT,
    event_date   DATE,
    sessions     INT DEFAULT 0,
    views        INT DEFAULT 0,
    add_to_cart  INT DEFAULT 0,
    purchases    INT DEFAULT 0,
    PRIMARY KEY (user_id, event_date)
);

CREATE INDEX IF NOT EXISTS idx_fud_date ON fact_user_day(event_date);

-- Hỗ trợ cập nhật fact_user_day idempotent (stream_app.py):
--   event_seen        event đã cộng vào fact_user_day → replay/retry không cộng lại
--   user_day_session  session đã đếm cho user-ngày → session trải qua nhiều
--                     micro-batch chỉ được đếm một lần
CREATE TABLE IF NOT EXISTS event_seen (
    event_id     BIGINT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS user_day_session (
    user_id      BIGINT,
    event_date   DATE,
    session_id   VARCHAR(100),
    PRIMARY KEY (user_id, event_date, session_id)
);

-- Staging cho stream_app.py: executor ghi song song bằng JDBC, driver upsert
-- từ đây sang fact. UNLOGGED vì dữ liệu tạm, TRUNCATE mỗi micro-batch.
CREATE UNLOGGED TABLE IF NOT EXISTS stg_events (
    event_id     BIGINT,
    user_id      BIGINT,
    event_date   DATE,
    session_id   VARCHAR(100),
    event_type   VARCHAR(50)
);

CREATE UNLOGGED TABLE IF NOT EXISTS stg_order_items (
    order_item_id  BIGINT,
    order_id       BIGINT,
    user_id        BIGINT,
    product_id     BIGINT,
    date_key       INT,
    status         VARCHAR(50),
    sale_price     NUMERIC(12,2),
    is_returned    BOOLEAN,
    created_at     TIMESTAMP,
    returned_at    TIMESTAMP,
    emitted_at     TIMESTAMP       -- lúc producer gửi; trùng món trong một batch thì giữ bản mới nhất
);
ALTER TABLE stg_order_items ADD COLUMN IF NOT EXISTS emitted_at TIMESTAMP;

-- Feature khách hàng cho K-means
CREATE TABLE IF NOT EXISTS customer_features (
    user_id        BIGINT PRIMARY KEY,
    recency        INT,            -- số ngày từ đơn cuối đến ngày max dataset
    frequency      INT,            -- số đơn không huỷ (= "số đơn" trên dashboard)
    monetary       NUMERIC(14,2),  -- doanh thu thuần: bỏ món huỷ và món đã trả
    return_rate    NUMERIC(6,4),   -- món đã trả / món không huỷ
    sessions       INT,
    views          INT,
    add_to_cart    INT,
    purchases      INT
);

-- Kết quả phân nhóm K-means
CREATE TABLE IF NOT EXISTS customer_segments (
    user_id        BIGINT PRIMARY KEY,
    cluster_id     INT,
    distance       NUMERIC(14,6)   -- khoảng cách tới tâm cụm
);

-- Chỉ số pipeline (dùng bởi to_es.py và bench.py)
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id              SERIAL PRIMARY KEY,
    recorded_at     TIMESTAMP DEFAULT now(),
    job_name        VARCHAR(100),
    rate_rps        INT,            -- tốc độ producer (bản ghi/giây)
    throughput_rps  NUMERIC(12,2),  -- thực tế Spark xử lý
    avg_latency_ms  NUMERIC(12,2),  -- trung bình emitted_at -> processed_at
    duration_sec    NUMERIC(12,2),
    num_workers     INT,
    data_fraction   NUMERIC(4,2)
);

-- Phễu chuyển đổi theo phiên, build_funnel.py tính từ tầng raw (gồm cả khách ẩn danh)
CREATE TABLE IF NOT EXISTS funnel_sessions (
    month             DATE,
    traffic_source    TEXT,
    visitor           TEXT,
    sessions          BIGINT,
    view_sessions     BIGINT,
    cart_sessions     BIGINT,
    purchase_sessions BIGINT,
    bought_sessions   BIGINT       -- phiên có mua, kể cả khi thiếu bước xem / giỏ
);
ALTER TABLE funnel_sessions ADD COLUMN IF NOT EXISTS bought_sessions BIGINT;

CREATE TABLE IF NOT EXISTS funnel_coverage (
    built_at      TIMESTAMP,
    raw_messages  BIGINT,
    unique_events BIGINT,
    sessions      BIGINT,
    first_day     DATE,
    last_day      DATE
);

-- Chất lượng dữ liệu, data_quality.py tính từ tầng raw và mart
CREATE TABLE IF NOT EXISTS dq_rejections (
    topic     TEXT,
    reason    TEXT,
    messages  BIGINT,
    records   BIGINT
);

CREATE TABLE IF NOT EXISTS dq_reconciliation (
    topic              TEXT,
    raw_messages       BIGINT,
    unique_records     BIGINT,
    duplicate_messages BIGINT,
    valid_records      BIGINT,
    expected_in_mart   BIGINT,
    in_mart            BIGINT,
    missing            BIGINT,
    extra              BIGINT,
    mismatched         BIGINT,
    sample_fraction    DOUBLE PRECISION,
    last_kafka_ts      TIMESTAMP,
    built_at           TIMESTAMP
);
