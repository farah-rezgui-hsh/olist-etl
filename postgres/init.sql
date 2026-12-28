CREATE SCHEMA staging;
CREATE SCHEMA mart;
CREATE SCHEMA etl;
CREATE SCHEMA quality;

-- etl: Steuerung und Monitoring
CREATE TABLE etl.batches (
    batch_id      TEXT PRIMARY KEY,                 -- z. B. 20170101_20170107
    period_start  DATE NOT NULL,
    period_end    DATE NOT NULL,
    released_at   TIMESTAMPTZ NOT NULL,             -- wann die Quelle die Woche geliefert hat
    status        TEXT NOT NULL DEFAULT 'new',      -- new | processing | done | failed
    rows_in       INT,
    rows_rejected INT,
    processed_at  TIMESTAMPTZ,                      -- wann die Woche im Dashboard ankam
    run_id        TEXT
);

CREATE TABLE etl.runs (
    run_id            TEXT PRIMARY KEY,
    started_at        TIMESTAMPTZ NOT NULL,
    finished_at       TIMESTAMPTZ,
    status            TEXT NOT NULL,                -- running | success | failed
    batches           INT DEFAULT 0,
    rows_in           INT DEFAULT 0,
    rows_rejected     INT DEFAULT 0,
    dq_checks_failed  INT DEFAULT 0,
    runtime_s         NUMERIC(10,2),
    max_freshness_s   NUMERIC(10,2)
);

CREATE TABLE etl.master_loads (
    table_name    TEXT PRIMARY KEY,
    rows_read     INT,
    rows_loaded   INT,
    rows_rejected INT,
    note          TEXT,
    loaded_at     TIMESTAMPTZ DEFAULT now()
);

-- quality: Quarantäne und Prüfergebnisse
CREATE TABLE quality.rejected_rows (
    id           BIGSERIAL PRIMARY KEY,
    batch_id     TEXT,
    source       TEXT NOT NULL,
    reason       TEXT NOT NULL,
    raw_data     JSONB,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_rejected_batch ON quality.rejected_rows(batch_id);

CREATE TABLE quality.dq_results (
    id           BIGSERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL,
    check_name   TEXT NOT NULL,
    layer        TEXT NOT NULL,                     -- staging | mart
    severity     TEXT NOT NULL,                     -- critical | warn
    passed       BOOLEAN NOT NULL,
    failed_rows  INT NOT NULL,
    checked_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- staging: gesäuberte Daten
CREATE TABLE staging.categories (
    category_name     TEXT PRIMARY KEY,
    category_name_en  TEXT
);

CREATE TABLE staging.products (
    product_id     TEXT PRIMARY KEY,
    category_name  TEXT,
    weight_g       NUMERIC,
    length_cm      NUMERIC,
    height_cm      NUMERIC,
    width_cm       NUMERIC,
    photos_qty     INT
);

CREATE TABLE staging.sellers (
    seller_id        TEXT PRIMARY KEY,
    zip_code_prefix  TEXT,
    city             TEXT,
    state            CHAR(2)
);

CREATE TABLE staging.geo_zip (
    zip_code_prefix  TEXT PRIMARY KEY,
    lat              DOUBLE PRECISION,
    lng              DOUBLE PRECISION,
    city             TEXT,
    state            CHAR(2)
);

CREATE TABLE staging.customers (
    customer_id         TEXT PRIMARY KEY,          -- bei Olist neu pro Bestellung
    customer_unique_id  TEXT NOT NULL,             -- der echte Kunde
    zip_code_prefix     TEXT,
    city                TEXT,
    state               CHAR(2),
    batch_id            TEXT NOT NULL
);

CREATE TABLE staging.orders (
    order_id               TEXT PRIMARY KEY,
    customer_id            TEXT NOT NULL,
    order_status           TEXT NOT NULL,
    purchase_ts            TIMESTAMP NOT NULL,
    approved_at            TIMESTAMP,
    delivered_carrier_at   TIMESTAMP,
    delivered_customer_at  TIMESTAMP,
    estimated_delivery_at  TIMESTAMP,
    batch_id               TEXT NOT NULL
);

CREATE TABLE staging.order_items (
    order_id       TEXT NOT NULL,
    order_item_id  INT NOT NULL,
    product_id     TEXT NOT NULL,
    seller_id      TEXT NOT NULL,
    price          NUMERIC(10,2) NOT NULL,
    freight_value  NUMERIC(10,2) NOT NULL,
    batch_id       TEXT NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE staging.payments (
    order_id            TEXT NOT NULL,
    payment_sequential  INT NOT NULL,
    payment_type        TEXT,
    installments        INT,
    payment_value       NUMERIC(10,2),
    batch_id            TEXT NOT NULL,
    PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE staging.reviews (
    review_id    TEXT NOT NULL,
    order_id     TEXT NOT NULL,
    score        SMALLINT,
    created_at   TIMESTAMP,
    batch_id     TEXT NOT NULL,
    PRIMARY KEY (review_id, order_id)
);

-- mart: Sternschema
CREATE TABLE mart.dim_date (
    date_key     INT PRIMARY KEY,                  -- yyyymmdd
    date         DATE NOT NULL UNIQUE,
    year         SMALLINT,
    quarter      SMALLINT,
    month        SMALLINT,
    month_name   TEXT,
    weekday      SMALLINT,
    is_weekend   BOOLEAN
);

-- SCD Typ 2: neue Version, wenn sich die Adresse eines Kunden aendert
CREATE TABLE mart.dim_customer (
    customer_sk         BIGSERIAL PRIMARY KEY,
    customer_unique_id  TEXT NOT NULL,
    zip_code_prefix     TEXT,
    city                TEXT,
    state               CHAR(2),
    valid_from          TIMESTAMP NOT NULL,
    valid_to            TIMESTAMP,                 -- NULL = aktuelle Version
    is_current          BOOLEAN NOT NULL
);
CREATE UNIQUE INDEX uq_dim_customer_current ON mart.dim_customer(customer_unique_id) WHERE is_current;
CREATE UNIQUE INDEX uq_dim_customer_version ON mart.dim_customer(customer_unique_id, valid_from);

CREATE TABLE mart.dim_product (
    product_sk     BIGSERIAL PRIMARY KEY,
    product_id     TEXT NOT NULL UNIQUE,
    category       TEXT NOT NULL,                  -- englischer Name, 'unknown' wenn leer
    weight_g       NUMERIC
);

CREATE TABLE mart.dim_seller (
    seller_sk   BIGSERIAL PRIMARY KEY,
    seller_id   TEXT NOT NULL UNIQUE,
    city        TEXT,
    state       CHAR(2)
);

-- Fakt: eine Zeile pro Bestellung
CREATE TABLE mart.fact_orders (
    order_id           TEXT PRIMARY KEY,
    customer_sk        BIGINT NOT NULL REFERENCES mart.dim_customer(customer_sk),
    purchase_date_key  INT NOT NULL REFERENCES mart.dim_date(date_key),
    purchase_ts        TIMESTAMP NOT NULL,
    order_status       TEXT NOT NULL,
    items_count        INT NOT NULL,
    items_value        NUMERIC(12,2) NOT NULL,
    freight_value      NUMERIC(12,2) NOT NULL,
    order_value        NUMERIC(12,2) NOT NULL,     -- Artikel + Versand
    payment_value      NUMERIC(12,2),
    delivery_days      NUMERIC(6,1),
    is_late            BOOLEAN,                    -- NULL wenn nicht geliefert
    review_score       NUMERIC(3,1),
    batch_id           TEXT NOT NULL,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_fact_orders_date  ON mart.fact_orders(purchase_date_key);
CREATE INDEX idx_fact_orders_batch ON mart.fact_orders(batch_id);

-- Fakt: eine Zeile pro Artikel
CREATE TABLE mart.fact_order_items (
    order_id           TEXT NOT NULL,
    order_item_id      INT NOT NULL,
    purchase_date_key  INT NOT NULL REFERENCES mart.dim_date(date_key),
    customer_sk        BIGINT NOT NULL REFERENCES mart.dim_customer(customer_sk),
    product_sk         BIGINT NOT NULL REFERENCES mart.dim_product(product_sk),
    seller_sk          BIGINT NOT NULL REFERENCES mart.dim_seller(seller_sk),
    price              NUMERIC(10,2) NOT NULL,
    freight_value      NUMERIC(10,2) NOT NULL,
    batch_id           TEXT NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);
CREATE INDEX idx_fact_items_product ON mart.fact_order_items(product_sk);

-- Kennzahlen: jede genau einmal definiert
CREATE VIEW mart.kpi_overview AS
SELECT
    COUNT(*) AS orders,
    SUM(order_value) FILTER (WHERE order_status NOT IN ('canceled','unavailable')) AS revenue,
    ROUND(AVG(order_value) FILTER (WHERE order_status NOT IN ('canceled','unavailable')), 2) AS avg_order_value,
    ROUND(100.0 * AVG(CASE WHEN is_late THEN 0 ELSE 1 END) FILTER (WHERE is_late IS NOT NULL), 1) AS on_time_rate,
    ROUND(AVG(review_score), 2) AS avg_review_score
FROM mart.fact_orders;

CREATE VIEW mart.v_revenue_month AS
SELECT date_trunc('month', f.purchase_ts)::date AS month, COUNT(*) AS orders, SUM(f.order_value) AS revenue
FROM mart.fact_orders f
WHERE f.order_status NOT IN ('canceled','unavailable')
GROUP BY 1;

CREATE VIEW mart.v_revenue_category AS
SELECT p.category, SUM(i.price) AS revenue, COUNT(DISTINCT i.order_id) AS orders
FROM mart.fact_order_items i
JOIN mart.dim_product p ON p.product_sk = i.product_sk
GROUP BY p.category;

CREATE VIEW mart.v_revenue_state AS
SELECT c.state, COUNT(*) AS orders, SUM(f.order_value) AS revenue, ROUND(AVG(f.delivery_days), 1) AS avg_delivery_days
FROM mart.fact_orders f
JOIN mart.dim_customer c ON c.customer_sk = f.customer_sk
WHERE f.order_status NOT IN ('canceled','unavailable')
GROUP BY c.state;

CREATE VIEW mart.v_late_vs_review AS
SELECT CASE WHEN is_late THEN 'late' ELSE 'on time' END AS delivery,
       ROUND(AVG(review_score), 2) AS avg_review_score, COUNT(*) AS orders
FROM mart.fact_orders
WHERE is_late IS NOT NULL AND review_score IS NOT NULL
GROUP BY 1;

-- Leserecht fuer Grafana (Least Privilege)
CREATE ROLE bi_reader LOGIN PASSWORD 'bi_reader';
GRANT USAGE ON SCHEMA mart, etl, quality TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA mart, etl, quality TO bi_reader;