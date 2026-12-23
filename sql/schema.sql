CREATE TABLE IF NOT EXISTS dim_category (
    category_key  VARCHAR(80)  PRIMARY KEY,
    category_name VARCHAR(120) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_book (
    book_id         VARCHAR(16)  PRIMARY KEY,
    title           VARCHAR(500) NOT NULL,
    category_key    VARCHAR(80)  NOT NULL REFERENCES dim_category (category_key),
    rating          SMALLINT CHECK (rating BETWEEN 1 AND 5),
    product_url     VARCHAR(500),
    first_seen_date DATE NOT NULL,
    last_seen_date  DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_price_snapshot (
    book_id       VARCHAR(16) NOT NULL REFERENCES dim_book (book_id),
    snapshot_date DATE        NOT NULL,
    price_gbp     NUMERIC(8, 2) NOT NULL CHECK (price_gbp > 0),
    in_stock      SMALLINT    NOT NULL,
    PRIMARY KEY (book_id, snapshot_date)
);

CREATE INDEX IF NOT EXISTS idx_fact_snapshot_date ON fact_price_snapshot (snapshot_date);
CREATE INDEX IF NOT EXISTS idx_book_category ON dim_book (category_key);

CREATE TABLE IF NOT EXISTS pipeline_run (
    run_id         VARCHAR(36) PRIMARY KEY,
    snapshot_date  DATE        NOT NULL,
    source         VARCHAR(20) NOT NULL,
    rows_extracted INTEGER,
    rows_loaded    INTEGER,
    rows_rejected  INTEGER,
    status         VARCHAR(10) NOT NULL,
    error_message  TEXT,
    started_at     TIMESTAMP   NOT NULL,
    finished_at    TIMESTAMP
);
