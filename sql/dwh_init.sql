CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS dw.dim_fact_transactions (
    transaction_id    VARCHAR(64) PRIMARY KEY,
    customer_id       VARCHAR(64) NOT NULL,
    outlet_code       VARCHAR(32) NOT NULL,
    amount            NUMERIC(14, 2) NOT NULL,
    currency          VARCHAR(8) NOT NULL,
    status            VARCHAR(24) NOT NULL,
    is_deleted        BOOLEAN NOT NULL DEFAULT FALSE,
    source_created_at TIMESTAMPTZ NOT NULL,
    source_updated_at TIMESTAMPTZ NOT NULL,
    deleted_at        TIMESTAMPTZ NULL,
    etl_loaded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    etl_run_id        VARCHAR(128) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.etl_watermark (
    pipeline_name    VARCHAR(100) PRIMARY KEY,
    last_updated_at  TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01T00:00:00Z',
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO dw.etl_watermark (pipeline_name, last_updated_at)
VALUES ('retail_transactions_etl', '1970-01-01T00:00:00Z')
ON CONFLICT (pipeline_name) DO NOTHING;

CREATE TABLE IF NOT EXISTS audit.soft_delete_log (
    audit_id         BIGSERIAL PRIMARY KEY,
    transaction_id   VARCHAR(64) NOT NULL,
    detected_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at_src   TIMESTAMPTZ NULL,
    etl_run_id       VARCHAR(128) NOT NULL,
    notes            TEXT NULL
);

-- Mencegah log soft delete duplikat saat baris yang sama terbaca ulang
-- (karena lookback window di DAG). NULLS NOT DISTINCT butuh PostgreSQL 15+.
CREATE UNIQUE INDEX IF NOT EXISTS uq_soft_delete_log
    ON audit.soft_delete_log (transaction_id, deleted_at_src) NULLS NOT DISTINCT;