CREATE TABLE IF NOT EXISTS transactions (
    transaction_id   VARCHAR(64) PRIMARY KEY,
    customer_id      VARCHAR(64) NOT NULL,
    outlet_code      VARCHAR(32) NOT NULL,
    amount           NUMERIC(14, 2) NOT NULL CHECK (amount >= 0),
    currency         VARCHAR(8) NOT NULL DEFAULT 'IDR',
    status           VARCHAR(24) NOT NULL DEFAULT 'COMPLETED',
    is_deleted       BOOLEAN NOT NULL DEFAULT FALSE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at       TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_transactions_updated_at ON transactions (updated_at);