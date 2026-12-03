-- PostgreSQL source table
CREATE TABLE IF NOT EXISTS public.users (
    id         BIGINT PRIMARY KEY,
    email      TEXT NOT NULL,
    full_name  TEXT,
    balance    NUMERIC(18, 2) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ClickHouse target table (ReplacingMergeTree)
CREATE TABLE IF NOT EXISTS analytics.users
(
    id           Int64,
    email        String,
    full_name    Nullable(String),
    balance      Decimal(18, 2),
    created_at   DateTime64(6, 'UTC'),

    _version     UInt64,
    _is_deleted  UInt8,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_version, _is_deleted)
ORDER BY (id);
