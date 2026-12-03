-- PostgreSQL source table
CREATE TABLE IF NOT EXISTS public.orders (
    id          BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    total_cents BIGINT NOT NULL,
    status      TEXT NOT NULL
);

-- ClickHouse append-only changelog target table
CREATE TABLE IF NOT EXISTS analytics.orders_changelog
(
    id           Int64,
    customer_id  Nullable(Int64),
    total_cents  Nullable(Int64),
    status       Nullable(String),

    _op          LowCardinality(String),
    _lsn         UInt64,
    _commit_lsn  UInt64,
    _xid         UInt32,
    _event_time  DateTime64(6, 'UTC'),
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(_event_time)
ORDER BY (_event_time, id, _lsn);
