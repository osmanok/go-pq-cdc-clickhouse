# Clustered ClickHouse & HTTP Protocol Guide

## 1. Replicated & Distributed Topologies (`ON CLUSTER`)

In multi-node ClickHouse clusters backed by ClickHouse Keeper or ZooKeeper:

1. Use `ReplicatedReplacingMergeTree` (or `ReplicatedMergeTree` for `append_only`) for the local shard tables.
2. Create an accompanying `Distributed` table for cluster-wide queries.
3. Generate both DDLs automatically from PostgreSQL metadata:

```bash
go-pq-cdc-clickhouse generate-ddl \
  --config config.yaml \
  --replicated \
  --distributed \
  --sharding-key "cityHash64(id)"
```

### Example Cluster DDL

```sql
CREATE DATABASE IF NOT EXISTS analytics ON CLUSTER prod_cluster;

CREATE TABLE IF NOT EXISTS analytics.users ON CLUSTER prod_cluster
(
    id           Int64,
    email        String,
    full_name    Nullable(String),
    _version     UInt64,
    _is_deleted  UInt8,
    _ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/analytics/users', '{replica}', _version, _is_deleted)
ORDER BY (id);

CREATE TABLE IF NOT EXISTS analytics.users_distributed ON CLUSTER prod_cluster
AS analytics.users
ENGINE = Distributed(prod_cluster, analytics, users, cityHash64(id));
```

### Writing to Shards vs. Distributed Tables

- **Single-Shard Replicated Cluster:** Point `clickhouse.addresses` at one or more replicas of the shard and write directly to `analytics.users` (`ReplicatedReplacingMergeTree`). `insert_deduplication_token` deduplicates retries automatically via ClickHouse Keeper across all replicas.
- **Multi-Shard Cluster:** Target `analytics.users_distributed` (with `sharding_key` matching a deterministic expression of the PostgreSQL primary key, e.g. `cityHash64(id)`), so all versions and tombstones for a given PK always land on the **same shard** where `ReplacingMergeTree` merges them! Query via `SELECT * FROM analytics.users_distributed SETTINGS final = 1`.
  > [!IMPORTANT]
  > Never use `rand()` as the `Distributed` sharding key for a `ReplacingMergeTree` table — updates and deletes for the same PK would land on different shards and never deduplicate. Always shard by a deterministic hash of the primary key (e.g. `cityHash64(id)`).

---

## 2. HTTP Protocol (`protocol: "http"`)

When deploying behind HTTP L7 load balancers, proxies, or ClickHouse Cloud HTTP endpoints, switch `clickhouse.protocol` to `"http"`:

```yaml
clickhouse:
  addresses:
    - "https://clickhouse.internal:8443"
  protocol: "http"
  database: "analytics"
  username: "cdc_writer"
  password: "${CH_PASSWORD}"
  compression: "gzip" # gzip or none over HTTP; lz4 and zstd fall back to gzip
  dedupToken: true
  tls:
    enabled: true
```

Over HTTP the connector uses the same writer as over native, through the clickhouse-go HTTP client. Rows are appended one at a time and sent as a single request, with `async_insert=0` and `insert_deduplication_token`. HTTP `429`/`502`/`503`/`504` responses and retryable ClickHouse exception codes are retried. Throughput over HTTP is lower than native, which fills whole columns.
