# `go-pq-cdc-clickhouse`

A lightweight, high-throughput, Kafka-less PostgreSQL → ClickHouse Change Data Capture (CDC) connector library built on top of [`Trendyol/go-pq-cdc`](https://github.com/Trendyol/go-pq-cdc).

> [!NOTE]
> This is an independent, community-maintained connector. It is not affiliated with or endorsed by Trendyol. It follows the design of the official `go-pq-cdc-kafka` and `go-pq-cdc-elasticsearch` connectors.

```sh
go get github.com/osmanok/go-pq-cdc-clickhouse
```

## Features

- **Zero-Broker Architecture:** Streams directly from PostgreSQL logical replication (`pgoutput` v1/v2) and consistent initial snapshots into ClickHouse without Kafka, Debezium, or a JVM.
- **ClickHouse-Native Append-Only Model:** Translates OLTP `SNAPSHOT`, `INSERT`, `UPDATE`, and `DELETE` events into compressed native columnar batch `INSERT`s targeting `ReplacingMergeTree(_version, _is_deleted)` or `MergeTree` changelogs.
- **Contiguous Global LSN Watermark (`AckTracker`):** Never acknowledges a PostgreSQL LSN until every event at or before that LSN is durably written to ClickHouse across all concurrent per-table batchers.
- **Correctness Safeguards:**
  - Snapshot rows carry `_version = 0` so any WAL event (`uint64(LSN) > 0`) deterministically supersedes snapshot state.
  - Primary-key `UPDATE`s automatically split into a tombstone (`_is_deleted = 1`, `_version = LSN - 1`) for the old sorting key and an upsert (`_is_deleted = 0`, `_version = LSN`) for the new key, so the upsert wins in any write order. With `REPLICA IDENTITY FULL` every column is flagged as a key, so every `UPDATE` is split this way.
  - Configurable `toastPolicy` (`error`, `warn_and_skip`, `allow`) prevents silent TOAST column nulling when `REPLICA IDENTITY FULL` is not enabled.
  - Configurable `truncatePolicy` (`ignore`, `truncate_table`, `custom`) with an ordered per-table flush barrier before executing `TRUNCATE TABLE`.
  - `insert_deduplication_token` on every batch, kept across retries. A WAL batch's token derives from its LSN range. All snapshot rows share one LSN, so each snapshot batch gets a random token instead.

## Quickstart

### 1. Create ClickHouse Target Table

```sql
CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE analytics.users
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
```

> [!IMPORTANT]
> Never `PARTITION BY` a mutable column (e.g., `updated_at` or `status`) on a `ReplacingMergeTree` table. ClickHouse merges parts only within the same partition; if an `UPDATE` changes the partition key, old and new versions land in different partitions and will never deduplicate.

Query current state with `FINAL`:

```sql
SELECT id, email, full_name, balance
FROM analytics.users FINAL;
```

### 2. Embed in Go

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	chcdc "github.com/osmanok/go-pq-cdc-clickhouse"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	connector, err := chcdc.NewConnectorWithConfigFile(ctx, "config.yaml", nil)
	if err != nil {
		slog.Error("failed to create connector", "error", err)
		os.Exit(1)
	}
	defer func() { _ = connector.Close() }()

	if err := connector.Start(ctx); err != nil {
		slog.Error("connector exited with error", "error", err)
		os.Exit(1)
	}
}
```

See [example/simple-replacing](example/simple-replacing), [example/append-only-changelog](example/append-only-changelog), [example/custom-mapper](example/custom-mapper), [example/snapshot-and-cdc](example/snapshot-and-cdc), and [example/snapshot-only](example/snapshot-only) for full configurations and runnable programs.

### 3. Standalone Zero-Code CLI & DDL Generation

```bash
make build-cli
./bin/go-pq-cdc-clickhouse --config example/simple-replacing/config.yaml

# Generate ClickHouse CREATE TABLE (and optional Replicated / Distributed) DDL from PostgreSQL
./bin/go-pq-cdc-clickhouse generate-ddl --config example/simple-replacing/config.yaml --replicated --distributed --sharding-key "cityHash64(id)"
```

Or via Docker:

```bash
docker build -t go-pq-cdc-clickhouse .
docker run --rm -v $(pwd)/config.yaml:/config.yaml go-pq-cdc-clickhouse --config /config.yaml
```

## Schema Evolution, HTTP Protocol & Clustering

- **Protocols:** Native columnar (`protocol: "native"`, default) or HTTP (`protocol: "http"`) through the clickhouse-go HTTP client, with rows appended one at a time. Over HTTP only `gzip` and `none` compression apply; `lz4` and `zstd` fall back to `gzip`.
- **Schema Evolution (`clickhouse.schemaEvolution.mode`):**
  - `ignore` (default): skips unknown PG columns safely.
  - `strict`: fails fast on added or dropped columns.
  - `add_column`: automatically issues `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ... Nullable(...)` when new columns appear in PostgreSQL.
- **Opt-In Table Auto-Creation:** Set `autoCreateTable: true` on a `tableMapping` entry to create missing ClickHouse tables from PostgreSQL `pg_catalog` metadata at startup.
- **Clustered ClickHouse:** See [docs/clustered-clickhouse.md](docs/clustered-clickhouse.md) for `ON CLUSTER`, `ReplicatedReplacingMergeTree`, and `Distributed` table setups.

## Observability & Dead Letter Queue

- **Prometheus Metrics:** All `go_pq_cdc_clickhouse_*` sink metrics register automatically onto `go-pq-cdc`'s built-in `/metrics` endpoint (`cdc.metric.port`), including row throughput, batch sizes, flush duration, end-to-end lag, buffered bytes, ack watermark lag, retries, permanent errors, DLQ rows, PK update splits, and TOAST encounters.
- **Grafana & Alerts:** Import [grafana/dashboard.json](grafana/dashboard.json) and [grafana/alerts.yml](grafana/alerts.yml).
- **Dead Letter Queue (DLQ):** Set `clickhouse.retry.onPermanentError: "dlq"` and `clickhouse.dlq.enabled: true` (with `clickhouse.dlq.table`) to automatically create and route non-retryable mapping/write failures to ClickHouse without halting replication. DLQ rows contain the raw row payload, which may include personal data. They expire after `clickhouse.dlq.retentionDays` days: the default is 30, and `-1` turns expiry off. The TTL is set only when the connector creates the table; an existing DLQ table needs `ALTER TABLE ... MODIFY TTL`.

## Spill to SQS During ClickHouse Outages

When ClickHouse is unreachable the connector retries, the buffer fills, the listener stops, and the replication slot retains WAL until `max_slot_wal_keep_size` can invalidate it. With spill enabled, a long outage moves the backlog into an encrypted standard SQS queue instead: the slot keeps acknowledging, and the queue is drained into ClickHouse once it is back.

How it works:

- The circuit opens after `spill.after` of uninterrupted retryable write errors (it also works with `retry.maxAttempts: 0`). While it is open, batches go straight to the queue; a batch's WAL positions are acknowledged only after every one of its messages was accepted. If SQS is unreachable too, nothing is acknowledged and the normal backpressure applies.
- A ping every `spill.probeInterval` closes the circuit. The drainer then replays messages with the existing writer and deletes each one after its write. Replay is unordered and at-least-once, which `ReplacingMergeTree(_version, _is_deleted)` with `_version = LSN` makes safe.
- Permanent errors are never spilled (they keep `onPermanentError`), and neither are snapshot batches or values of types the codec does not carry (uuid, text/varchar, integer, bigint, boolean, numeric, double precision, timestamp, date, time, json/jsonb and their arrays); those batches keep retrying ClickHouse.
- A message that cannot be decoded or written stays in the queue and reaches the dead-letter queue through the queue's redrive policy. A message in the DLQ is data missing from ClickHouse: fix the cause, then move it back with `StartMessageMoveTask`.
- **TRUNCATE:** a TRUNCATE is not versioned, so rows replayed after it would reappear. If one arrives while the circuit is open or the queue is not empty, the connector stops with `ErrTruncateWhileSpilling`, without truncating or acknowledging it. Restart once ClickHouse is back; the drainer empties the queue and the TRUNCATE is received again (more than one restart can be needed while the queue drains).

Spill is **library-only** (the CLI refuses `spill.enabled`), and `syncMode: append_only` tables are refused, because their rows carry no version. The SQS transport is the separate module `github.com/osmanok/go-pq-cdc-clickhouse/spill/sqs`, so the library itself does not depend on the AWS SDK:

```go
queue, err := sqsspill.New(ctx, cfg.ClickHouse.Spill.QueueURL) // AWS default credential chain
if err != nil { ... }
connector, err := chcdc.NewConnector(ctx, cfg, nil, chcdc.WithSpillQueue(queue))
```

```yaml
clickhouse:
  spill:
    enabled: true
    queueURL: https://sqs.eu-west-1.amazonaws.com/111122223333/cdc-spill
    after: 2m              # retryable errors before the circuit opens
    probeInterval: 15s
    maxMessageBytes: 262144
    visibilityTimeout: 5m  # one message must be written within 80% of it
    drain:
      concurrency: 1
      waitTimeSeconds: 20
```

There are no credential fields. `sqsspill.New` refuses a FIFO queue, a queue without SSE-KMS and a queue without a redrive policy.

### Queue security setup

Spilled messages hold row data (personal and payment data included), and logs never contain it. Set up:

1. A standard queue and a DLQ, both with **SSE-KMS** (`KmsMasterKeyId`) and a redrive policy on the queue (`maxReceiveCount` of 10 or more, so a flapping ClickHouse does not push healthy messages to the DLQ). Default retention is 4 days; set it to cover your longest expected outage.
2. The connector role needs only `sqs:SendMessage`, `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:GetQueueAttributes` on the queue, plus `kms:GenerateDataKey` and `kms:Decrypt` on the key.
3. A **queue resource policy** that denies everyone except the connector role, so other IAM identities in the account cannot inject or read rows even with broad identity policies (add a break-glass role to the list if operators need access):

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Sid": "OnlyTheConnector",
    "Effect": "Deny",
    "Principal": "*",
    "Action": ["sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage"],
    "Resource": "arn:aws:sqs:eu-west-1:111122223333:cdc-spill",
    "Condition": {"StringNotEquals": {"aws:PrincipalArn": "arn:aws:iam::111122223333:role/cdc-connector"}}
  }]
}
```

4. A **KMS key policy** that grants `kms:GenerateDataKey` and `kms:Decrypt` only to that role (keep the account's key-administration statement).

The connector also checks every decoded message: schema version, size and row limits, the target table against `tableMapping`, the slot, and a token derived from the rows. That token detects corrupted or altered messages; it is not authentication. Signing messages (HMAC with a key outside the config) is a possible future option.

## `cdc.heartbeat` Is Not Supported

The connector refuses to start when `cdc.heartbeat.table` is set. `go-pq-cdc` acknowledges heartbeat rows itself, before the listener sees them. That acknowledgement confirms the WAL position past rows this connector is still buffering for ClickHouse, so a crash at that moment would lose those rows. Idle slots do not need a heartbeat: since `go-pq-cdc` v1.14 they advance on keepalives.

## Snapshot Failures & Re-Snapshot

> [!WARNING]
> `go-pq-cdc` marks a snapshot chunk completed as soon as its rows have been handed to the listener, and marks the whole snapshot job completed **before** it sends the snapshot `END` event. This connector buffers snapshot rows and writes the last batch of every table only on `END`. If the connector stops on a fatal error in that window, or the final flush fails, `go-pq-cdc` does not re-read those rows on restart. The snapshot is then incomplete.

The connector makes this visible. It does not hide it:

- Snapshot rows discarded after a fatal error are counted in `go_pq_cdc_clickhouse_snapshot_rows_dropped_total{schema,table}`. The first such row also logs an error.
- A failed final snapshot flush logs `final snapshot flush failed; the snapshot is incomplete and must be re-run`.

The counter is a lower bound. It does not include rows buffered in the batch whose write caused the fatal error. **Treat any fatal exit while a snapshot is running as an incomplete snapshot**, whatever the counter shows.

If that happens, re-run the snapshot. These steps follow `go-pq-cdc`'s `resnapshot` behaviour and have not been run end to end against this connector:

1. Stop the connector.
2. `TRUNCATE` the affected ClickHouse target tables. This removes rows that were deleted in PostgreSQL in the meantime; a snapshot only re-inserts rows that still exist.
3. Start the connector once with `cdc.snapshot.resnapshot: true`. `go-pq-cdc` then clears its snapshot metadata for the slot and snapshots again.
4. Set `resnapshot` back to `false` for later restarts.

## Development & Testing

```bash
# Unit tests with race detector
make test

# Linter
make lint

# Docker-based Testcontainers integration suite (PostgreSQL 16 + ClickHouse 24.8)
make test-integration
```

The integration suite (PostgreSQL 16, ClickHouse 24.8 and LocalStack SQS) is a separate Go module (`integration_test/go.mod`), and so is `spill/sqs`, so the library's own `go.mod` pulls in neither Testcontainers nor the AWS SDK.

## Compatibility

- Go 1.25+
- `go-pq-cdc` v1.14+
- Tested against PostgreSQL 16 and ClickHouse 24.8, including `ReplicatedReplacingMergeTree` and `Distributed` tables on a single-node Keeper cluster

## Contributing & Security

See [CONTRIBUTING.md](CONTRIBUTING.md). Please report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
