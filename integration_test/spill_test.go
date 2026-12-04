//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/docker/docker/client"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	clickhousecdc "github.com/osmanok/go-pq-cdc-clickhouse"
	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/osmanok/go-pq-cdc-clickhouse/metric"
	sqsspill "github.com/osmanok/go-pq-cdc-clickhouse/spill/sqs"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcch "github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Dummy LocalStack credentials; not secrets.
const (
	lsRegion  = "us-east-1"
	lsAccount = "000000000000"
)

var (
	localStackOnce     sync.Once
	localStackEndpoint string
	localStackHost     string
	localStackPort     string
	localStackErr      error
)

// startLocalStack starts one LocalStack container for all spill tests.
func startLocalStack(t *testing.T) {
	t.Helper()
	localStackOnce.Do(func() {
		// Generous: the first pull of the ~1 GB image can take minutes.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		// A plain container: SQS needs no Docker socket mount, which the
		// localstack module adds and which some Docker runtimes cannot serve.
		c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
			ContainerRequest: testcontainers.ContainerRequest{
				Image:        "localstack/localstack:4.4",
				ExposedPorts: []string{"4566/tcp"},
				Env:          map[string]string{"SERVICES": "sqs,kms", "LOCALSTACK_HOST": "localhost"},
				WaitingFor: wait.ForAll(
					wait.ForLog("Ready."),
					wait.ForListeningPort("4566/tcp"),
				).WithDeadline(2 * time.Minute),
			},
			Started: true,
		})
		if err != nil {
			localStackErr = err
			return
		}
		host, err := c.Host(ctx)
		if err != nil {
			localStackErr = err
			return
		}
		port, err := c.MappedPort(ctx, "4566/tcp")
		if err != nil {
			localStackErr = err
			return
		}
		localStackHost, localStackPort = host, port.Port()
		localStackEndpoint = fmt.Sprintf("http://%s:%s", host, port.Port())
	})
	require.NoError(t, localStackErr, "start LocalStack")
	// The connector uses the default credential chain and endpoint resolution.
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", lsRegion)
	t.Setenv("AWS_ENDPOINT_URL_SQS", localStackEndpoint)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

type spillEnv struct {
	ctx      context.Context
	table    string
	pg       *pgxpool.Pool
	ch       *tcch.ClickHouseContainer
	chConn   driver.Conn
	docker   *client.Client
	sqs      *awssqs.Client
	queueURL string
	dlqURL   string
	cfg      config.Config
	metrics  *metric.Metrics
	types    *typeRecorder
}

func newSpillEnv(t *testing.T) *spillEnv {
	t.Helper()
	startLocalStack(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)

	chc, err := startClickHouseContainer(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		termCtx, termCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer termCancel()
		_ = chc.Terminate(termCtx)
	})
	chHost, err := chc.ConnectionHost(ctx)
	require.NoError(t, err)

	dockerCli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	require.NoError(t, err)
	t.Cleanup(func() { _ = dockerCli.Close() })

	e := &spillEnv{
		ctx:     ctx,
		table:   nextID("spill"),
		pg:      openPGPool(ctx, t),
		ch:      chc,
		chConn:  openCHConn(ctx, t, chHost),
		docker:  dockerCli,
		metrics: metric.New(),
		types:   &typeRecorder{seen: map[string]string{}},
		sqs: awssqs.New(awssqs.Options{
			Region:       lsRegion,
			Credentials:  aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider("test", "test", "")),
			BaseEndpoint: aws.String(localStackEndpoint),
		}),
	}
	e.createTables(t)
	e.createQueues(t)

	e.cfg = baseCDCConfig(t, e.table, publication.ReplicaIdentityFull)
	e.cfg.ClickHouse.Addresses = []string{chHost}
	e.cfg.ClickHouse.DialTimeout = time.Second
	e.cfg.ClickHouse.ReadTimeout = 2 * time.Second
	e.cfg.ClickHouse.Retry.InitialInterval = 100 * time.Millisecond
	e.cfg.ClickHouse.Retry.MaxInterval = 500 * time.Millisecond
	e.cfg.ClickHouse.Batch.SizeLimit = 20
	e.cfg.ClickHouse.TruncatePolicy = config.TruncatePolicyTruncateTable
	e.cfg.ClickHouse.Spill = config.SpillConfig{
		Enabled:           true,
		QueueURL:          e.queueURL,
		After:             2 * time.Second,
		ProbeInterval:     time.Second,
		MaxMessageBytes:   4096,
		VisibilityTimeout: 10 * time.Second,
		Drain:             config.SpillDrainConfig{Concurrency: 1, WaitTimeSeconds: 1},
	}
	e.cfg.SetDefault()
	// The suite's PostgreSQL allows 20 replication slots; free this one once
	// the connector has stopped so later tests can create theirs.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		slot, pub := e.cfg.CDC.Slot.Name, e.cfg.CDC.Publication.Name
		for ctx.Err() == nil {
			var active *bool
			err := e.pg.QueryRow(ctx, `SELECT active FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&active)
			if err != nil || (active != nil && !*active) {
				_, _ = e.pg.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, slot)
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		_, _ = e.pg.Exec(ctx, fmt.Sprintf(`DROP PUBLICATION IF EXISTS %q`, pub))
	})
	return e
}

func (e *spillEnv) createTables(t *testing.T) {
	t.Helper()
	_, err := e.pg.Exec(e.ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id          bigint PRIMARY KEY,
			ref         uuid,
			refs        uuid[]    NOT NULL,
			name        varchar(100),
			note        text,
			tags        varchar[] NOT NULL,
			qty         integer,
			total       bigint,
			serial_no   serial,
			nums        integer[] NOT NULL,
			active      boolean,
			price       numeric(12, 2),
			score       double precision,
			created_at  timestamp,
			birthday    date,
			opens_at    time,
			doc         json,
			meta        jsonb
		)`, e.table))
	require.NoError(t, err)

	require.NoError(t, e.chConn.Exec(e.ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id          Int64,
			ref         Nullable(UUID),
			refs        Array(UUID),
			name        Nullable(String),
			note        Nullable(String),
			tags        Array(String),
			qty         Nullable(Int32),
			total       Nullable(Int64),
			serial_no   Int32,
			nums        Array(Int32),
			active      Nullable(Bool),
			price       Nullable(Decimal(12, 2)),
			score       Nullable(Float64),
			created_at  Nullable(DateTime64(6, 'UTC')),
			birthday    Nullable(Date32),
			opens_at    Nullable(String),
			doc         Nullable(String),
			meta        Nullable(String),
			_version    UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY id`, chDB, e.table)))
}

// createQueues creates an SSE-KMS queue whose redrive policy moves a message
// to the DLQ after five receives. Every interrupted delivery counts, so the
// value must leave room for an outage and a restart (the README recommends 10+).
func (e *spillEnv) createQueues(t *testing.T) {
	t.Helper()
	dlqName, queueName := e.table+"_dlq", e.table
	dlq, err := e.sqs.CreateQueue(e.ctx, &awssqs.CreateQueueInput{QueueName: aws.String(dlqName)})
	require.NoError(t, err)
	attrs, err := e.sqs.GetQueueAttributes(e.ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl: dlq.QueueUrl, AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
	})
	require.NoError(t, err)
	_, err = e.sqs.CreateQueue(e.ctx, &awssqs.CreateQueueInput{
		QueueName: aws.String(queueName),
		Attributes: map[string]string{
			"KmsMasterKeyId":    "alias/aws/sqs",
			"VisibilityTimeout": "10",
			"RedrivePolicy":     fmt.Sprintf(`{"deadLetterTargetArn":%q,"maxReceiveCount":"5"}`, attrs.Attributes["QueueArn"]),
		},
	})
	require.NoError(t, err)
	// A loopback URL: the configuration allows plain http only for loopback hosts.
	e.queueURL = fmt.Sprintf("http://%s:%s/%s/%s", localStackHost, localStackPort, lsAccount, queueName)
	e.dlqURL = fmt.Sprintf("http://%s:%s/%s/%s", localStackHost, localStackPort, lsAccount, dlqName)
}

// typeRecorder records the Go type go-pq-cdc decoded for each column, to
// check the codec's type list against a real PostgreSQL 16.
type typeRecorder struct {
	mu   sync.Mutex
	seen map[string]string
}

func (r *typeRecorder) record(values map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for col, v := range values {
		if _, done := r.seen[col]; done || v == nil {
			continue
		}
		name := fmt.Sprintf("%T", v)
		if arr, ok := v.([]any); ok {
			if len(arr) == 0 {
				continue // wait for a non-empty array to learn the element type
			}
			name += " of " + fmt.Sprintf("%T", arr[0])
		}
		r.seen[col] = name
	}
}

func (r *typeRecorder) snapshot() map[string]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]string, len(r.seen))
	for k, v := range r.seen {
		out[k] = v
	}
	return out
}

func (e *spillEnv) start(t *testing.T, ctx context.Context) (<-chan error, func()) {
	t.Helper()
	q, err := sqsspill.New(ctx, e.queueURL)
	require.NoError(t, err)
	cfg := e.cfg
	base := chcdc.DefaultMapperWithMetrics(&cfg.ClickHouse, logger.NewSlog(0), e.metrics)
	mapper := func(ev *chcdc.Message) ([]clickhouse.Action, error) {
		e.types.record(ev.NewData)
		return base(ev)
	}
	_, errCh, stop := startConnectorAsync(ctx, t, cfg, mapper,
		clickhousecdc.WithSpillQueue(q), clickhousecdc.WithMetrics(e.metrics))
	return errCh, stop
}

func (e *spillEnv) pauseClickHouse(t *testing.T) {
	t.Helper()
	require.NoError(t, e.docker.ContainerPause(e.ctx, e.ch.GetContainerID()))
	t.Cleanup(func() { _ = e.docker.ContainerUnpause(context.Background(), e.ch.GetContainerID()) })
}

func (e *spillEnv) unpauseClickHouse(t *testing.T) {
	t.Helper()
	require.NoError(t, e.docker.ContainerUnpause(e.ctx, e.ch.GetContainerID()))
}

func (e *spillEnv) queueDepth(t *testing.T, url string) int {
	t.Helper()
	out, err := e.sqs.GetQueueAttributes(e.ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl: aws.String(url),
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameApproximateNumberOfMessages,
			types.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
		},
	})
	require.NoError(t, err)
	total := 0
	for _, v := range out.Attributes {
		n, err := strconv.Atoi(v)
		require.NoError(t, err)
		total += n
	}
	return total
}

// exec runs sql with {t} replaced by the test table.
func (e *spillEnv) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := e.pg.Exec(e.ctx, strings.ReplaceAll(sql, "{t}", "public."+e.table), args...)
	require.NoError(t, err)
}

// insertRows inserts rows [from, to) covering every column type.
func (e *spillEnv) insertRows(t *testing.T, from, to int) {
	t.Helper()
	for id := from; id < to; id++ {
		nullable := id%7 == 0
		var ref, name, note, qty, total, active, price, score, created, birthday, opens, doc, meta any
		if !nullable {
			ref = fmt.Sprintf("00000000-0000-4000-8000-%012d", id)
			name = fmt.Sprintf("name %d ğüş", id)
			note = strings.Repeat("n", id%40) + `"quoted" \ back`
			qty = int32(id * -3)
			total = int64(id) * 1_000_000_007
			active = id%2 == 0
			price = fmt.Sprintf("%d.%02d", id*13, id%100)
			score = float64(id) / 3
			created = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(id) * 1234567 * time.Microsecond)
			birthday = time.Date(1990+id%30, time.Month(1+id%12), 1+id%28, 0, 0, 0, 0, time.UTC)
			opens = fmt.Sprintf("%02d:%02d:%02d.%06d", id%24, id%60, (id*7)%60, id*31)
			doc = fmt.Sprintf(`{ "id": %d,  "items": [1, "two", null, {"x": true}] }`, id)
			meta = fmt.Sprintf(`{"n": %d.5, "tags": ["a", "b"], "nested": {"k": "v%d"}}`, id, id)
		}
		_, err := e.pg.Exec(e.ctx, fmt.Sprintf(`
			INSERT INTO public.%s (id, ref, refs, name, note, tags, qty, total, nums, active, price, score, created_at, birthday, opens_at, doc, meta)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)`, e.table),
			id, ref,
			[]string{fmt.Sprintf("00000000-0000-4000-9000-%012d", id), fmt.Sprintf("00000000-0000-4000-a000-%012d", id)},
			name, note, []string{"t" + strconv.Itoa(id), "", "çöp"}, qty, total, []int32{int32(id), -1, 0},
			active, price, score, created, birthday, opens, doc, meta)
		require.NoError(t, err)
	}
}

// mutate runs updates, deletes and re-inserts, including several changes to
// the same key and a primary key change, so an unordered replay must rely on
// the row version to reach the right state.
func (e *spillEnv) mutate(t *testing.T) {
	t.Helper()
	for round := 1; round <= 3; round++ {
		e.exec(t, `UPDATE {t} SET name = $1, price = price + $2, meta = jsonb_set(meta, '{round}', to_jsonb($2::int)) WHERE id % 2 = 0`,
			fmt.Sprintf("round %d", round), round)
	}
	e.exec(t, `UPDATE {t} SET tags = ARRAY['x','y'], nums = '{}', refs = '{}', doc = NULL WHERE id % 3 = 0`)
	e.exec(t, `DELETE FROM {t} WHERE id % 5 = 0`)
	e.exec(t, `UPDATE {t} SET id = id + 1000 WHERE id = 7`)
	// Delete and re-insert the same key, then update it again.
	e.exec(t, `DELETE FROM {t} WHERE id = 11`)
	e.insertRows(t, 11, 12)
	e.exec(t, `UPDATE {t} SET name = 'final' WHERE id = 11`)
}

func (e *spillEnv) confirmedFlushPast(t *testing.T, lsn string) bool {
	t.Helper()
	var past bool
	err := e.pg.QueryRow(e.ctx, `SELECT confirmed_flush_lsn >= $2::pg_lsn FROM pg_replication_slots WHERE slot_name = $1`,
		e.cfg.CDC.Slot.Name, lsn).Scan(&past)
	return err == nil && past
}

func (e *spillEnv) currentWAL(t *testing.T) string {
	t.Helper()
	var lsn string
	require.NoError(t, e.pg.QueryRow(e.ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&lsn))
	return lsn
}

func nullable[T any](p *T, f func(T) string) string {
	if p == nil {
		return "NULL"
	}
	return f(*p)
}

func canonJSON(s string) string {
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return "INVALID:" + s
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func canonDecimal(s string) string { return decimal.RequireFromString(s).StringFixed(2) }

func canonStrings(s []string) string {
	out := append([]string(nil), s...)
	for i := range out {
		out[i] = strings.ToLower(out[i])
	}
	return strings.Join(out, "|")
}

func (e *spillEnv) pgState(t *testing.T) map[int64]string {
	t.Helper()
	rows, err := e.pg.Query(e.ctx, fmt.Sprintf(`SELECT id, ref::text, refs::text[], name, note, tags, qty, total, serial_no, nums,
		active, price::text, score, created_at, birthday, opens_at, doc::text, meta::text FROM public.%s`, e.table))
	require.NoError(t, err)
	defer rows.Close()
	out := map[int64]string{}
	for rows.Next() {
		var (
			id                     int64
			ref, name, note, price *string
			doc, meta              *string
			refs, tags             []string
			qty                    *int32
			total                  *int64
			serial                 int32
			nums                   []int32
			active                 *bool
			score                  *float64
			created, birthday      *time.Time
			opens                  pgtype.Time
		)
		require.NoError(t, rows.Scan(&id, &ref, &refs, &name, &note, &tags, &qty, &total, &serial, &nums,
			&active, &price, &score, &created, &birthday, &opens, &doc, &meta))
		opensStr := "NULL"
		if opens.Valid {
			us := opens.Microseconds
			opensStr = fmt.Sprintf("%02d:%02d:%02d.%06d", us/3_600_000_000, us/60_000_000%60, us/1_000_000%60, us%1_000_000)
		}
		out[id] = canonRow(ref, refs, name, note, tags, qty, total, serial, nums, active, price, score, created, birthday, opensStr, doc, meta)
	}
	require.NoError(t, rows.Err())
	return out
}

func (e *spillEnv) chState(t *testing.T) map[int64]string {
	t.Helper()
	rows, err := e.chConn.Query(e.ctx, fmt.Sprintf(`SELECT id, toString(ref), arrayMap(x -> toString(x), refs), name, note, tags, qty, total,
		serial_no, nums, active, toString(price), score, created_at, birthday, opens_at, doc, meta
		FROM %s.%s FINAL WHERE _is_deleted = 0`, chDB, e.table))
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	out := map[int64]string{}
	for rows.Next() {
		var (
			id                     int64
			ref, name, note, price *string
			opens, doc, meta       *string
			refs, tags             []string
			qty                    *int32
			total                  *int64
			serial                 int32
			nums                   []int32
			active                 *bool
			score                  *float64
			created, birthday      *time.Time
		)
		require.NoError(t, rows.Scan(&id, &ref, &refs, &name, &note, &tags, &qty, &total, &serial, &nums,
			&active, &price, &score, &created, &birthday, &opens, &doc, &meta))
		out[id] = canonRow(ref, refs, name, note, tags, qty, total, serial, nums, active, price, score, created, birthday,
			nullable(opens, func(s string) string { return s }), doc, meta)
	}
	require.NoError(t, rows.Err())
	return out
}

func canonRow(ref *string, refs []string, name, note *string, tags []string, qty *int32, total *int64, serial int32,
	nums []int32, active *bool, price *string, score *float64, created, birthday *time.Time, opens string, doc, meta *string) string {
	id := func(s string) string { return s }
	return strings.Join([]string{
		nullable(ref, strings.ToLower), canonStrings(refs), nullable(name, id), nullable(note, id), canonStrings(tags),
		nullable(qty, func(v int32) string { return strconv.Itoa(int(v)) }),
		nullable(total, func(v int64) string { return strconv.FormatInt(v, 10) }),
		strconv.Itoa(int(serial)), fmt.Sprint(nums),
		nullable(active, strconv.FormatBool), nullable(price, canonDecimal),
		nullable(score, func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }),
		nullable(created, func(v time.Time) string { return v.UTC().Format(time.RFC3339Nano) }),
		nullable(birthday, func(v time.Time) string { return v.Format(time.DateOnly) }),
		opens, nullable(doc, canonJSON), nullable(meta, canonJSON),
	}, " ‖ ")
}

// assertSameState waits until ClickHouse FINAL matches PostgreSQL exactly.
func (e *spillEnv) assertSameState(t *testing.T, timeout time.Duration) {
	t.Helper()
	var pgRows, chRows map[int64]string
	ok := assert.Eventually(t, func() bool {
		pgRows, chRows = e.pgState(t), e.chState(t)
		return reflect.DeepEqual(pgRows, chRows)
	}, timeout, 500*time.Millisecond)
	if !ok {
		var ids []int64
		for id := range pgRows {
			if pgRows[id] != chRows[id] {
				ids = append(ids, id)
			}
		}
		for id := range chRows {
			if _, inPG := pgRows[id]; !inPG {
				ids = append(ids, id)
			}
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		t.Logf("%d rows differ; queue=%d dlq=%d circuitOpen=%v drained=%v spillErrors(decode=%v drain_write=%v)",
			len(ids), e.queueDepth(t, e.queueURL), e.queueDepth(t, e.dlqURL),
			testutil.ToFloat64(e.metrics.SpillCircuitOpen),
			testutil.ToFloat64(e.metrics.DrainedRowsTotal.WithLabelValues(chDB, e.table)),
			testutil.ToFloat64(e.metrics.SpillErrorsTotal.WithLabelValues("decode")),
			testutil.ToFloat64(e.metrics.SpillErrorsTotal.WithLabelValues("drain_write")))
		for _, id := range ids[:min(5, len(ids))] {
			t.Logf("id %d\n  pg: %s\n  ch: %s", id, pgRows[id], chRows[id])
			// Every stored version, without FINAL: missing, or hidden by a tombstone?
			rows, err := e.chConn.Query(e.ctx, fmt.Sprintf(`SELECT _version, _is_deleted, name FROM %s.%s WHERE id = ? ORDER BY _version`, chDB, e.table), id)
			if err == nil {
				for rows.Next() {
					var v uint64
					var del uint8
					var name *string
					_ = rows.Scan(&v, &del, &name)
					t.Logf("  ch version %d deleted=%d name=%v", v, del, nullable(name, func(s string) string { return s }))
				}
				_ = rows.Close()
			}
		}
		t.FailNow()
	}
	require.NotEmpty(t, pgRows)
}

// Scenario 1: an outage spills every change type on every column type, the
// slot keeps advancing, and the drain reproduces PostgreSQL exactly.
func TestSpill_OutageSpillsAndDrains(t *testing.T) {
	e := newSpillEnv(t)
	runCtx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	errCh, stop := e.start(t, runCtx)
	defer stop()

	e.insertRows(t, 1, 4)
	e.assertSameState(t, 20*time.Second)

	e.pauseClickHouse(t)
	e.insertRows(t, 4, 61)
	e.mutate(t)
	wal := e.currentWAL(t)

	require.Eventually(t, func() bool { return e.confirmedFlushPast(t, wal) }, 60*time.Second, 250*time.Millisecond,
		"confirmed_flush_lsn must advance past the WAL written during the outage")
	assert.Positive(t, e.queueDepth(t, e.queueURL), "the backlog is in the queue")
	assert.InDelta(t, 1, testutil.ToFloat64(e.metrics.SpillCircuitOpen), 0)
	select {
	case err := <-errCh:
		t.Fatalf("connector stopped during the outage: %v", err)
	default:
	}

	// The codec's type list, checked against what PostgreSQL 16 decodes to.
	assert.Equal(t, map[string]string{
		"id": "int64", "ref": "[16]uint8", "refs": "[]interface {} of [16]uint8", "name": "string", "note": "string",
		"tags": "[]interface {} of string", "qty": "int32", "total": "int64", "serial_no": "int32",
		"nums": "[]interface {} of int32", "active": "bool", "price": "pgtype.Numeric", "score": "float64",
		"created_at": "time.Time", "birthday": "time.Time", "opens_at": "pgtype.Time",
		"doc": "map[string]interface {}", "meta": "map[string]interface {}",
	}, e.types.snapshot())

	e.unpauseClickHouse(t)
	e.assertSameState(t, 90*time.Second)
	require.Eventually(t, func() bool { return e.queueDepth(t, e.queueURL) == 0 }, 60*time.Second, 500*time.Millisecond)
	assert.Positive(t, testutil.ToFloat64(e.metrics.DrainedRowsTotal.WithLabelValues(chDB, e.table)))
	assert.Zero(t, e.queueDepth(t, e.dlqURL), "nothing went to the DLQ")
	// REPLICA IDENTITY FULL flags every column as a key; the primary key
	// read from pg_index must make only the real key change (id 7 -> 1007)
	// a split, not every UPDATE.
	assert.InDelta(t, 1, testutil.ToFloat64(e.metrics.PKUpdatesSplitTotal.WithLabelValues(chDB, e.table)), 0)
}

// Scenario 2: the process stops in the middle of the drain; after a restart
// the result is still exact.
func TestSpill_RestartDuringDrain(t *testing.T) {
	e := newSpillEnv(t)
	// About one row per message: a long drain to interrupt. (1024 bytes is
	// below one of these wide rows, which would keep them out of the queue.)
	e.cfg.ClickHouse.Spill.MaxMessageBytes = 2048

	firstCtx, stopFirst := context.WithCancel(e.ctx)
	_, stop := e.start(t, firstCtx)

	e.insertRows(t, 1, 2)
	e.assertSameState(t, 20*time.Second)
	e.pauseClickHouse(t)
	e.insertRows(t, 2, 61)
	e.mutate(t)
	wal := e.currentWAL(t)
	require.Eventually(t, func() bool { return e.confirmedFlushPast(t, wal) }, 90*time.Second, 250*time.Millisecond)
	spilled := e.queueDepth(t, e.queueURL)
	require.Greater(t, spilled, 20)

	e.unpauseClickHouse(t)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(e.metrics.DrainedRowsTotal.WithLabelValues(chDB, e.table)) > 0
	}, 60*time.Second, 20*time.Millisecond)
	// Stop abruptly while messages remain; received ones come back after
	// the visibility timeout.
	stopFirst()
	stop()
	remaining := e.queueDepth(t, e.queueURL)
	t.Logf("stopped the first process with %d of %d messages left", remaining, spilled)
	require.Positive(t, remaining, "the process must stop in the middle of the drain")

	e.metrics = metric.New()
	secondCtx, stopSecond := context.WithCancel(e.ctx)
	defer stopSecond()
	_, stop2 := e.start(t, secondCtx)
	defer stop2()

	e.assertSameState(t, 120*time.Second)
	require.Eventually(t, func() bool { return e.queueDepth(t, e.queueURL) == 0 }, 60*time.Second, 500*time.Millisecond)
	assert.Zero(t, e.queueDepth(t, e.dlqURL))
}

// Scenario 3: a message that cannot be decoded ends in the DLQ and the stream
// keeps running.
func TestSpill_PoisonMessageGoesToTheDLQ(t *testing.T) {
	e := newSpillEnv(t)
	runCtx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	errCh, stop := e.start(t, runCtx)
	defer stop()

	_, err := e.sqs.SendMessage(e.ctx, &awssqs.SendMessageInput{QueueUrl: aws.String(e.queueURL), MessageBody: aws.String(`{"v":1,"not":"ours"}`)})
	require.NoError(t, err)

	require.Eventually(t, func() bool { return e.queueDepth(t, e.dlqURL) == 1 }, 90*time.Second, 500*time.Millisecond,
		"after maxReceiveCount receives the redrive policy moves it to the DLQ")
	assert.GreaterOrEqual(t, testutil.ToFloat64(e.metrics.SpillErrorsTotal.WithLabelValues("decode")), 2.0)

	e.insertRows(t, 1, 10)
	e.assertSameState(t, 30*time.Second)
	select {
	case err := <-errCh:
		t.Fatalf("connector stopped: %v", err)
	default:
	}
}

// Scenario 4: a TRUNCATE during an outage stops the connector with the
// documented error instead of letting replayed rows reappear.
func TestSpill_TruncateDuringOutageStops(t *testing.T) {
	e := newSpillEnv(t)
	runCtx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	errCh, stop := e.start(t, runCtx)
	defer stop()

	e.insertRows(t, 1, 3)
	e.assertSameState(t, 20*time.Second)
	e.pauseClickHouse(t)
	e.insertRows(t, 3, 30)
	require.Eventually(t, func() bool { return testutil.ToFloat64(e.metrics.SpillCircuitOpen) == 1 }, 60*time.Second, 250*time.Millisecond)

	e.exec(t, `TRUNCATE {t}`)
	select {
	case err := <-errCh:
		require.Error(t, err)
		assert.True(t, errors.Is(err, clickhousecdc.ErrTruncateWhileSpilling), "got %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("the connector did not stop on the TRUNCATE")
	}
	e.unpauseClickHouse(t)
	var rows uint64
	require.NoError(t, e.chConn.QueryRow(e.ctx, fmt.Sprintf(`SELECT count() FROM %s.%s`, chDB, e.table)).Scan(&rows))
	assert.Positive(t, rows, "the ClickHouse table was not truncated")
}
