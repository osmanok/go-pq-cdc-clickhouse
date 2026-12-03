package clickhouse

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"strings"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
)

// Client abstracts ClickHouse connection operations for production and test mocking.
type Client interface {
	Ping(ctx context.Context) error
	Query(ctx context.Context, query string, args ...any) (driver.Rows, error)
	Exec(ctx context.Context, query string, args ...any) error
	PrepareBatch(ctx context.Context, query string, opts ...driver.PrepareBatchOption) (driver.Batch, error)
	Close() error
}

type nativeClient struct {
	conn driver.Conn
}

// NewClient constructs a ClickHouse Client according to cfg.Protocol.
func NewClient(ctx context.Context, cfg config.ClickHouseConfig) (Client, error) {
	switch cfg.Protocol {
	case config.ProtocolNative, "":
		return NewNativeClient(ctx, cfg)
	case config.ProtocolHTTP:
		return NewHTTPClient(ctx, cfg)
	default:
		return nil, fmt.Errorf("unsupported clickhouse protocol %q", cfg.Protocol)
	}
}

// NewNativeClient opens a clickhouse-go/v2 Native protocol connection pool and verifies connectivity.
func NewNativeClient(ctx context.Context, cfg config.ClickHouseConfig) (Client, error) {
	tlsCfg, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("clickhouse tls config: %w", err)
	}

	settings := ch.Settings{
		"async_insert": 0,
	}
	maps.Copy(settings, cfg.Settings)

	opts := &ch.Options{
		Protocol: ch.Native,
		Addr:     cfg.Addresses,
		Auth: ch.Auth{
			Database: cfg.Database,
			Username: cfg.Username,
			Password: cfg.Password,
		},
		TLS:             tlsCfg,
		Compression:     &ch.Compression{Method: mapCompression(cfg.Compression)},
		DialTimeout:     cfg.DialTimeout,
		ReadTimeout:     cfg.ReadTimeout,
		MaxOpenConns:    cfg.MaxOpenConns,
		MaxIdleConns:    cfg.MaxIdleConns,
		ConnMaxLifetime: cfg.ConnMaxLifetime,
		Settings:        settings,
	}

	conn, err := ch.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("open clickhouse native connection: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	if err := conn.Ping(pingCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ping clickhouse: %w", err)
	}

	return &nativeClient{conn: conn}, nil
}

func (c *nativeClient) Ping(ctx context.Context) error {
	return c.conn.Ping(ctx)
}

func (c *nativeClient) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	return c.conn.Query(ctx, query, args...)
}

func (c *nativeClient) Exec(ctx context.Context, query string, args ...any) error {
	return c.conn.Exec(ctx, query, args...)
}

func (c *nativeClient) PrepareBatch(ctx context.Context, query string, opts ...driver.PrepareBatchOption) (driver.Batch, error) {
	return c.conn.PrepareBatch(ctx, query, opts...)
}

func (c *nativeClient) Close() error {
	return c.conn.Close()
}

type sqlHTTPClient struct {
	db *sql.DB
}

// NewHTTPClient opens a clickhouse-go/v2 HTTP protocol connection pool (via OpenDB)
// for metadata queries, DDL, and DLQ operations.
func NewHTTPClient(ctx context.Context, cfg config.ClickHouseConfig) (Client, error) {
	addrs, hasHTTPS := normalizeHTTPAddresses(cfg.Addresses)
	tlsCfgOpts := cfg.TLS
	if hasHTTPS {
		tlsCfgOpts.Enabled = true
	}
	tlsCfg, err := buildTLSConfig(tlsCfgOpts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse http tls config: %w", err)
	}

	settings := ch.Settings{
		"async_insert": 0,
	}
	maps.Copy(settings, cfg.Settings)

	comp := ch.CompressionGZIP
	if cfg.Compression == config.CompressionNone {
		comp = ch.CompressionNone
	}

	opts := &ch.Options{
		Protocol: ch.HTTP,
		Addr:     addrs,
		Auth: ch.Auth{
			Database: cfg.Database,
			Username: cfg.Username,
			Password: cfg.Password,
		},
		TLS:         tlsCfg,
		Compression: &ch.Compression{Method: comp},
		DialTimeout: cfg.DialTimeout,
		ReadTimeout: cfg.ReadTimeout,
		Settings:    settings,
	}

	db := ch.OpenDB(opts)
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	pingCtx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping clickhouse http: %w", err)
	}

	return &sqlHTTPClient{db: db}, nil
}

func (c *sqlHTTPClient) Ping(ctx context.Context) error {
	return c.db.PingContext(ctx)
}

func (c *sqlHTTPClient) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return &sqlRowsAdapter{rows: rows}, nil
}

func (c *sqlHTTPClient) Exec(ctx context.Context, query string, args ...any) error {
	_, err := c.db.ExecContext(ctx, query, args...)
	return err
}

func (c *sqlHTTPClient) PrepareBatch(ctx context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	return &sqlBatchAdapter{ctx: ctx, tx: tx, stmt: stmt}, nil
}

func (c *sqlHTTPClient) Close() error {
	return c.db.Close()
}

type sqlRowsAdapter struct {
	rows *sql.Rows
}

func (r *sqlRowsAdapter) Next() bool             { return r.rows.Next() }
func (r *sqlRowsAdapter) Scan(dest ...any) error { return r.rows.Scan(dest...) }
func (r *sqlRowsAdapter) ScanStruct(any) error {
	return errors.New("ScanStruct not supported over HTTP adapter")
}
func (r *sqlRowsAdapter) ColumnTypes() []driver.ColumnType { return nil }
func (r *sqlRowsAdapter) Totals(...any) error              { return nil }
func (r *sqlRowsAdapter) Close() error                     { return r.rows.Close() }
func (r *sqlRowsAdapter) Err() error                       { return r.rows.Err() }
func (r *sqlRowsAdapter) Columns() []string {
	cols, _ := r.rows.Columns()
	return cols
}

type sqlBatchAdapter struct {
	ctx  context.Context
	tx   *sql.Tx
	stmt *sql.Stmt
	rows int
	sent bool
}

func (b *sqlBatchAdapter) Abort() error {
	if b.sent {
		return nil
	}
	b.sent = true
	_ = b.stmt.Close()
	return b.tx.Rollback()
}

func (b *sqlBatchAdapter) Append(v ...any) error {
	if _, err := b.stmt.ExecContext(b.ctx, v...); err != nil {
		return err
	}
	b.rows++
	return nil
}

func (b *sqlBatchAdapter) AppendStruct(any) error {
	return errors.New("AppendStruct not supported over HTTP adapter")
}
func (b *sqlBatchAdapter) Column(int) driver.BatchColumn { return nil }
func (b *sqlBatchAdapter) Flush() error                  { return nil }
func (b *sqlBatchAdapter) IsSent() bool                  { return b.sent }
func (b *sqlBatchAdapter) Rows() int                     { return b.rows }
func (b *sqlBatchAdapter) Columns() []column.Interface   { return nil }
func (b *sqlBatchAdapter) Send() error {
	if b.sent {
		return nil
	}
	b.sent = true
	_ = b.stmt.Close()
	return b.tx.Commit()
}

func normalizeHTTPAddresses(addresses []string) ([]string, bool) {
	out := make([]string, 0, len(addresses))
	hasHTTPS := false
	for _, raw := range addresses {
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "https://") {
			hasHTTPS = true
		}
		if strings.Contains(trimmed, "://") {
			if u, err := url.Parse(trimmed); err == nil && u.Host != "" {
				out = append(out, u.Host)
				continue
			}
		}
		out = append(out, trimmed)
	}
	return out, hasHTTPS
}

func mapCompression(c config.CompressionType) ch.CompressionMethod {
	switch c {
	case config.CompressionZSTD:
		return ch.CompressionZSTD
	case config.CompressionGZIP:
		return ch.CompressionGZIP
	case config.CompressionNone:
		return ch.CompressionNone
	default:
		return ch.CompressionLZ4
	}
}

func buildTLSConfig(cfg config.TLSConfig) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // explicit user option
		MinVersion:         tls.VersionTLS12,
	}

	if cfg.CAFile != "" {
		caPEM, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file %q: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("parse CA certificates from %q", cfg.CAFile)
		}
		tlsCfg.RootCAs = pool
	}

	if cfg.CertFile != "" || cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}
