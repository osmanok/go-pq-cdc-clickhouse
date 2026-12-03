//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/google/uuid"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Native fills whole columns; HTTP appends converted rows. Both must agree.
func TestTypeConversionMatrix(t *testing.T) {
	for _, protocol := range []config.Protocol{config.ProtocolNative, config.ProtocolHTTP} {
		t.Run(string(protocol), func(t *testing.T) { testTypeConversionMatrix(t, protocol) })
	}
}

func testTypeConversionMatrix(t *testing.T, protocol config.Protocol) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("all_types")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			c_smallint SMALLINT,
			c_int INTEGER,
			c_real REAL,
			c_double DOUBLE PRECISION,
			c_numeric NUMERIC(18, 4),
			c_bool BOOLEAN,
			c_text TEXT,
			c_bytea BYTEA,
			c_uuid UUID,
			c_date DATE,
			c_ts TIMESTAMP,
			c_tstz TIMESTAMPTZ,
			c_jsonb JSONB,
			c_inet INET,
			c_int_arr INT4[],
			c_text_arr TEXT[],
			c_nullable_text TEXT
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			c_smallint Int16,
			c_int Int32,
			c_real Float32,
			c_double Float64,
			c_numeric Decimal(18, 4),
			c_bool Bool,
			c_text String,
			c_bytea String,
			c_uuid UUID,
			c_date Date32,
			c_ts DateTime64(6),
			c_tstz DateTime64(6, 'UTC'),
			c_jsonb String,
			c_inet IPv4,
			c_int_arr Array(Int32),
			c_text_arr Array(Nullable(String)),
			c_nullable_text Nullable(String),
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	cfg.ClickHouse.Protocol = protocol
	cfg.ClickHouse.Addresses = []string{chAddrFor(ctx, t, protocol)}
	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	testUUID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	_, err = pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO public.%s (
			id, c_smallint, c_int, c_real, c_double, c_numeric, c_bool,
			c_text, c_bytea, c_uuid, c_date, c_ts, c_tstz, c_jsonb,
			c_inet, c_int_arr, c_text_arr, c_nullable_text
		) VALUES (
			1, -42, 123456, 1.5, 3.14159265, 987654.3210, true,
			'hello clickhouse', E'\\x010203ff', $1, '1950-05-01',
			'2026-12-03 10:15:30.123456', '2026-12-03 10:15:30.123456+03:00',
			'{"env":"prod","count":3}', '10.20.30.40/24',
			ARRAY[10, 20, 30], ARRAY['a', NULL, 'c'], NULL
		)`, table), testUUID)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var cnt uint64
		return chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL WHERE id = 1`, chDB, table)).Scan(&cnt) == nil && cnt == 1
	}, 15*time.Second, 200*time.Millisecond)

	var (
		cSmallInt     int16
		cInt          int32
		cReal         float32
		cDouble       float64
		cNumeric      decimal.Decimal
		cBool         bool
		cText         string
		cBytea        string
		cUUID         uuid.UUID
		cDate         time.Time
		cTS           time.Time
		cTSTZ         time.Time
		cJSONB        string
		cInet         net.IP
		cIntArr       []int32
		cTextArr      []*string
		cNullableText *string
	)

	err = chClient.QueryRow(ctx, fmt.Sprintf(`
		SELECT c_smallint, c_int, c_real, c_double, c_numeric, c_bool,
		       c_text, c_bytea, c_uuid, c_date, c_ts, c_tstz, c_jsonb,
		       c_inet, c_int_arr, c_text_arr, c_nullable_text
		FROM %s.%s FINAL
		WHERE id = 1`, chDB, table)).Scan(
		&cSmallInt, &cInt, &cReal, &cDouble, &cNumeric, &cBool,
		&cText, &cBytea, &cUUID, &cDate, &cTS, &cTSTZ, &cJSONB,
		&cInet, &cIntArr, &cTextArr, &cNullableText,
	)
	require.NoError(t, err)

	assert.Equal(t, int16(-42), cSmallInt)
	assert.Equal(t, int32(123456), cInt)
	assert.InDelta(t, float32(1.5), cReal, 1e-6)
	assert.InDelta(t, 3.14159265, cDouble, 1e-8)
	assert.True(t, cNumeric.Equal(decimal.RequireFromString("987654.3210")))
	assert.True(t, cBool)
	assert.Equal(t, "hello clickhouse", cText)
	assert.Equal(t, "\x01\x02\x03\xff", cBytea)
	assert.Equal(t, testUUID, cUUID)
	assert.Equal(t, "1950-05-01", cDate.UTC().Format(time.DateOnly))
	assert.Equal(t, "2026-12-03 10:15:30.123456", cTS.UTC().Format("2006-01-02 15:04:05.000000"))
	assert.Equal(t, "2026-12-03 07:15:30.123456", cTSTZ.UTC().Format("2006-01-02 15:04:05.000000"))
	assert.JSONEq(t, `{"env":"prod","count":3}`, cJSONB)
	assert.Equal(t, "10.20.30.40", cInet.String())
	assert.Equal(t, []int32{10, 20, 30}, cIntArr)
	require.Len(t, cTextArr, 3)
	require.NotNil(t, cTextArr[0])
	assert.Equal(t, "a", *cTextArr[0])
	assert.Nil(t, cTextArr[1])
	require.NotNil(t, cTextArr[2])
	assert.Equal(t, "c", *cTextArr[2])
	assert.Nil(t, cNullableText)
}
