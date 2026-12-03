//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplacingMergeTreeLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	table := nextID("users_replacing")
	pg := openPGPool(ctx, t)
	chClient := openCHConn(ctx, t, chAddr)

	_, err := pg.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE public.%s (
			id BIGINT PRIMARY KEY,
			email TEXT NOT NULL,
			full_name TEXT
		)`, table))
	require.NoError(t, err)

	err = chClient.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s.%s (
			id Int64,
			email String,
			full_name Nullable(String),
			_version UInt64,
			_is_deleted UInt8
		)
		ENGINE = ReplacingMergeTree(_version, _is_deleted)
		ORDER BY (id)`, chDB, table))
	require.NoError(t, err)

	cfg := baseCDCConfig(t, table, publication.ReplicaIdentityFull)
	_, _, stop := startConnectorAsync(ctx, t, cfg, nil)
	defer stop()

	// INSERT 1 & 2
	_, err = pg.Exec(ctx, fmt.Sprintf(`
		INSERT INTO public.%s (id, email, full_name) VALUES
		(1, 'alice@example.com', 'Alice'),
		(2, 'bob@example.com', 'Bob')`, table))
	require.NoError(t, err)

	// UPDATE row 1
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET full_name = 'Alice Updated' WHERE id = 1`, table))
	require.NoError(t, err)

	// PK UPDATE row 2 -> id 20 (verifies tombstone on 2 + upsert on 20)
	_, err = pg.Exec(ctx, fmt.Sprintf(`UPDATE public.%s SET id = 20 WHERE id = 2`, table))
	require.NoError(t, err)

	// INSERT 3 then DELETE 3
	_, err = pg.Exec(ctx, fmt.Sprintf(`INSERT INTO public.%s (id, email, full_name) VALUES (3, 'carol@example.com', 'Carol')`, table))
	require.NoError(t, err)
	_, err = pg.Exec(ctx, fmt.Sprintf(`DELETE FROM public.%s WHERE id = 3`, table))
	require.NoError(t, err)

	type row struct {
		ID       int64
		Email    string
		FullName *string
	}

	require.Eventually(t, func() bool {
		rows, qErr := chClient.Query(ctx, fmt.Sprintf(`SELECT id, email, full_name FROM %s.%s FINAL ORDER BY id`, chDB, table))
		if qErr != nil {
			return false
		}
		defer func() { _ = rows.Close() }()

		var got []row
		for rows.Next() {
			var r row
			if sErr := rows.Scan(&r.ID, &r.Email, &r.FullName); sErr != nil {
				return false
			}
			got = append(got, r)
		}
		if len(got) != 2 {
			return false
		}
		return got[0].ID == 1 && got[0].FullName != nil && *got[0].FullName == "Alice Updated" &&
			got[1].ID == 20 && got[1].Email == "bob@example.com"
	}, 15*time.Second, 200*time.Millisecond)

	// Double-check row count and values directly.
	var count uint64
	require.NoError(t, chClient.QueryRow(ctx, fmt.Sprintf(`SELECT count() FROM %s.%s FINAL`, chDB, table)).Scan(&count))
	assert.Equal(t, uint64(2), count)
}
