package postgres_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/databases/postgres"
)

func TestGetPhysicalSlotInfo(t *testing.T) {
	bin := walSendPostgresBin(t)
	major := walSendPostgresMajor(t, bin)
	if major < 13 {
		t.Skip("slots cannot lose WAL before PostgreSQL 13")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	dir := filepath.Join(t.TempDir(), "data")
	walSendPostgresCommand(t, ctx, bin, "initdb", "-D", dir, "-A", "trust", "-U", "walg_test", "--no-locale", "--no-sync")
	address := walSendPostgresAddress(t)
	walSendPostgresStart(t, ctx, bin, dir, address)
	conn, err := pgx.Connect(ctx, "postgres://walg_test@"+address+"/postgres?sslmode=disable")
	require.NoError(t, err)
	defer conn.Close(context.Background())
	runner, err := postgres.NewPgQueryRunner(ctx, conn)
	require.NoError(t, err)

	slot, err := runner.GetPhysicalSlotInfo(ctx, "missing")
	require.NoError(t, err)
	require.False(t, slot.Exists)

	for _, query := range []string{
		"SELECT pg_create_physical_replication_slot('unreserved')",
		"SELECT pg_create_physical_replication_slot('reserved', true)",
	} {
		_, err = conn.Exec(ctx, query)
		require.NoError(t, err)
	}
	slot, err = runner.GetPhysicalSlotInfo(ctx, "unreserved")
	require.NoError(t, err)
	require.True(t, slot.Exists)
	require.Zero(t, slot.RestartLSN)
	slot, err = runner.GetPhysicalSlotInfo(ctx, "reserved")
	require.NoError(t, err)
	require.NotZero(t, slot.RestartLSN)

	// Checkpoint invalidates slot more than max_slot_wal_keep_size behind
	for _, query := range []string{
		"ALTER SYSTEM SET max_slot_wal_keep_size = '1MB'",
		"ALTER SYSTEM SET wal_keep_size = 0",
		"ALTER SYSTEM SET max_wal_size = '32MB'",
		"ALTER SYSTEM SET min_wal_size = '32MB'",
		"SELECT pg_reload_conf()",
		"CREATE TABLE filler (id integer)",
		"SELECT pg_switch_wal()", "INSERT INTO filler VALUES (1)",
		"SELECT pg_switch_wal()", "INSERT INTO filler VALUES (2)",
		"SELECT pg_switch_wal()", "INSERT INTO filler VALUES (3)",
		"CHECKPOINT",
	} {
		_, err = conn.Exec(ctx, query)
		require.NoError(t, err)
	}
	_, err = runner.GetPhysicalSlotInfo(ctx, "reserved")
	require.ErrorContains(t, err, "invalidated")

	if major < 18 {
		return
	}
	// Checkpoint invalidates idle slot but keeps its restart_lsn
	for _, query := range []string{
		"SELECT pg_create_physical_replication_slot('idle', true)",
		"ALTER SYSTEM SET idle_replication_slot_timeout = '1s'",
		"SELECT pg_reload_conf()",
		"SELECT pg_sleep(2)",
		"CHECKPOINT",
	} {
		_, err = conn.Exec(ctx, query)
		require.NoError(t, err)
	}
	var hasRestartLSN bool
	require.NoError(t, conn.QueryRow(ctx,
		"SELECT restart_lsn IS NOT NULL FROM pg_replication_slots WHERE slot_name = 'idle'").Scan(&hasRestartLSN))
	require.True(t, hasRestartLSN)
	_, err = runner.GetPhysicalSlotInfo(ctx, "idle")
	require.ErrorContains(t, err, "invalidated")
}
