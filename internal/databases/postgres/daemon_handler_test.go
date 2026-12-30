package postgres

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/daemon"
	"github.com/wal-g/wal-g/pkg/storages/memory"
)

func TestDaemonWALFetchStatusFile(t *testing.T) {
	dir := t.TempDir()
	status := filepath.Join(dir, "wal-fetch.status")
	const segment = "00000001000000000000007C"
	for key, value := range map[string]any{
		conf.PgDataSetting:              dir,
		conf.DownloadConcurrencySetting: 1,
		conf.PgDaemonWALFetchStatusFile: status,
	} {
		old := viper.Get(key)
		viper.Set(key, value)
		t.Cleanup(func() { viper.Set(key, old) })
	}

	st := memory.NewStorage("", memory.NewKVS())
	fetch := func(name string) {
		t.Helper()
		server, client := net.Pipe()
		defer server.Close()
		defer client.Close()
		require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
		handler, err := NewMessageHandler(t.Context(), daemon.WalFetchType, server, st)
		require.NoError(t, err)
		body, err := daemon.ArgsToBytes(name, "RECOVERYXLOG")
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- handler.Handle(t.Context(), body) }()
		var reply [1]byte
		_, err = io.ReadFull(client, reply[:])
		require.NoError(t, err)
		require.NoError(t, <-done)
		require.Equal(t, daemon.ArchiveNonExistenceType.ToBytes(), reply[:])
	}

	fetch(segment)
	data, err := os.ReadFile(status)
	require.NoError(t, err)
	require.Equal(t, segment+"\n", string(data))

	old := time.Unix(100, 0)
	require.NoError(t, os.Chtimes(status, old, old))
	fetch("00000002.history")
	info, err := os.Stat(status)
	require.NoError(t, err)
	require.Equal(t, old.Unix(), info.ModTime().Unix())
	fetch(segment)
	info, err = os.Stat(status)
	require.NoError(t, err)
	require.True(t, info.ModTime().After(old))

	fetch("00000001000000000000007D")
	viper.Set(conf.PgDaemonWALFetchStatusFile, "")
	fetch(segment)
	data, err = os.ReadFile(status)
	require.NoError(t, err)
	require.Equal(t, "00000001000000000000007D\n", string(data))

	// A status write error must not change the response to the client.
	viper.Set(conf.PgDaemonWALFetchStatusFile, t.TempDir())
	fetch(segment)
}

func TestServe_ReturnsOnContextCancel(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "walg.sock")
	l, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		serve(ctx, l, nil)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after context cancel")
	}
}
