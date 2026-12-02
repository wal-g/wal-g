package internal

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/memory/mock"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

func TestDeleteObjectsPhasedSentinelVisibility(t *testing.T) {
	for _, tc := range []struct {
		name        string
		staleChecks int
		lookupErr   error
		timeout     time.Duration
		wantChecks  int
		wantErr     string
	}{
		{name: "absent", wantChecks: 1},
		{name: "eventually absent", staleChecks: 2, wantChecks: 3},
		{name: "still visible", staleChecks: 100, wantChecks: 5, wantErr: "sentinel deletion unconfirmed"},
		{name: "lookup error", lookupErr: errors.New("lookup failed"), wantChecks: 1, wantErr: "lookup failed"},
		{name: "canceled wait", staleChecks: 100, timeout: 100 * time.Millisecond, wantChecks: 1, wantErr: "context deadline exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				folder := mock.NewFolder(memory.NewFolder(utility.BaseBackupPath, memory.NewKVS()))
				objects := []storage.Object{
					storage.NewLocalObject("stream_backup"+utility.SentinelSuffix, time.Time{}, 0),
					storage.NewLocalObject("stream_backup/part_0000_0000.br", time.Time{}, 0),
				}
				for _, obj := range objects {
					require.NoError(t, folder.PutObject(t.Context(), obj.GetName(), strings.NewReader("data")))
				}
				checks := 0
				folder.ExistsMock = func(ctx context.Context, key string) (bool, error) {
					require.Equal(t, objects[0].GetName(), key)
					exists, err := folder.MemFolder.Exists(ctx, objects[1].GetName())
					require.NoError(t, err)
					require.True(t, exists, "payload must survive until sentinel absence is confirmed")
					checks++
					return checks <= tc.staleChecks, tc.lookupErr
				}
				ctx := t.Context()
				if tc.timeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.timeout)
					defer cancel()
				}
				err := deleteObjectsPhased(ctx, folder, objects)
				if tc.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tc.wantErr)
				}
				require.Equal(t, tc.wantChecks, checks)
				exists, err := folder.MemFolder.Exists(t.Context(), objects[1].GetName())
				require.NoError(t, err)
				require.Equal(t, tc.wantErr != "", exists)
			})
		})
	}
}
