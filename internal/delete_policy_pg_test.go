package internal_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/pkg/storages/fs"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

func putPGPolicy(t *testing.T, root storage.Folder, n int, permanent bool) string {
	t.Helper()
	name := putPGRecovery(t, root, n, permanent)
	start := uint64(n)*postgres.WalSegmentSize + 1
	id := uint64(42)
	meta := postgres.ExtendedMetadataDto{StartLsn: postgres.LSN(start), FinishLsn: postgres.LSN(start + 5),
		SystemIdentifier: &id, FinishTime: time.Unix(int64(n), 0), IsPermanent: permanent}
	data, err := json.Marshal(meta)
	require.NoError(t, err)
	recoveryPut(t, root.GetSubFolder(utility.BaseBackupPath), name+"/metadata.json", string(data))
	return name
}

type policyPreviewFolder struct{ storage.Folder }

func (f policyPreviewFolder) GetSubFolder(name string) storage.Folder {
	return policyPreviewFolder{f.Folder.GetSubFolder(name)}
}

func (f policyPreviewFolder) ListFolder(ctx context.Context) ([]storage.Object, []storage.Folder, error) {
	if strings.TrimSuffix(f.GetPath(), "/") != strings.TrimSuffix(utility.BaseBackupPath, "/") {
		return nil, nil, fmt.Errorf("unexpected listing of %s during policy preview", f.GetPath())
	}
	return f.Folder.ListFolder(ctx)
}

func TestDeletePolicyPostgresPreviewAndApply(t *testing.T) {
	root := fs.NewFolder(t.TempDir(), "")
	base := root.GetSubFolder(utility.BaseBackupPath)
	wal := root.GetSubFolder(utility.WalPath)
	var names []string
	for i := 1; i <= 5; i++ {
		names = append(names, putPGPolicy(t, root, i, i == 2 || i == 5))
		recoveryPut(t, wal, postgres.WalSegmentNo(i).GetFilename(1)+".br", "wal")
	}
	recoveryPut(t, wal, postgres.WalSegmentNo(1).GetFilename(2), "other timeline")
	recoveryPut(t, wal, "00000002.history", "history")
	policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {full: 1}"))
	require.NoError(t, err)
	now := time.Unix(6, 0)
	require.NoError(t, postgres.HandleDeletePolicy(t.Context(), policyPreviewFolder{root}, "default", policy, now, false))
	for i, name := range names {
		recoveryExists(t, base, name+utility.SentinelSuffix, true)
		recoveryExists(t, wal, postgres.WalSegmentNo(i+1).GetFilename(1)+".br", true)
	}
	require.NoError(t, postgres.HandleDeletePolicy(t.Context(), root, "default", policy, now, true))
	for i, name := range names {
		keep := i == 1 || i >= 3
		recoveryExists(t, base, name+utility.SentinelSuffix, keep)
		recoveryExists(t, base, name+"/metadata.json", keep)
		recoveryExists(t, wal, postgres.WalSegmentNo(i+1).GetFilename(1)+".br", keep)
	}
	recoveryExists(t, wal, postgres.WalSegmentNo(1).GetFilename(2), true)
	recoveryExists(t, wal, "00000002.history", true)
	require.NoError(t, postgres.HandleDeletePolicy(t.Context(), root, "default", policy, now, true))
}

func TestDeletePolicyPostgresWindowWithoutAnchor(t *testing.T) {
	root := fs.NewFolder(t.TempDir(), "")
	base := root.GetSubFolder(utility.BaseBackupPath)
	wal := root.GetSubFolder(utility.WalPath)
	old := putPGPolicy(t, root, 1, false)
	latest := putPGPolicy(t, root, 2, false)
	segment := postgres.WalSegmentNo(0).GetFilename(1)
	recoveryPut(t, wal, segment, "older than either backup")
	policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nrecovery_window: 1d\nretain: {full: 1}"))
	require.NoError(t, err)
	for _, confirmed := range []bool{false, true} {
		err = postgres.HandleDeletePolicy(t.Context(), policyPreviewFolder{root}, "default", policy, time.Unix(3, 0), confirmed)
		require.NoError(t, err)
		recoveryExists(t, wal, segment, true)
		for _, name := range []string{old, latest} {
			recoveryExists(t, base, name+utility.SentinelSuffix, true)
			recoveryExists(t, base, name+"/metadata.json", true)
		}
	}
	// Once both backups predate the window the newer one anchors it.
	require.NoError(t, postgres.HandleDeletePolicy(t.Context(), root, "default", policy, time.Unix(86403, 0), true))
	recoveryExists(t, base, old+utility.SentinelSuffix, false)
	recoveryExists(t, base, latest+utility.SentinelSuffix, true)
	recoveryExists(t, wal, segment, false)
}

func TestDeletePolicyPostgresRefusesUnsafeCatalog(t *testing.T) {
	policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {full: 1}"))
	require.NoError(t, err)
	for _, tc := range []string{
		"permanent only", "missing metadata", "mixed clusters", "mixed timelines", "bad WAL boundary", "unpublished delta",
	} {
		t.Run(tc, func(t *testing.T) {
			root := fs.NewFolder(t.TempDir(), "")
			base := root.GetSubFolder(utility.BaseBackupPath)
			old := putPGPolicy(t, root, 1, tc == "permanent only")
			latest := putPGPolicy(t, root, 2, tc == "permanent only")
			start := postgres.WalSegmentSize + 1
			switch tc {
			case "missing metadata":
				recoveryPut(t, base, old+"/metadata.json", "{}")
			case "mixed clusters":
				recoveryPut(t, base, old+utility.SentinelSuffix, fmt.Sprintf(
					`{"LSN":%d,"FinishLSN":%d,"SystemIdentifier":9}`, start, start+5))
			case "mixed timelines":
				recoveryPut(t, base, old+utility.SentinelSuffix, fmt.Sprintf(
					`{"LSN":%d,"FinishLSN":%d,"StartWalFileName":%q}`, start, start+5, postgres.WalSegmentNo(1).GetFilename(2)))
			case "bad WAL boundary":
				start += postgres.WalSegmentSize
				recoveryPut(t, base, latest+utility.SentinelSuffix, fmt.Sprintf(
					`{"LSN":%d,"FinishLSN":%d,"StartWalFileName":%q}`, start, start+5, postgres.WalSegmentNo(9).GetFilename(1)))
			case "unpublished delta":
				recoveryPut(t, base, latest+"_D_"+utility.StripWalFileName(old)+"/part", "in progress")
			}
			for _, confirmed := range []bool{false, true} {
				err := postgres.HandleDeletePolicy(t.Context(), root, "default", policy, time.Unix(3, 0), confirmed)
				require.Error(t, err)
				if tc == "bad WAL boundary" {
					var incomplete *internal.IncompleteDeletionError
					require.ErrorAs(t, err, &incomplete)
					require.ErrorContains(t, err, "WAL segment size")
				}
			}
			for _, name := range []string{old, latest} {
				recoveryExists(t, base, name+utility.SentinelSuffix, true)
				recoveryExists(t, base, name+"/metadata.json", true)
			}
		})
	}
}

func TestDeletePolicyPostgresDelta(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		permanentBase, permanentDelta bool
	}{
		{"ordinary", false, false},
		{"permanent delta", false, true},
		{"ordinary delta from permanent full", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := fs.NewFolder(t.TempDir(), "")
			base := root.GetSubFolder(utility.BaseBackupPath)
			wal := root.GetSubFolder(utility.WalPath)
			old := putPGPolicy(t, root, 1, false)
			parent := putPGPolicy(t, root, 2, tc.permanentBase)
			other := putPGPolicy(t, root, 3, false)
			delta := "base_" + postgres.WalSegmentNo(4).GetFilename(1) + "_D_" + utility.StripWalFileName(parent)
			start := 4*postgres.WalSegmentSize + 1
			recoveryPut(t, base, delta+utility.SentinelSuffix, fmt.Sprintf(
				`{"LSN":%d,"FinishLSN":%d,"DeltaFrom":%q,"DeltaFullName":%q,"DeltaCount":1,"DeltaLSN":%d}`,
				start, start+5, parent, parent, 2*postgres.WalSegmentSize+1))
			recoveryPut(t, base, delta+"/metadata.json", fmt.Sprintf(
				`{"start_lsn":%d,"finish_lsn":%d,"finish_time":"1970-01-01T00:00:04Z","system_identifier":42,"is_permanent":%t}`,
				start, start+5, tc.permanentDelta))
			for i := 1; i <= 5; i++ {
				recoveryPut(t, wal, postgres.WalSegmentNo(i).GetFilename(1), "wal")
			}
			policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {daily: 1}"))
			require.NoError(t, err)
			require.NoError(t, postgres.HandleDeletePolicy(t.Context(), root, "default", policy, time.Unix(6, 0), true))
			recoveryExists(t, base, old+utility.SentinelSuffix, false)
			recoveryExists(t, base, parent+utility.SentinelSuffix, true)
			recoveryExists(t, base, delta+utility.SentinelSuffix, true)
			// If the delta is permanent, the other full is the newest ordinary backup.
			recoveryExists(t, base, other+utility.SentinelSuffix, tc.permanentDelta)
			// Even a permanent parent of an ordinary delta needs the intervening WAL (segment 3).
			for i := 1; i <= 5; i++ {
				recoveryExists(t, wal, postgres.WalSegmentNo(i).GetFilename(1), i >= 2)
			}
		})
	}
}
