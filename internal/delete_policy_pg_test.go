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

// Simulate an interrupted deletion after the sentinel stage.
type policyPayloadFailure struct{ storage.Folder }

func (f policyPayloadFailure) GetSubFolder(key string) storage.Folder {
	return policyPayloadFailure{f.Folder.GetSubFolder(key)}
}

func (f policyPayloadFailure) DeleteObjects(ctx context.Context, objects []storage.Object) error {
	if strings.Contains(f.GetPath(), "/base_") {
		return fmt.Errorf("injected payload failure")
	}
	return f.Folder.DeleteObjects(ctx, objects)
}

func TestDeletePolicyInterruptedRemoval(t *testing.T) {
	root := fs.NewFolder(t.TempDir(), "")
	base := root.GetSubFolder(utility.BaseBackupPath)
	old := putPGPolicy(t, root, 1, false)
	latest := putPGPolicy(t, root, 2, false)
	policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {full: 1}"))
	require.NoError(t, err)
	now := time.Unix(3, 0)
	err = postgres.HandleDeletePolicy(t.Context(), policyPayloadFailure{root}, "default", policy, now, true)
	require.ErrorContains(t, err, "injected payload failure")
	recoveryExists(t, base, old+utility.SentinelSuffix, false)
	for _, confirmed := range []bool{false, true} {
		err = postgres.HandleDeletePolicy(t.Context(), root, "default", policy, now, confirmed)
		require.ErrorContains(t, err, "unpublished")
		require.ErrorContains(t, err, old)
		require.ErrorContains(t, err, "--allow-broken")
		recoveryExists(t, base, old+"/metadata.json", true)
		recoveryExists(t, base, latest+utility.SentinelSuffix, true)
	}
	plan, err := postgres.PlanRecoveryDeletion(t.Context(), root, "default", []string{old}, false)
	require.NoError(t, err)
	defer plan.Close()
	require.NoError(t, plan.Execute(t.Context(), true))
	require.NoError(t, postgres.HandleDeletePolicy(t.Context(), root, "default", policy, now, true))
}

func TestDeletePolicyUnpublishedPrefix(t *testing.T) {
	for _, suffix := range []string{"", "_D_000000010000000000000005"} {
		t.Run("backup"+suffix, func(t *testing.T) {
			root := fs.NewFolder(t.TempDir(), "")
			base := root.GetSubFolder(utility.BaseBackupPath)
			wal := root.GetSubFolder(utility.WalPath)
			old := putPGPolicy(t, root, 1, false)
			putPGPolicy(t, root, 5, false)
			name := "base_" + postgres.WalSegmentNo(2).GetFilename(1) + suffix
			key := name + "/tar_partitions/part"
			recoveryPut(t, base, key, "")
			segment := postgres.WalSegmentNo(2).GetFilename(1)
			recoveryPut(t, wal, segment, "wal")
			policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {full: 1}"))
			require.NoError(t, err)
			for _, confirmed := range []bool{false, true} {
				err = postgres.HandleDeletePolicy(t.Context(), root, "default", policy, time.Unix(6, 0), confirmed)
				require.ErrorContains(t, err, "unpublished")
				require.ErrorContains(t, err, name)
				recoveryExists(t, base, key, true)
				recoveryExists(t, base, old+utility.SentinelSuffix, true)
				recoveryExists(t, wal, segment, true)
			}
		})
	}
}

func TestDeletePolicyWALSizeEvidence(t *testing.T) {
	for _, tc := range []struct {
		name            string
		legacy, witness bool
		wrongSize       bool
		want            string
	}{
		{"legacy", true, true, false, ""},
		{"recorded", false, true, false, ""},
		{"no witness", true, false, false, "ambiguous"},
		{"wrong configured size", false, true, true, "configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := fs.NewFolder(t.TempDir(), "")
			base := root.GetSubFolder(utility.BaseBackupPath)
			wal := root.GetSubFolder(utility.WalPath)
			// The first segment of the next 4 GiB log is compatible with several sizes.
			zero := "base_000000010000000100000000"
			start := uint64(1<<32) + 40
			fields := ""
			if !tc.legacy {
				fields = `,"StartWalFileName":"000000010000000100000000","EndWalFileName":"000000010000000100000000"`
			}
			recoveryPut(t, base, zero+utility.SentinelSuffix, fmt.Sprintf(`{"LSN":%d,"FinishLSN":%d%s}`, start, start+5, fields))
			recoveryPut(t, base, zero+"/metadata.json", fmt.Sprintf(
				`{"start_lsn":%d,"finish_lsn":%d,"finish_time":"1970-01-01T00:04:16Z","system_identifier":42,"is_permanent":false}`,
				start, start+5))
			if tc.witness {
				putPGPolicy(t, root, 64, false)
				putPGPolicy(t, root, 65, false)
			}
			if tc.wrongSize {
				original := postgres.WalSegmentSize
				t.Cleanup(func() { postgres.SetWalSize(original >> 20) })
				postgres.SetWalSize(64)
			}
			policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {full: 2}"))
			require.NoError(t, err)
			recoveryPut(t, wal, "000000010000000100000000", "wal")
			for _, confirmed := range []bool{false, true} {
				err = postgres.HandleDeletePolicy(t.Context(), root, "default", policy, time.Unix(300, 0), confirmed)
				if tc.want != "" {
					require.ErrorContains(t, err, tc.want)
				} else {
					require.NoError(t, err)
				}
			}
			recoveryExists(t, wal, "000000010000000100000000", true)
			recoveryExists(t, base, zero+utility.SentinelSuffix, true)
			if tc.witness {
				recoveryExists(t, base, "base_000000010000000000000040"+utility.SentinelSuffix, tc.want != "")
			}
		})
	}
}

func TestDeletePolicyJournalAccounting(t *testing.T) {
	root := fs.NewFolder(t.TempDir(), "")
	base := root.GetSubFolder(utility.BaseBackupPath)
	wal := root.GetSubFolder(utility.WalPath)
	now := time.Now().UTC()
	var names []string
	var prior time.Time
	for i := 1; i <= 3; i++ {
		name := putPGPolicy(t, root, i, false)
		names = append(names, name)
		end := now.Add(time.Duration(2*i-5) * time.Hour)
		j := internal.NewEmptyJournalInfo(name, prior, end, utility.WalPath)
		require.NoError(t, j.Upload(t.Context(), root))
		prior = end
		recoveryPut(t, wal, postgres.WalSegmentNo(i).GetFilename(1), "wal")
	}
	policy, err := internal.ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {full: 2}"))
	require.NoError(t, err)
	require.NoError(t, postgres.HandleDeletePolicy(t.Context(), root, "default", policy, now, false))
	recoveryExists(t, base, internal.JournalPrefix+names[0], true)
	require.NoError(t, postgres.HandleDeletePolicy(t.Context(), root, "default", policy, now, true))
	recoveryExists(t, base, internal.JournalPrefix+names[0], false)
	j, err := internal.NewJournalInfo(t.Context(), names[1], root, utility.WalPath)
	require.NoError(t, err)
	require.True(t, j.PriorBackupEnd.IsZero())
	require.EqualValues(t, 2*len("wal"), j.SizeToNextBackup)
}
