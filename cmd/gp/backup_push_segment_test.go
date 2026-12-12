package gp

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/greenplum"
)

func TestReadSegmentBackupMode(t *testing.T) {
	both := greenplum.DeltaOptions{Heap: true, AO: true}
	heapOnly := greenplum.DeltaOptions{Heap: true}
	aoOnly := greenplum.DeltaOptions{AO: true}

	for _, tc := range []struct {
		name         string
		baseName     string
		baseUserData string
		requestFull  bool
		delta        greenplum.DeltaOptions
		wantFull     bool
	}{
		{name: "no segment base", delta: both, wantFull: true},
		{name: "both enabled with named base", baseName: "base_1", delta: both},
		{name: "heap only with named base", baseName: "base_1", delta: heapOnly},
		{name: "AO only with coordinator backup ID", baseUserData: `{"id":"previous"}`, delta: aoOnly},
		{name: "both disabled despite base", baseName: "base_1", wantFull: true},
		{name: "explicit full despite base", baseUserData: `{"id":"previous"}`, requestFull: true, delta: both, wantFull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := segBackupPushCmd.InheritedFlags()
			setBackupFlag(t, flags, "walg-gp-heap-delta", strconv.FormatBool(tc.delta.Heap))
			setBackupFlag(t, flags, "walg-gp-ao-delta", strconv.FormatBool(tc.delta.AO))

			delta, full, err := readSegmentBackupMode(tc.requestFull, tc.baseName, tc.baseUserData)
			require.NoError(t, err)
			require.Equal(t, tc.delta, delta)
			require.Equal(t, tc.wantFull, full)
		})
	}
}

func TestReadSegmentBackupModeRejectsInvalidDeltaOption(t *testing.T) {
	for _, setting := range []string{config.GPHeapDelta, config.GPAoDelta} {
		t.Run(setting, func(t *testing.T) {
			t.Setenv(config.GPHeapDelta, "")
			t.Setenv(config.GPAoDelta, "")
			setBackupFlag(t, segBackupPushCmd.InheritedFlags(), config.ToFlagName(setting), "invalid")
			// A missing base forces a full backup, but must not hide an invalid option.
			_, _, err := readSegmentBackupMode(false, "", "")
			require.ErrorContains(t, err, setting)
			require.ErrorIs(t, err, strconv.ErrSyntax)
		})
	}
}
