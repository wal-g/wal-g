package gp

import (
	"strconv"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/greenplum"
)

func setBackupFlag(t *testing.T, flags *pflag.FlagSet, name, value string) {
	t.Helper()
	flag := flags.Lookup(name)
	require.NotNil(t, flag)
	oldValue, wasChanged := flag.Value.String(), flag.Changed
	t.Cleanup(func() {
		require.NoError(t, flag.Value.Set(oldValue))
		flag.Changed = wasChanged
	})
	require.NoError(t, flag.Value.Set(value))
	flag.Changed = true
}

func TestReadDeltaOptions(t *testing.T) {
	t.Setenv(config.GPHeapDelta, "")
	t.Setenv(config.GPAoDelta, "")
	for _, tc := range []struct {
		name, heap, ao string
		want           greenplum.DeltaOptions
		invalid        string
	}{
		{name: "defaults", want: greenplum.DeltaOptions{Heap: true, AO: true}},
		{name: "heap only", ao: "false", want: greenplum.DeltaOptions{Heap: true}},
		{name: "AO only", heap: "false", want: greenplum.DeltaOptions{AO: true}},
		{name: "both disabled", heap: "false", ao: "false"},
		{name: "invalid heap", heap: "invalid", invalid: config.GPHeapDelta},
		{name: "invalid AO", ao: "invalid", invalid: config.GPAoDelta},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.heap != "" {
				setBackupFlag(t, cmd.PersistentFlags(), "walg-gp-heap-delta", tc.heap)
			}
			if tc.ao != "" {
				setBackupFlag(t, cmd.PersistentFlags(), "walg-gp-ao-delta", tc.ao)
			}
			got, err := readDeltaOptions()
			if tc.invalid != "" {
				require.ErrorContains(t, err, tc.invalid)
				require.ErrorIs(t, err, strconv.ErrSyntax)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestBackupPushRequiresFullBackup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		delta    greenplum.DeltaOptions
		wantFull bool
	}{
		{"both enabled", greenplum.DeltaOptions{Heap: true, AO: true}, false},
		{"heap only", greenplum.DeltaOptions{Heap: true}, false},
		{"AO only", greenplum.DeltaOptions{AO: true}, false},
		{"both disabled", greenplum.DeltaOptions{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantFull, requiresFullBackup(false, tc.delta))
			require.True(t, requiresFullBackup(true, tc.delta), "--full must take precedence")
		})
	}
}

func TestPrepareSegmentFwdArgs(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		delta                      greenplum.DeltaOptions
		permanent, journals, turbo bool
		want                       []greenplum.SegmentFwdArg
	}{
		{
			name: "heap only", delta: greenplum.DeltaOptions{Heap: true}, permanent: true,
			want: []greenplum.SegmentFwdArg{
				{Name: "walg-gp-heap-delta", Value: "true"}, {Name: "walg-gp-ao-delta", Value: "false"},
				{Name: "permanent", Value: "true"}, {Name: "count-journals", Value: "false"},
			},
		},
		{
			name: "AO only", delta: greenplum.DeltaOptions{AO: true}, journals: true, turbo: true,
			want: []greenplum.SegmentFwdArg{
				{Name: "walg-gp-heap-delta", Value: "false"}, {Name: "walg-gp-ao-delta", Value: "true"},
				{Name: "permanent", Value: "false"}, {Name: "count-journals", Value: "true"}, {Name: "turbo", Value: "true"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := backupPushCmd.Flags()
			setBackupFlag(t, flags, "permanent", strconv.FormatBool(tc.permanent))
			setBackupFlag(t, flags, "count-journals", strconv.FormatBool(tc.journals))
			setBackupFlag(t, flags, "turbo", strconv.FormatBool(tc.turbo))
			require.ElementsMatch(t, tc.want, prepareSegmentFwdArgs(tc.delta))
		})
	}
}
