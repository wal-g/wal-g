package gp

import (
	"strconv"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"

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

func TestPrepareSegmentFwdArgs(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		aoDelta                    bool
		permanent, journals, turbo bool
		want                       []greenplum.SegmentFwdArg
	}{
		{
			name: "heap only", permanent: true,
			want: []greenplum.SegmentFwdArg{
				{Name: "walg-gp-ao-delta", Value: "false"},
				{Name: "permanent", Value: "true"}, {Name: "count-journals", Value: "false"},
			},
		},
		{
			name: "heap and AO", aoDelta: true, journals: true, turbo: true,
			want: []greenplum.SegmentFwdArg{
				{Name: "walg-gp-ao-delta", Value: "true"},
				{Name: "permanent", Value: "false"}, {Name: "count-journals", Value: "true"}, {Name: "turbo", Value: "true"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := backupPushCmd.Flags()
			setBackupFlag(t, flags, "permanent", strconv.FormatBool(tc.permanent))
			setBackupFlag(t, flags, "count-journals", strconv.FormatBool(tc.journals))
			setBackupFlag(t, flags, "turbo", strconv.FormatBool(tc.turbo))
			require.ElementsMatch(t, tc.want, prepareSegmentFwdArgs(tc.aoDelta))
		})
	}
}
