package gp

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/config"
)

func TestReadAODelta(t *testing.T) {
	t.Setenv(config.GPAoDelta, "")
	for _, tc := range []struct {
		value string
		want  bool
	}{
		{"", true}, {"false", false}, {"true", true}, {"invalid", false},
	} {
		t.Run("flag="+tc.value, func(t *testing.T) {
			if tc.value != "" {
				setBackupFlag(t, segBackupPushCmd.InheritedFlags(), config.ToFlagName(config.GPAoDelta), tc.value)
			}
			got, err := readAODelta()
			if tc.value == "invalid" {
				require.ErrorContains(t, err, config.GPAoDelta)
				require.ErrorIs(t, err, strconv.ErrSyntax)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
