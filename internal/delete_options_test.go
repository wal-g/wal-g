package internal_test

import (
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
)

func TestDeleteRejectsFutureLocalTimestamp(t *testing.T) {
	future := time.Now().AddDate(0, 0, 2).Format("2006-01-02T15:04:05")
	cmd := &cobra.Command{}
	cmd.Flags().String("after", "", "")
	require.NoError(t, cmd.ParseFlags([]string{"FULL", "1", "--after", future}))
	require.EqualError(t, internal.DeleteRetainArgsValidator(cmd, cmd.Flags().Args()), "cannot delete retain future date")
	require.EqualError(t, internal.DeleteBeforeArgsValidator(cmd, []string{future}), "cannot delete before future date")
}

func TestRecoveryArgumentsRequireExplicitNames(t *testing.T) {
	for _, name := range []string{"LATEST", "FIND_FULL", "../B1", "a/b", "a\\b", "B*", "/B1", "..", "aosegments", "paxfiles"} {
		require.Error(t, internal.ValidateRecoveryName(name), name)
	}
	cmd := &cobra.Command{}
	o := internal.RecoveryOptions{}
	o.AddFlags(cmd)
	o.DeleteUnusedLogs = true
	require.Error(t, o.Validate(cmd, []string{"B1"}, cobra.ExactArgs(1)))
	o.AllowBroken = true
	require.NoError(t, o.Validate(cmd, []string{"B1", "B2"}, cobra.ExactArgs(1)))
	cmd.Flags().String(internal.DeleteTargetUserDataFlag, "data", "")
	require.Error(t, o.Validate(cmd, []string{"B1"}, cobra.ExactArgs(1)))
}
