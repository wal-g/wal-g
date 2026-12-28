package internal_test

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
)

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

func TestDeleteRetainArguments(t *testing.T) {
	cmd := &cobra.Command{}
	for _, args := range [][]string{{"3"}, {"FULL", "3"}, {"FIND_FULL", "3"}} {
		require.NoError(t, internal.DeleteRetainArgsValidator(cmd, args), args)
	}
	// An unknown modifier must not run as FIND_FULL, which can delete more than FULL.
	for _, args := range [][]string{{}, {"full", "3"}, {"3", "1"}, {"FULL", "3", "1"}, {"FULL"}, {"FULL", "0"}} {
		require.Error(t, internal.DeleteRetainArgsValidator(cmd, args), args)
	}
}
