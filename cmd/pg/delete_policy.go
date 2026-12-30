package pg

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/utility"
)

func init() {
	var file string
	cmd := &cobra.Command{
		Use:   "policy --file PATH",
		Short: "Preview or apply a backup retention policy on one storage",
		Args:  cobra.NoArgs,
		Run: func(cmd *cobra.Command, _ []string) {
			tracelog.ErrorLogger.FatalOnError(runDeletePolicy(cmd.Context(), file))
		},
	}
	cmd.Flags().StringVar(&file, "file", "", "YAML or JSON retention policy")
	cmd.Flags().StringVar(&targetStorage, "target-storage", "", targetStorageDescription)
	_ = cmd.MarkFlagRequired("file")
	deleteCmd.AddCommand(cmd)
}

func runDeletePolicy(ctx context.Context, file string) error {
	if useSentinelTime {
		return fmt.Errorf("delete policy always uses backup finish time")
	}
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer utility.LoggedClose(f, "Failed to close retention policy")
	policy, err := internal.ParseRetentionPolicy(f)
	if err != nil {
		return err
	}

	st, err := internal.ConfigureMultiStorage(ctx, confirmed)
	if err != nil {
		return err
	}
	defer utility.LoggedClose(st, "Failed to close storage")
	root, name, err := multistorage.PinStorage(ctx, st.RootFolder(), targetStorage)
	if err != nil {
		return err
	}
	return postgres.HandleDeletePolicy(ctx, root, name, policy, utility.TimeNowCrossPlatformUTC(), confirmed)
}
