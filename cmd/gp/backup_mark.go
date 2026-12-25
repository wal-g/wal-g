package gp

import (
	"github.com/spf13/cobra"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/greenplum"
	"github.com/wal-g/wal-g/internal/multistorage/policies"
)

const (
	BackupMarkShortDescription = `Marks a backup permanent or impermanent.
WARNING: Modifying backup permanence updates the sentinel modification time.`

	BackupMarkLongDescription = `Marks a backup permanent by default, or impermanent when flag is provided.
Permanent backups are prevented from being removed when running delete.

WARNING: Marking or unmarking a backup updates its sentinel's modification
time. This may cause older backups to be treated as the latest backup,
affecting backup listing, restoration, incremental backup selection,
and time-based retention policies.

Use explicit backup names instead of LATEST after changing backup
permanence. Review deletion plans before using --confirm.`

	ImpermanentDescription = "Marks a backup impermanent"
	ImpermanentFlag        = "impermanent"
)

var (
	backupMarkCmd = &cobra.Command{
		Use:   "backup-mark backup_name",
		Short: BackupMarkShortDescription,
		Long:  BackupMarkLongDescription,
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			rootFolder, err := getMultistorageRootFolder(cmd.Context(), true, policies.TakeFirstStorage)
			tracelog.ErrorLogger.FatalOnError(err)
			uploader, err := internal.ConfigureUploaderToFolder(rootFolder)
			tracelog.ErrorLogger.FatalOnError(err)
			internal.HandleBackupMark(cmd.Context(), uploader, args[0], !toImpermanent,
				greenplum.NewGenericMetaInteractor())
		},
	}
	toImpermanent = false
)

func init() {
	backupMarkCmd.Flags().BoolVarP(&toImpermanent, ImpermanentFlag, "i", false, ImpermanentDescription)
	cmd.AddCommand(backupMarkCmd)
}
