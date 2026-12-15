package pg

import (
	"context"

	"github.com/spf13/cobra"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/internal/multistorage/policies"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

const UseSentinelTimeFlag = "use-sentinel-time"
const UseSentinelTimeDescription = "Use backup creation time from sentinel for backups ordering."
const DeleteGarbageExamples = `  garbage           Deletes outdated WAL archives and leftover backups files from storage
  garbage ARCHIVES  Deletes only outdated WAL archives from storage
  garbage BACKUPS   Deletes only leftover backups files from storage`
const DeleteGarbageUse = "garbage [ARCHIVES|BACKUPS]"
const afterFlag = "after"
const skipRetainedFlag = "skip-retained"

var recoveryDelete internal.RecoveryOptions

var confirmed = false
var deleteWithoutBackups = false
var useSentinelTime = false
var deleteTargetUserData = ""

// deleteCmd represents the delete command
var deleteCmd = &cobra.Command{
	Use:   "delete",
	Short: internal.DeleteShortDescription, // TODO : improve description
}

var deleteBeforeCmd = &cobra.Command{
	Use:     internal.DeleteBeforeUsageExample, // TODO : improve description
	Example: internal.DeleteBeforeExamples,
	Args:    internal.DeleteBeforeArgsValidator,
	Run:     runDeleteBefore,
}

var deleteRetainCmd = &cobra.Command{
	Use:       internal.DeleteRetainUsageExample, // TODO : improve description
	Example:   internal.DeleteRetainExamples,
	ValidArgs: internal.StringModifiers,
	Args:      internal.DeleteRetainArgsValidator,
	Run:       runDeleteRetain,
}

var deleteEverythingCmd = &cobra.Command{
	Use:       internal.DeleteEverythingUsageExample, // TODO : improve description
	Example:   internal.DeleteEverythingExamples,
	ValidArgs: internal.StringModifiersDeleteEverything,
	Args:      internal.DeleteEverythingArgsValidator,
	Run:       runDeleteEverything,
}

var deleteTargetCmd = &cobra.Command{
	Use:     internal.DeleteTargetUsageExample, // TODO : improve description
	Example: internal.DeleteTargetExamples,
	Args: func(cmd *cobra.Command, args []string) error {
		return recoveryDelete.Validate(cmd, args, internal.DeleteTargetArgsValidator)
	},
	Run: runDeleteTarget,
}

var deleteGarbageCmd = &cobra.Command{
	Use:     DeleteGarbageUse,
	Example: DeleteGarbageExamples,
	Args:    DeleteGarbageArgsValidator,
	Run:     runDeleteGarbage,
}

func runDeleteBefore(cmd *cobra.Command, args []string) {
	folder := configureFolder(cmd.Context())

	permanentBackups, permanentWals, err := postgres.GetPermanentBackupsAndWalsChecked(cmd.Context(), folder)
	tracelog.ErrorLogger.FatalOnError(err)

	deleteHandler, err := postgres.NewDeleteHandler(cmd.Context(), folder, permanentBackups, permanentWals, useSentinelTime)
	tracelog.ErrorLogger.FatalOnError(err)

	deleteHandler.HandleDeleteBefore(cmd.Context(), args, confirmed)
}

func runDeleteRetain(cmd *cobra.Command, args []string) {
	folder := configureFolder(cmd.Context())

	permanentBackups, permanentWals, err := postgres.GetPermanentBackupsAndWalsChecked(cmd.Context(), folder)
	tracelog.ErrorLogger.FatalOnError(err)

	deleteHandler, err := postgres.NewDeleteHandler(cmd.Context(), folder, permanentBackups, permanentWals, useSentinelTime)
	tracelog.ErrorLogger.FatalOnError(err)

	afterValue, _ := cmd.Flags().GetString(afterFlag)
	if afterValue == "" {
		deleteHandler.HandleDeleteRetain(cmd.Context(), args, confirmed)
	} else {
		deleteHandler.HandleDeleteRetainAfter(cmd.Context(), append(args, afterValue), confirmed)
	}
}

func runDeleteEverything(cmd *cobra.Command, args []string) {
	folder := configureFolder(cmd.Context())

	permanentBackups, permanentWals, err := postgres.GetPermanentBackupsAndWalsChecked(cmd.Context(), folder)
	tracelog.ErrorLogger.FatalOnError(err)

	deleteHandler, err := postgres.NewDeleteHandler(cmd.Context(), folder, permanentBackups, permanentWals, useSentinelTime)
	tracelog.ErrorLogger.FatalOnError(err)

	permanentBackupNames := make([]string, 0, len(permanentBackups))
	for backup, isPerm := range permanentBackups {
		if isPerm {
			permanentBackupNames = append(permanentBackupNames, backup.Name)
		}
	}
	deleteHandler.HandleDeleteEverything(cmd.Context(), args, permanentBackupNames, confirmed)
}

func runDeleteTarget(cmd *cobra.Command, args []string) {
	if recoveryDelete.AllowBroken {
		err := internal.RunRecoveryDeletion(cmd.Context(), recoveryDelete, args, confirmed, postgres.PlanRecoveryDeletion)
		tracelog.ErrorLogger.FatalOnError(err)
		return
	}

	folder := configureFolder(cmd.Context())

	findFullBackup := false
	modifier := internal.ExtractDeleteTargetModifierFromArgs(args)
	if modifier == internal.FindFullDeleteModifier {
		findFullBackup = true
		// remove the extracted modifier from args
		args = args[1:]
	}

	deleteHandler, err := postgres.NewDeleteHandler(cmd.Context(), folder, nil, nil, useSentinelTime)
	tracelog.ErrorLogger.FatalOnError(err)
	targetBackupSelector, err := internal.CreateTargetDeleteBackupSelector(cmd, args, deleteTargetUserData, postgres.NewGenericMetaFetcher())
	tracelog.ErrorLogger.FatalOnError(err)

	target := deleteHandler.HandleDeleteTarget(cmd.Context(), targetBackupSelector, confirmed, findFullBackup)

	internal.DeleteJournalInfo(cmd.Context(), folder, target.GetBackupName(), utility.WalPath, confirmed)
}

func runDeleteGarbage(cmd *cobra.Command, args []string) {
	ctx := garbageDeletionContext(cmd)
	folder := configureFolder(ctx)

	permanentBackups, permanentWals, err := postgres.GetPermanentBackupsAndWalsChecked(ctx, folder)
	tracelog.ErrorLogger.FatalOnError(err)

	deleteHandler, err := postgres.NewDeleteHandler(ctx, folder, permanentBackups, permanentWals, false)
	tracelog.ErrorLogger.FatalOnError(err)

	err = deleteHandler.HandleDeleteGarbage(ctx, args, confirmed, deleteWithoutBackups)
	tracelog.ErrorLogger.FatalOnError(err)
}

// The option belongs to this invocation, not to the storage configuration.
func garbageDeletionContext(cmd *cobra.Command) context.Context {
	ctx := cmd.Context()
	skip, _ := cmd.Flags().GetBool(skipRetainedFlag)
	if skip {
		return storage.WithSkipRetainedDeletion(ctx)
	}
	return ctx
}

func configureFolder(ctx context.Context) storage.Folder {
	multiSt, err := internal.ConfigureMultiStorage(ctx, true)
	tracelog.ErrorLogger.FatalfOnError("Failed to configure multi-storage: %v", err)

	rootFolder, err := multistorage.UseAllAliveStorages(ctx, multiSt.RootFolder())
	tracelog.InfoLogger.Printf("Backup to delete will be searched in storages: %v", multistorage.UsedStorages(rootFolder))
	tracelog.ErrorLogger.FatalOnError(err)
	return multistorage.SetPolicies(rootFolder, policies.UniteAllStorages)
}

func DeleteGarbageArgsValidator(cmd *cobra.Command, args []string) error {
	modifiers := []string{postgres.DeleteGarbageArchivesModifier, postgres.DeleteGarbageBackupsModifier}
	return internal.DeleteArgsValidator(args, modifiers, 0, 1)
}

func init() {
	recoveryDelete.AddFlags(deleteTargetCmd)
	Cmd.AddCommand(deleteCmd)

	deleteTargetCmd.Flags().StringVar(
		&deleteTargetUserData, internal.DeleteTargetUserDataFlag, "", internal.DeleteTargetUserDataDescription)
	deleteRetainCmd.Flags().StringP(afterFlag, "a", "", "Set the time after which retain backups")

	deleteGarbageCmd.Flags().Bool(skipRetainedFlag, false, "Skip S3 objects with active retention and continue cleanup")
	deleteGarbageCmd.Flags().BoolVar(&deleteWithoutBackups, "without-backup-check", false, "skip check for existing non-permanent backups")

	deleteCmd.AddCommand(deleteRetainCmd, deleteBeforeCmd, deleteEverythingCmd, deleteTargetCmd, deleteGarbageCmd)
	deleteCmd.PersistentFlags().BoolVar(&confirmed, internal.ConfirmFlag, false, "Confirms backup deletion")
	deleteCmd.PersistentFlags().BoolVar(&useSentinelTime, UseSentinelTimeFlag, false, UseSentinelTimeDescription)
}
