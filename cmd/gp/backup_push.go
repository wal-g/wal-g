package gp

import (
	"fmt"
	"strconv"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/greenplum"
	"github.com/wal-g/wal-g/internal/multistorage/policies"
)

const (
	backupPushShortDescription = "Makes backup and uploads it to storage"

	permanentFlag         = "permanent"
	fullBackupFlag        = "full"
	addUserDataFlag       = "add-user-data"
	deltaFromUserDataFlag = "delta-from-user-data"
	deltaFromNameFlag     = "delta-from-name"
	countJournalsFlag     = "count-journals"
	turboFlag             = "turbo"

	permanentShorthand  = "p"
	fullBackupShorthand = "f"
)

var (
	// backupPushCmd represents the backupPush command
	backupPushCmd = &cobra.Command{
		Use:   "backup-push",
		Short: backupPushShortDescription, // TODO : improve description
		Args:  cobra.NoArgs,
		Run: func(cmd *cobra.Command, args []string) {
			internal.ConfigureLimiters()

			if deltaFromName == "" {
				deltaFromName = viper.GetString(conf.DeltaFromNameSetting)
			}
			if deltaFromUserData == "" {
				deltaFromUserData = viper.GetString(conf.DeltaFromUserDataSetting)
			}
			if userDataRaw == "" {
				userDataRaw = viper.GetString(conf.SentinelUserDataSetting)
			}
			userData, err := internal.UnmarshalSentinelUserData(userDataRaw)
			tracelog.ErrorLogger.FatalfOnError("Failed to unmarshal the provided UserData: %s", err)

			deltaBaseSelector, err := internal.NewDeltaBaseSelector(
				deltaFromName, deltaFromUserData, greenplum.NewGenericMetaFetcher())
			tracelog.ErrorLogger.FatalfOnError("Failed to find the base for a delta backup: %s", err)

			logsDir := viper.GetString(conf.GPLogsDirectory)

			segPollInterval, err := conf.GetDurationSetting(conf.GPSegmentsPollInterval)
			tracelog.ErrorLogger.FatalOnError(err)

			segPollRetries := viper.GetInt(conf.GPSegmentsPollRetries)

			rootFolder, err := getMultistorageRootFolder(cmd.Context(), true, policies.TakeFirstStorage)
			tracelog.ErrorLogger.FatalOnError(err)

			uploader, err := internal.ConfigureUploaderToFolder(rootFolder)
			tracelog.ErrorLogger.FatalOnError(err)

			delta, err := readDeltaOptions()
			tracelog.ErrorLogger.FatalOnError(err)
			isFull := requiresFullBackup(fullBackup, delta)
			arguments := greenplum.NewBackupArguments(uploader, permanent, isFull, userData, prepareSegmentFwdArgs(delta), logsDir,
				segPollInterval, segPollRetries, deltaBaseSelector, countJournals, pretty, jsonOutput)
			backupHandler, err := greenplum.NewBackupHandler(cmd.Context(), arguments)
			tracelog.ErrorLogger.FatalOnError(err)
			backupHandler.HandleBackupPush(cmd.Context())
		},
	}
	permanent   = false
	userDataRaw = ""
	turbo       = false

	deltaFromName     = ""
	deltaFromUserData = ""
	fullBackup        = false
	countJournals     = false
)

func requiresFullBackup(requestedFull bool, delta greenplum.DeltaOptions) bool {
	return requestedFull || (!delta.Heap && !delta.AO)
}

func readDeltaOptions() (greenplum.DeltaOptions, error) {
	heap, err := conf.GetBoolSettingDefault(conf.GPHeapDelta, true)
	if err != nil {
		return greenplum.DeltaOptions{}, fmt.Errorf("%s: %w", conf.GPHeapDelta, err)
	}
	ao, err := conf.GetBoolSettingDefault(conf.GPAoDelta, true)
	if err != nil {
		return greenplum.DeltaOptions{}, fmt.Errorf("%s: %w", conf.GPAoDelta, err)
	}
	return greenplum.DeltaOptions{Heap: heap, AO: ao}, nil
}

// prepare arguments that are going to be forwarded to segments
func prepareSegmentFwdArgs(delta greenplum.DeltaOptions) []greenplum.SegmentFwdArg {
	args := []greenplum.SegmentFwdArg{
		{Name: conf.ToFlagName(conf.GPHeapDelta), Value: strconv.FormatBool(delta.Heap)},
		{Name: conf.ToFlagName(conf.GPAoDelta), Value: strconv.FormatBool(delta.AO)},
		{Name: permanentFlag, Value: strconv.FormatBool(permanent)},
		{Name: countJournalsFlag, Value: strconv.FormatBool(countJournals)},
	}
	if turbo {
		args = append(args, greenplum.SegmentFwdArg{Name: turboFlag, Value: "true"})
	}
	return args
}

func init() {
	cmd.AddCommand(backupPushCmd)

	backupPushCmd.Flags().BoolVar(&pretty, PrettyFlag, false,
		"Prints more readable output in table format")
	backupPushCmd.Flags().BoolVar(&jsonOutput, JSONFlag, false,
		"Prints output in JSON format, multiline and indented if combined with --pretty flag")
	backupPushCmd.Flags().BoolVarP(&permanent, permanentFlag, permanentShorthand,
		false, "Pushes permanent backup")
	backupPushCmd.Flags().BoolVarP(&fullBackup, fullBackupFlag, fullBackupShorthand,
		false, "Make full backup-push")
	backupPushCmd.Flags().BoolVar(&turbo, turboFlag, false,
		"Ignore IO and network rate limits from config on Greenplum segments")
	backupPushCmd.Flags().StringVar(&userDataRaw, addUserDataFlag,
		"", "Write the provided user data to the backup sentinel and metadata files.")
	backupPushCmd.Flags().StringVar(&deltaFromName, deltaFromNameFlag,
		"", "Select the backup specified by name as the target for the delta backup")
	backupPushCmd.Flags().StringVar(&deltaFromUserData, deltaFromUserDataFlag,
		"", "Select the backup specified by UserData as the target for the delta backup")
	backupPushCmd.Flags().BoolVar(&countJournals, countJournalsFlag,
		false, "Create 'journal_<backup>' objects in storage and maintain the WAL volume required to get from one backup to the next")
}
