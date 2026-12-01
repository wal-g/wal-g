package mysql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/copy"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

// HandleCopyBackup copy specific backups from one storage to another
func HandleCopyBackup(ctx context.Context, fromConfigFile, toConfigFile, backupName, prefix string) {
	from, fromConfig, err := internal.StorageAndConfigFromFile(ctx, fromConfigFile)
	tracelog.ErrorLogger.FatalOnError(err)
	to, toConfig, err := internal.StorageAndConfigFromFile(ctx, toConfigFile)
	tracelog.ErrorLogger.FatalOnError(err)
	plan, err := BuildCopyPlan(ctx, from.RootFolder(), to.RootFolder(), backupName, false, prefix)
	tracelog.ErrorLogger.FatalOnError(err)
	options, err := copy.OptionsFromConfigs(fromConfig, toConfig)
	tracelog.ErrorLogger.FatalOnError(err)
	tracelog.ErrorLogger.FatalOnError(copy.Execute(ctx, plan, options))
	tracelog.InfoLogger.Printf("Successfully copied backup %s.\n", backupName)
}

// HandleCopyBackup copy  all backups from one storage to another
func HandleCopyAll(ctx context.Context, fromConfigFile string, toConfigFile string) {
	HandleCopy(ctx, fromConfigFile, toConfigFile, "", false)
	tracelog.InfoLogger.Printf("Successfully copied all backups\n")
}

func HandleCopy(ctx context.Context, fromConfigFile, toConfigFile, backupName string, withHistory bool) {
	from, fromConfig, err := internal.StorageAndConfigFromFile(ctx, fromConfigFile)
	tracelog.ErrorLogger.FatalOnError(err)
	to, toConfig, err := internal.StorageAndConfigFromFile(ctx, toConfigFile)
	tracelog.ErrorLogger.FatalOnError(err)
	plan, err := BuildCopyPlan(ctx, from.RootFolder(), to.RootFolder(), backupName, withHistory, "")
	tracelog.ErrorLogger.FatalOnError(err)
	options, err := copy.OptionsFromConfigs(fromConfig, toConfig)
	tracelog.ErrorLogger.FatalOnError(err)
	tracelog.ErrorLogger.FatalOnError(copy.Execute(ctx, plan, options))
}

func BuildCopyPlan(
	ctx context.Context,
	from, to storage.Folder,
	backupName string,
	withHistory bool,
	prefix string,
) (*copy.Plan, error) {
	var binlogSentinelSnapshot []byte
	var hasBinlogSentinel bool
	if withHistory {
		var err error
		binlogSentinelSnapshot, hasBinlogSentinel, err = snapshotMySQLBinlogSentinel(ctx, from)
		if err != nil {
			return nil, err
		}
	}

	plan, err := copy.NewPlan(ctx, from, to)
	if err != nil {
		return nil, err
	}
	var names []string
	if backupName == "" {
		names, err = plan.ResolveBackupNames(ctx, backupName)
	} else {
		var backup internal.Backup
		backup, err = Backups.ByName(ctx, backupName, from)
		names = []string{backup.Name}
	}
	if err != nil {
		return nil, err
	}

	state := make(map[string]uint8)
	depths := make(map[string]int)
	historyStarts := make(map[string]string)
	for _, name := range names {
		sentinel, depth, err := addMySQLBackupChain(ctx, plan, name, prefix, state, depths)
		if err != nil {
			return nil, err
		}
		targetSentinel := path.Join(strings.TrimSuffix(utility.BaseBackupPath, "/"),
			internal.SentinelNameFromBackup(prefix+name))
		if err := plan.SetOrder(targetSentinel, copy.BackupCommitPhase, depth); err != nil {
			return nil, err
		}
		if withHistory && sentinel.BinLogStart != "" {
			binlogPrefix := BinlogPrefix(sentinel.BinLogStart)
			if current, ok := historyStarts[binlogPrefix]; !ok || BinlogNum(sentinel.BinLogStart) < BinlogNum(current) {
				historyStarts[binlogPrefix] = sentinel.BinLogStart
			}
		}
	}

	if withHistory {
		if err := addMySQLHistoriesToPlan(plan, historyStarts, binlogSentinelSnapshot, hasBinlogSentinel); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

func addMySQLHistoriesToPlan(
	plan *copy.Plan,
	historyStarts map[string]string,
	binlogSentinelSnapshot []byte,
	hasBinlogSentinel bool,
) error {
	if len(historyStarts) == 0 {
		return fmt.Errorf("selected MySQL backups contain no binlog recovery point")
	}
	for _, start := range historyStarts {
		if err := addMySQLHistory(plan, start); err != nil {
			return err
		}
	}
	if hasBinlogSentinel {
		plan.AddInlineWithoutRetention(BinlogSentinelPath, binlogSentinelSnapshot, copy.RecoveryMetadataPhase, true)
	}
	return nil
}

func snapshotMySQLBinlogSentinel(ctx context.Context, folder storage.Folder) ([]byte, bool, error) {
	reader, err := folder.ReadObject(ctx, BinlogSentinelPath)
	if err != nil {
		var notFound storage.ObjectNotFoundError
		if errors.As(err, &notFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read MySQL binlog sentinel: %w", err)
	}
	data, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil {
		return nil, false, fmt.Errorf("read MySQL binlog sentinel: %w", readErr)
	}
	if closeErr != nil {
		return nil, false, fmt.Errorf("close MySQL binlog sentinel: %w", closeErr)
	}
	return data, true, nil
}

func addMySQLBackupChain(
	ctx context.Context,
	plan *copy.Plan,
	name, prefix string,
	state map[string]uint8,
	depths map[string]int,
) (StreamSentinelDto, int, error) {
	if state[name] == 1 {
		return StreamSentinelDto{}, 0, fmt.Errorf("cycle in MySQL incremental backup chain at %q", name)
	}
	backup, err := internal.GetBackupByName(ctx, name, utility.BaseBackupPath, plan.From)
	if err != nil {
		return StreamSentinelDto{}, 0, err
	}
	reader, err := backup.Folder.ReadObject(ctx, internal.SentinelNameFromBackup(name))
	if err != nil {
		return StreamSentinelDto{}, 0, err
	}
	raw, err := io.ReadAll(reader)
	if err := errors.Join(err, reader.Close()); err != nil {
		return StreamSentinelDto{}, 0, err
	}
	var sentinel StreamSentinelDto
	if err := json.Unmarshal(raw, &sentinel); err != nil {
		return StreamSentinelDto{}, 0, fmt.Errorf("read MySQL backup %q sentinel: %w", name, err)
	}
	if state[name] == 2 {
		return sentinel, depths[name], nil
	}
	state[name] = 1
	depth := 0
	if sentinel.IncrementFrom != nil {
		_, parentDepth, err := addMySQLBackupChain(ctx, plan, *sentinel.IncrementFrom, prefix, state, depths)
		if err != nil {
			return StreamSentinelDto{}, 0, err
		}
		depth = parentDepth + 1
	}

	if err := plan.AddBackup(name, prefix+name); err != nil {
		return StreamSentinelDto{}, 0, err
	}
	raw, err = rewriteSentinelForCopy(raw, &sentinel, prefix)
	if err != nil {
		return StreamSentinelDto{}, 0, fmt.Errorf("rewrite MySQL backup %q sentinel: %w", name, err)
	}
	target := path.Join(utility.BaseBackupPath, internal.SentinelNameFromBackup(prefix+name))
	plan.AddInline(target, raw, copy.BackupCommitPhase, false)
	if err := plan.SetOrder(target, copy.BackupCommitPhase, depth); err != nil {
		return StreamSentinelDto{}, 0, err
	}
	depths[name] = depth
	state[name] = 2
	return sentinel, depth, nil
}

func rewriteSentinelForCopy(raw []byte, sentinel *StreamSentinelDto, prefix string) ([]byte, error) {
	if prefix == "" {
		return raw, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if sentinel.IncrementFrom != nil {
		fields["DeltaFrom"], _ = json.Marshal(prefix + *sentinel.IncrementFrom)
	}
	if sentinel.IncrementFullName != nil {
		fields["DeltaFullName"], _ = json.Marshal(prefix + *sentinel.IncrementFullName)
	}
	return json.Marshal(fields)
}

func addMySQLHistory(plan *copy.Plan, start string) error {
	type binlogObject struct {
		path string
		name string
		num  int
	}
	prefix := BinlogPrefix(start)
	startNum := BinlogNum(start)
	objects := make([]binlogObject, 0)
	seen := make(map[int]bool)
	for _, object := range plan.SourceObjects() {
		if !strings.HasPrefix(object.GetName(), BinlogPath) {
			continue
		}
		logicalName := copy.StripCompressionExtension(path.Base(object.GetName()))
		if !strings.HasPrefix(logicalName, prefix+".") {
			continue
		}
		number := BinlogNum(logicalName)
		if number < startNum {
			continue
		}
		objects = append(objects, binlogObject{path: object.GetName(), name: logicalName, num: number})
		seen[number] = true
	}
	if len(objects) == 0 {
		return fmt.Errorf("no MySQL binlogs found at or after %q", start)
	}
	slices.SortFunc(objects, func(a, b binlogObject) int { return a.num - b.num })
	for number := startNum; number <= objects[len(objects)-1].num; number++ {
		if !seen[number] {
			return fmt.Errorf("gap in MySQL binlog history: %s.%d is missing", prefix, number)
		}
	}
	for _, object := range objects {
		if err := plan.AddObject(object.path, object.path, copy.PayloadPhase, false); err != nil {
			return err
		}
	}
	return nil
}
