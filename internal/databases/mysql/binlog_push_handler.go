package mysql

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path"
	"path/filepath"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

const BinlogCacheFileName = ".walg_mysql_binlogs_cache"

type LogsCache struct {
	LastArchivedBinlog string `json:"LastArchivedBinlog"`
}

// BinlogUploadContext holds shared settings and storage handles for one binlog-push invocation.
type BinlogUploadContext struct {
	Uploader      internal.Uploader
	RootFolder    storage.Folder
	BinlogsFolder string
	Flavor        string
	GTIDPurged    mysql.GTIDSet
	CheckGTIDs    bool
	TrackGaps     bool
	CacheFileName string
	UntilBinlog   string
}

// binlogGtidFilter decides whether a binlog needs uploading based on archived GTIDs.
// Implementations read the headers required by each database flavor.
type binlogGtidFilter interface {
	isValid() bool
	shouldUpload(binlog, nextBinlog string) bool
}

func HandleBinlogPush(ctx context.Context, uploader internal.Uploader, untilBinlog string, checkGTIDs bool) {
	conn, err := getMySQLConnection(ctx)
	tracelog.ErrorLogger.FatalOnError(err)
	defer utility.LoggedClose(conn, "")

	binlogsFolder, err := getMySQLBinlogsFolder(conn)
	tracelog.ErrorLogger.FatalOnError(err)

	binlogs, err := getMySQLBinlogs(conn)
	tracelog.ErrorLogger.FatalOnError(err)

	flavor, err := getMySQLFlavor(conn)
	tracelog.ErrorLogger.FatalOnError(err)

	trackGaps, err := conf.GetBoolSettingDefault(conf.MysqlBinlogGapTracking, false)
	tracelog.ErrorLogger.FatalOnError(err)

	gtidPurged, err := getMySQLGTIDPurged(conn, flavor)
	tracelog.ErrorLogger.FatalOnError(err)

	usr, err := user.Current()
	tracelog.ErrorLogger.FatalOnError(err)
	cacheFileName := filepath.Join(usr.HomeDir, BinlogCacheFileName)

	uploadCtx := &BinlogUploadContext{
		Uploader:      uploader,
		BinlogsFolder: binlogsFolder,
		Flavor:        flavor,
		GTIDPurged:    gtidPurged,
		CheckGTIDs:    checkGTIDs,
		TrackGaps:     trackGaps,
		CacheFileName: cacheFileName,
		UntilBinlog:   untilBinlog,
	}
	err = pushBinlogs(ctx, uploadCtx, binlogs)
	tracelog.ErrorLogger.FatalOnError(err)
}

//gocyclo:ignore
func pushBinlogs(ctx context.Context, uploadCtx *BinlogUploadContext, binlogs []string) error {
	uploader := uploadCtx.Uploader
	binlogsFolder := uploadCtx.BinlogsFolder

	uploadCtx.RootFolder = uploader.Folder()
	uploader.ChangeDirectory(BinlogPath)

	cache := getCache(uploadCtx.CacheFileName)
	if len(binlogs) > 0 && cache.LastArchivedBinlog != "" {
		if BinlogPrefix(binlogs[0]) != BinlogPrefix(cache.LastArchivedBinlog) ||
			BinlogNum(binlogs[len(binlogs)-1]) < BinlogNum(cache.LastArchivedBinlog) {
			tracelog.WarningLogger.Printf("binlog was reset or naming (%s => %s), clearing cache",
				cache.LastArchivedBinlog, binlogs[0])
			cache = LogsCache{}
		}
	}

	archiveHelper, err := initializeBinlogArchiveHelper(ctx, uploadCtx)
	if err != nil {
		return err
	}

	filter := archiveHelper.newGTIDFilter(binlogsFolder)
	// Non-empty results contain binlogs to upload plus one successor needed only for metadata.
	filteredBinlogs, lastSkippedBinlog := filterBinlogsForUpload(binlogs, cache.LastArchivedBinlog, uploadCtx.UntilBinlog, filter)
	if lastSkippedBinlog != "" {
		cache.LastArchivedBinlog = lastSkippedBinlog
		putCache(cache, uploadCtx.CacheFileName)
	}

	// Nothing to upload
	if len(filteredBinlogs) == 0 {
		return nil
	}

	next, err := openBinlogFile(binlogsFolder, filteredBinlogs[0], archiveHelper)
	if err != nil {
		return err
	}

	// We expect no gaps between the selected local binlog files, so check only before the first upload.
	changed, err := archiveHelper.updateGaps(&next.metadata)
	tracelog.WarningLogger.PrintOnError(err)
	if changed {
		binlogSentinelDto := archiveHelper.toDTO()
		if err := UploadBinlogSentinel(ctx, uploadCtx.RootFolder, &binlogSentinelDto); err != nil {
			return err
		}
	}

	for _, nextBinlog := range filteredBinlogs[1:] {
		current := next
		next, err = openBinlogFile(binlogsFolder, nextBinlog, archiveHelper)
		if err != nil {
			return err
		}

		if err = uploadBinlog(ctx, uploader, current.file); err != nil {
			return err
		}
		utility.LoggedClose(current.file, "failed to close binlog")

		if uploadCtx.CheckGTIDs {
			err = archiveHelper.addBinlogMetadata(&current.metadata, &next.metadata)
			tracelog.WarningLogger.PrintOnError(err)
			binlogSentinelDto := archiveHelper.toDTO()
			if err := UploadBinlogSentinel(ctx, uploadCtx.RootFolder, &binlogSentinelDto); err != nil {
				return err
			}
		}

		cache.LastArchivedBinlog = current.metadata.BinlogName
		putCache(cache, uploadCtx.CacheFileName)
	}
	utility.LoggedClose(next.file, "failed to close binlog")
	if uploadCtx.CheckGTIDs {
		err := internal.PruneOldObjectVersions(ctx, uploadCtx.RootFolder, BinlogSentinelPath)
		tracelog.WarningLogger.PrintOnError(err)
	}
	return nil
}

type openedBinlog struct {
	file     *os.File
	metadata BinlogMetadata
}

// openBinlogFile opens a binlog and reads its metadata, logging metadata errors without failing.
// The caller must close the returned file.
func openBinlogFile(binlogsFolder, binlog string, archiveHelper binlogArchiveHelper) (*openedBinlog, error) {
	filename := path.Join(binlogsFolder, binlog)
	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to open binlog %s: %w", filename, err)
	}
	previousGTIDs, err := archiveHelper.readPreviousGTIDs(file)
	tracelog.WarningLogger.PrintOnError(err)
	return &openedBinlog{
		file:     file,
		metadata: BinlogMetadata{BinlogName: binlog, previousGTIDs: previousGTIDs},
	}, nil
}

func uploadBinlog(ctx context.Context, uploader internal.Uploader, file *os.File) error {
	tracelog.InfoLogger.Printf("Archiving %s", path.Base(file.Name()))
	if err := uploader.UploadFile(ctx, file); err != nil {
		return fmt.Errorf("failed to upload binlog %s: %w", file.Name(), err)
	}
	return nil
}

// filterBinlogsForUpload returns binlogs to upload plus their successor for metadata.
// It also returns the last binlog skipped by the GTID check so its progress can be cached.
// It returns an empty slice when no binlogs need uploading.
func filterBinlogsForUpload(binlogs []string, lastArchivedBinlog string, untilBinlog string,
	filter binlogGtidFilter) ([]string, string) {
	if len(binlogs) == 0 {
		return binlogs, ""
	}

	// Exclude the active binlog from uploads.
	start, end := 0, len(binlogs)-1
	lastSkippedBinlog := ""

	// If we have local cache - use it to skip all previously uploaded files
	if lastArchivedBinlog != "" {
		for start < end && BinlogNum(binlogs[start]) <= BinlogNum(lastArchivedBinlog) {
			tracelog.DebugLogger.Printf("Skip binlog %v (archived binlog check)\n", binlogs[start])
			start++
		}
	}

	// Apply the exclusive upper bound.
	if untilBinlog != "" {
		for i := start; i < end; i++ {
			if BinlogNum(binlogs[i]) >= BinlogNum(untilBinlog) {
				end = i
				break
			}
		}
	}

	// Skip the initial files whose GTIDs are already archived.
	if filter != nil && filter.isValid() {
		for start < end {
			if filter.shouldUpload(binlogs[start], binlogs[start+1]) {
				break
			}
			tracelog.DebugLogger.Printf("Skip binlog %v (gtid check)\n", binlogs[start])
			lastSkippedBinlog = binlogs[start]
			start++
		}
	}

	// return empty slice if nothing to upload
	if start == end {
		return []string{}, lastSkippedBinlog
	}

	// Retain the final file only for reading the preceding file's end-state GTID header.
	return binlogs[start : end+1], lastSkippedBinlog
}

// initializeBinlogArchiveHelper reads the sentinel and selects the metadata helper for this run.
func initializeBinlogArchiveHelper(ctx context.Context, uploadCtx *BinlogUploadContext) (binlogArchiveHelper, error) {
	if !uploadCtx.CheckGTIDs {
		return noopBinlogArchiveHelper{}, nil
	}

	sentinel, err := readBinlogSentinel(ctx, uploadCtx.RootFolder)
	if err != nil {
		return nil, err
	}

	return newBinlogArchiveHelper(sentinel, uploadCtx.Flavor, uploadCtx.GTIDPurged, uploadCtx.TrackGaps)
}

func readBinlogSentinel(ctx context.Context, folder storage.Folder) (BinlogSentinelDto, error) {
	var sentinel BinlogSentinelDto
	if err := FetchBinlogSentinel(ctx, folder, &sentinel); err != nil {
		// Use an empty sentinel if none exists.
		var notFound storage.ObjectNotFoundError
		if errors.As(err, &notFound) {
			return BinlogSentinelDto{}, nil
		}
		// Use an empty sentinel if JSON decoding fails.
		var syntaxError *json.SyntaxError
		var typeError *json.UnmarshalTypeError
		if errors.As(err, &syntaxError) || errors.As(err, &typeError) {
			tracelog.WarningLogger.Printf("Failed to parse binlog sentinel; using an empty sentinel: %v", err)
			return BinlogSentinelDto{}, nil
		}
		return BinlogSentinelDto{}, fmt.Errorf("failed to read binlog sentinel: %w", err)
	}

	tracelog.InfoLogger.Printf("Fetched binlog sentinel: %s", &sentinel)
	return sentinel, nil
}

func getMySQLBinlogs(conn *client.Conn) ([]string, error) {
	var result []string
	// SHOW BINARY LOGS acquire binlog mutex and may hang while mysql is committing huge transactions
	// so we read binlog index from the disk with no locking
	r, err := conn.Execute("SELECT @@log_bin_index")
	if err != nil {
		return nil, fmt.Errorf("failed to query mysql variable: %w", err)
	}
	defer r.Close()
	binlogIndex, err := r.GetString(0, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to query mysql variable: %w", err)
	}
	fh, err := os.Open(binlogIndex)
	if err != nil {
		return nil, fmt.Errorf("failed to open binlog index: %w", err)
	}
	s := bufio.NewScanner(fh)
	for s.Scan() {
		binlog := path.Base(s.Text())
		result = append(result, binlog)
	}
	// binlogs in index files are already sorted actually, so we don't need to sort them again
	return result, nil
}

func getMySQLBinlogsFolder(conn *client.Conn) (string, error) {
	r, err := conn.Execute("SHOW VARIABLES LIKE 'log_bin_basename'")
	if err != nil {
		return "", err
	}
	defer r.Close()
	logBinBasename, err := r.GetString(0, 1)
	if err != nil {
		return "", err
	}
	return path.Dir(logBinBasename), nil
}

func getCache(cacheFileName string) LogsCache {
	var cache LogsCache
	data, err := os.ReadFile(cacheFileName)
	if err == nil {
		err = json.Unmarshal(data, &cache)
		if err == nil {
			return cache
		}
	}
	if os.IsNotExist(err) {
		tracelog.InfoLogger.Println("MySQL binlog cache does not exist")
	} else {
		tracelog.ErrorLogger.Printf("%+v\n", err)
	}
	return LogsCache{}
}

func putCache(cache LogsCache, cacheFileName string) {
	marshal, err := json.Marshal(&cache)
	if err == nil {
		err = os.WriteFile(cacheFileName, marshal, 0644)
		if err != nil {
			tracelog.ErrorLogger.Printf("Failed to write MySQL binlog cache file: %v\n", err)
		}
	}
}
