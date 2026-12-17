package utility

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
)

func LoggedClose(c io.Closer, errmsg string) {
	err := c.Close()
	if errmsg == "" {
		errmsg = "Problem with closing object"
	}
	// A file may already be closed early, e.g. by WriteLocalFile on a failed copy.
	if err != nil && !errors.Is(err, os.ErrClosed) {
		tracelog.ErrorLogger.Printf("%s: %v", errmsg, err)
	}
}

type ContextCloser interface {
	Close(ctx context.Context) error
}

func LoggedCloseContext(ctx context.Context, c ContextCloser, errmsg string) {
	err := c.Close(ctx)
	if errmsg == "" {
		errmsg = "Problem with closing object"
	}
	if err != nil {
		tracelog.ErrorLogger.Printf("%s: %v", errmsg, err)
	}
}

func LoggedSync(file *os.File, errmsg string, fsync bool) {
	if fsync {
		err := file.Sync()
		if errmsg == "" {
			errmsg = "Problem with file sync"
		}
		if err != nil && !errors.Is(err, os.ErrClosed) {
			tracelog.ErrorLogger.Printf("%s: %v", errmsg, err)
		}
	}
}

const (
	VersionStr       = "005"
	BaseBackupPath   = "basebackups_" + VersionStr + "/"
	CatchupPath      = "catchup_" + VersionStr + "/"
	WalPath          = "wal_" + VersionStr + "/"
	SegmentsPath     = "segments_" + VersionStr
	BackupNamePrefix = "base_"
	BackupTimeFormat = "20060102T150405Z" // timestamps in that format should be lexicographically sorted

	// utility.SentinelSuffix is a suffix of backup finish sentinel file
	SentinelSuffix         = "_backup_stop_sentinel.json"
	CompressedBlockMaxSize = 20 << 20
	CopiedBlockMaxSize     = CompressedBlockMaxSize
	MetadataFileName       = "metadata.json"
	StreamMetadataFileName = "stream_metadata.json"
)

// MaxTime not really the maximal value, but high enough.
var MaxTime time.Time

func init() {
	var err error
	MaxTime, err = time.Parse(BackupTimeFormat, "99991231T235959Z")
	if err != nil {
		panic(fmt.Sprintf("failed to parse MaxTime: %v", err))
	}
}

// Empty is used for channel signaling.
type Empty struct{}

func Min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func Max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func ToBytes(x interface{}) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, x)
	return buf.Bytes()
}

func AllZero(s []byte) bool {
	for _, v := range s {
		if v != 0 {
			return false
		}
	}
	return true
}

func SanitizePath(path string) string {
	return strings.TrimLeft(path, "/")
}

func NormalizePath(path string) string {
	return strings.TrimRight(path, "/")
}

func IsInDirectory(path, directoryPath string) bool {
	path = filepath.ToSlash(path)
	directoryPath = filepath.ToSlash(directoryPath)
	relativePath, err := filepath.Rel(directoryPath, path)
	relativePath = filepath.ToSlash(relativePath)
	if err != nil {
		return false
	}
	return relativePath == "." ||
		NormalizePath(NormalizePath(directoryPath)+"/"+relativePath) == NormalizePath(path)
}

func PathsEqual(path1, path2 string) bool {
	return NormalizePath(filepath.ToSlash(path1)) == NormalizePath(filepath.ToSlash(path2))
}

// utility.ResolveSymlink converts path to physical if it is symlink
func ResolveSymlink(path string) string {
	resolve, err := filepath.EvalSymlinks(path)
	if err != nil {
		// TODO: Consider descriptive panic here and other checks
		// Directory may be absent etc.
		return path
	}
	// to slash for windows converting
	resolve = filepath.ToSlash(resolve)
	return resolve
}

// AbsResolveSymlink first tries to turn 'path' to an absolute path, then calls ResolveSymlink.
// If 'path' can't be turned to an absolute path, keep the relative path.
func AbsResolveSymlink(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		// keep a trace of the errors, but keep going with 'path'
		tracelog.DebugLogger.Printf("could not convert path to absolute path: %s", err)
		abs = path
	}

	return ResolveSymlink(abs)
}

func GetFileExtension(filePath string) string {
	ext := path.Ext(filePath)
	if ext != "" {
		ext = ext[1:]
	}
	return ext
}

func TrimFileExtension(filePath string) string {
	return strings.TrimSuffix(filePath, "."+GetFileExtension(filePath))
}

// AddFileExtension appends ".ext" to name, omitting the separator when ext is
// empty (e.g. "none" compression), to avoid a dangling trailing dot
func AddFileExtension(name, ext string) string {
	if ext == "" {
		return name
	}
	return name + "." + ext
}

func GetSubdirectoryRelativePath(subdirectoryPath string, directoryPath string) string {
	subdirectoryPath = filepath.ToSlash(subdirectoryPath)
	directoryPath = filepath.ToSlash(directoryPath)
	return NormalizePath(SanitizePath(strings.TrimPrefix(subdirectoryPath, directoryPath)))
}

// BytesPool holds []byte.
type BytesPool struct {
	pool chan []byte
}

// NewBytesPool creates new BytesPool.
func NewBytesPool(size int) *BytesPool {
	return &BytesPool{
		pool: make(chan []byte, size),
	}
}

const CopyBytesPoolSize = 2

var copyBytesPool = NewBytesPool(CopyBytesPoolSize)

// Get borrows []byte from the pool.
func (p *BytesPool) Get() []byte {
	var buf []byte
	select {
	case buf = <-p.pool:
	default:
		buf = make([]byte, CopiedBlockMaxSize)
	}
	return buf
}

// Put returns []byte to the pool.
func (p *BytesPool) Put(b []byte) {
	select {
	case p.pool <- b:
	default:
	}
}

// FastCopy copies data from src to dst in blocks of CopiedBlockMaxSize bytes
func FastCopy(dst io.Writer, src io.Reader) (int64, error) {
	buf := copyBytesPool.Get()
	defer copyBytesPool.Put(buf)

	return io.CopyBuffer(dst, src, buf)
}

func StripRightmostBackupName(path string) string {
	path = strings.Trim(path, "/")
	all := strings.SplitAfter(path, "/")
	return stripBackupSuffix(all[len(all)-1])
}

func StripLeftmostBackupName(path string) string {
	path = strings.Trim(path, "/")
	all := strings.Split(path, "/")
	return stripBackupSuffix(all[0])
}

func stripBackupSuffix(pathValue string) string {
	return strings.Split(pathValue, "_backup")[0]
}

func StripPrefixName(path string) string {
	path = strings.Trim(path, "/")
	all := strings.SplitAfter(path, "/")
	name := all[len(all)-1]
	return name
}

var patternLSN = "[0-9A-F]{24}"
var RegexpLSN = regexp.MustCompile(patternLSN)

// Strips the backup WAL file name.
func StripWalFileName(path string) string {
	foundLsn := RegexpLSN.FindAllString(path, 2)
	if len(foundLsn) > 0 {
		return foundLsn[0]
	}
	return strings.Repeat("Z", 24)
}

type ForbiddenActionError struct {
	error
}

func NewForbiddenActionError(message string) ForbiddenActionError {
	return ForbiddenActionError{errors.New(message)}
}

func (err ForbiddenActionError) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

// This function is needed for being cross-platform
func CeilTimeUpToMicroseconds(timeToCeil time.Time) time.Time {
	if timeToCeil.Nanosecond()%1000 != 0 {
		timeToCeil = timeToCeil.Add(time.Microsecond)
		timeToCeil = timeToCeil.Add(-time.Duration(timeToCeil.Nanosecond() % 1000))
	}
	return timeToCeil
}

func TimeNowCrossPlatformUTC() time.Time {
	return CeilTimeUpToMicroseconds(time.Now().In(time.UTC))
}

func TimeNowCrossPlatformLocal() time.Time {
	return CeilTimeUpToMicroseconds(time.Now())
}

var patternTimeRFC3339 = "[0-9]{8}T[0-9]{6}Z"
var regexpTimeRFC3339 = regexp.MustCompile(patternTimeRFC3339)

func TryFetchTimeRFC3999(name string) (string, bool) {
	times := regexpTimeRFC3339.FindAllString(name, 1)
	if len(times) > 0 {
		return times[0], true
	}
	return "", false
}

func ConcatByteSlices(slices ...[]byte) []byte {
	totalLen := 0
	for _, slice := range slices {
		totalLen += len(slice)
	}
	result := make([]byte, 0, totalLen)
	for _, slice := range slices {
		result = append(result, slice...)
	}
	return result
}

func SelectMatchingFiles(fileMask string, filePathsToFilter map[string]bool) (map[string]bool, error) {
	if fileMask == "" {
		return filePathsToFilter, nil
	}
	fileMask = "/" + fileMask
	result := make(map[string]bool)
	for filePathToFilter := range filePathsToFilter {
		matches, err := filepath.Match(fileMask, filePathToFilter)
		if err != nil {
			return nil, err
		}
		if matches {
			result[filePathToFilter] = true
		}
	}
	return result, nil
}

// ResetTimer safety resets timer (drains channel if required)
func ResetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// SignalHandler defines signal handler setup & shutdown representation
type SignalHandler struct {
	ctx    context.Context //nolint:containedctx // ctx drives the signal-handling goroutine lifetime
	ch     chan os.Signal
	cancel func()
}

// NewSignalHandler constructs SignalHandler and sets up signal mask
func NewSignalHandler(ctx context.Context, cancel func(), signals []os.Signal) *SignalHandler {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, signals...)
	sh := SignalHandler{ctx: ctx, ch: ch, cancel: cancel}
	go func() {
		select {
		case s := <-sh.ch:
			tracelog.InfoLogger.Printf("Received %s signal. Shutting down", s.String())
			sh.cancel()
		case <-sh.ctx.Done():
		}
	}()
	return &sh
}

// Close removes signal mask and call cancel func
func (sh *SignalHandler) Close() error {
	tracelog.InfoLogger.Printf("Removing sigmask. Shutting down")
	signal.Stop(sh.ch)
	sh.cancel()
	return nil
}

func StartCommandWithStdoutStderr(cmd *exec.Cmd) (io.ReadCloser, *bytes.Buffer, error) {
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}
	stderr := &bytes.Buffer{}
	cmd.Stderr = stderr
	err = cmd.Start()
	if err != nil {
		return nil, nil, err
	}
	return stdout, stderr, err
}

func StartCommandWithStdoutPipe(cmd *exec.Cmd) (io.ReadCloser, error) {
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	err = cmd.Start()
	if err != nil {
		return nil, err
	}
	return stdout, err
}

func ParseUntilTS(untilTS string) (time.Time, error) {
	if untilTS != "" {
		dt, err := time.Parse(time.RFC3339, untilTS)
		if err != nil {
			return time.Time{}, err
		}
		return dt, nil
	}
	// far future
	return MaxTime, nil
}

// MarshalEnumToString is used to write the string enum representation
// instead of int enum value to JSON
func MarshalEnumToString(enum fmt.Stringer) ([]byte, error) {
	buffer := bytes.NewBufferString(enum.String())
	return buffer.Bytes(), nil
}

func ScanToMap(rows *sql.Rows, dst map[string]interface{}) error {
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	args := make([]interface{}, len(columns))
	var garbage interface{}
	for i, field := range columns {
		if v, ok := dst[field]; ok {
			args[i] = v
		} else {
			args[i] = &garbage
		}
	}
	return rows.Scan(args...)
}
