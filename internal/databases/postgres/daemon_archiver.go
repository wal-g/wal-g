package postgres

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/viper"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/asm"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/crypto/openpgp"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/internal/statistics"
	"golang.org/x/sync/semaphore"
)

type daemonArchiveJob struct {
	done       chan struct{}
	uploader   *WalUploader
	err        error
	markFailed bool
}

// daemonArchiver owns uploads across archive_command calls. At most C-1 jobs
// are speculative, reserving capacity for the WAL PostgreSQL actually needs.
// The existing ASM remains the persistent success record; only in-flight jobs
// and bounded candidate batches live in memory.
type daemonArchiver struct {
	ctx                           context.Context //nolint:containedctx // daemon lifetime, not a client connection
	cancel                        context.CancelFunc
	makeUploader                  func(context.Context) (*WalUploader, error)
	manager                       asm.ArchiveStatusManager
	workers, background           *semaphore.Weighted
	window                        int
	timeout                       time.Duration
	preventOverwrite, readyRename bool
	foreground                    chan struct{}
	wake                          chan struct{}
	stopped                       chan struct{}
	wg                            sync.WaitGroup
	mu                            sync.Mutex
	anchor                        string
	jobs                          map[string]*daemonArchiveJob
	retryAfter                    map[string]time.Time
	// uploadedHere holds the regular WALs that storage accepted during this
	// daemon's lifetime and that PostgreSQL has not yet been told about. An ASM
	// marker for any other WAL was left by an earlier process, or by something
	// else entirely, and is checked against storage before PostgreSQL is told
	// the WAL is archived: PostgreSQL may recycle the segment once it hears so.
	uploadedHere map[string]struct{}
	walInStorage func(ctx context.Context, uploader *WalUploader, filename string) (bool, error)
}

func walInStorage(ctx context.Context, uploader *WalUploader, filename string) (bool, error) {
	return internal.StorageFileExists(ctx, internal.NewFolderReader(uploader.Folder()), filepath.Base(filename))
}

func configureDaemonArchiver(ctx context.Context, st *multistorage.Storage) (*daemonArchiver, error) {
	// WAL delta shares recorder state with FlushFiles. Preserve its existing
	// batch lifetime until that mode has its own streaming-scheduler tests.
	if viper.GetBool(conf.UseWalDeltaSetting) {
		tracelog.InfoLogger.Println("WAL delta enabled: retaining batch WAL archiving")
		return nil, nil
	}
	concurrency, err := conf.GetMaxUploadConcurrency()
	if err != nil {
		return nil, err
	}
	timeout, err := conf.GetDurationSetting(conf.PgDaemonWALUploadTimeout)
	if err != nil {
		return nil, err
	}
	window := int(viper.GetInt32(conf.TotalBgUploadedLimit)) - 1
	manager := asm.NewNopASM()
	folder, err := internal.ConfigureArchiveStatusManager()
	if err != nil {
		// Foreground archiving is still useful without the optional success cache.
		tracelog.ErrorLogger.Printf("Disable background WAL archiving: %v", err)
		window = 0
	} else {
		manager = asm.NewDataFolderASM(folder)
	}
	pgpUploadKeys := new(openpgp.UploadKeyCache)
	a := newDaemonArchiver(ctx, concurrency, window, timeout, manager,
		func(ctx context.Context) (*WalUploader, error) {
			// Re-evaluate failover for each new WAL, not just at daemon startup.
			return prepareMultiStorageWalUploader(ctx, st.RootFolder(), "", pgpUploadKeys)
		})
	return a, nil
}

func newDaemonArchiver(ctx context.Context, concurrency, window int, timeout time.Duration,
	manager asm.ArchiveStatusManager, makeUploader func(context.Context) (*WalUploader, error)) *daemonArchiver {
	ctx, cancel := context.WithCancel(ctx)
	a := &daemonArchiver{
		ctx: ctx, cancel: cancel, makeUploader: makeUploader, manager: manager,
		workers:    semaphore.NewWeighted(int64(concurrency)),
		background: semaphore.NewWeighted(int64(concurrency - 1)),
		window:     window, timeout: timeout,
		preventOverwrite: viper.GetBool(conf.PreventWalOverwriteSetting),
		readyRename:      viper.GetBool(conf.PgReadyRename),
		foreground:       make(chan struct{}, 1), wake: make(chan struct{}, 1), stopped: make(chan struct{}),
		jobs: make(map[string]*daemonArchiveJob), retryAfter: make(map[string]time.Time),
		uploadedHere: make(map[string]struct{}), walInStorage: walInStorage,
	}
	if concurrency < 2 {
		a.window = 0
	}
	go a.scan()
	return a
}

func (a *daemonArchiver) Close() {
	a.cancel()
	<-a.stopped
	// Synchronize with the last Add; startJob checks cancellation under this lock.
	a.mu.Lock()
	a.mu.Unlock() //nolint:staticcheck // SA2001: barrier with startJob's final cancellation check and wg.Add
	a.wg.Wait()
}

func (a *daemonArchiver) notify() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (a *daemonArchiver) Push(ctx context.Context, filename string) error {
	select {
	case a.foreground <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-a.ctx.Done():
		return a.ctx.Err()
	}
	defer func() { <-a.foreground }()
	filename = filepath.Clean(filename)
	if isWalFilename(filepath.Base(filename)) {
		a.mu.Lock()
		a.anchor = filename
		a.mu.Unlock()
		a.notify() // Establish the directory/lower bound, even on an ASM hit.
	}
	started := time.Now()
	job, err := a.startJob(ctx, filename, false)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-a.ctx.Done():
		return a.ctx.Err()
	case <-job.done:
	}
	if job.err != nil {
		return job.err
	}
	if err := uploadLocalWalMetadata(ctx, filename, job.uploader.Uploader); err != nil {
		return err
	}
	if isWalFilename(filepath.Base(filename)) {
		if err := a.manager.UnmarkWalFile(filename); err != nil && !os.IsNotExist(err) {
			tracelog.ErrorLogger.Printf("unmark wal-g status for %s: %v", filename, err)
		}
		a.forgetUploadedThrough(filename)
	}
	statistics.WriteS3UploadTimeMetric(time.Since(started))
	return nil // No wait for unrelated speculative uploads.
}

func (a *daemonArchiver) startJob(ctx context.Context, filename string, background bool) (*daemonArchiveJob, error) {
	a.mu.Lock()
	job := a.jobs[filename]
	a.mu.Unlock()
	if job != nil {
		return job, nil
	}
	if background {
		if !a.background.TryAcquire(1) {
			return nil, nil
		}
		if !a.workers.TryAcquire(1) {
			a.background.Release(1)
			return nil, nil
		}
	} else {
		queueCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(a.ctx, cancel)
		err := a.workers.Acquire(queueCtx, 1)
		stop()
		cancel()
		if err != nil {
			return nil, err
		}
	}
	release := func() {
		a.workers.Release(1)
		if background {
			a.background.Release(1)
		}
	}
	a.mu.Lock()
	if err := a.ctx.Err(); err != nil {
		a.mu.Unlock()
		release()
		return nil, err
	}
	if job = a.jobs[filename]; job != nil {
		a.mu.Unlock()
		release()
		return job, nil
	}
	job = &daemonArchiveJob{done: make(chan struct{})}
	a.jobs[filename] = job
	a.wg.Add(1)
	a.mu.Unlock()
	go func() {
		defer a.wg.Done()
		ctx, cancel := context.WithTimeout(a.ctx, a.timeout)
		job.err = a.upload(ctx, filename, job, background)
		cancel()
		if job.err != nil {
			tracelog.ErrorLogger.Printf("WAL upload %s: %v", filename, job.err)
		}
		a.mu.Lock()
		if background && (job.err != nil || job.markFailed) {
			a.retryAfter[filename] = time.Now().Add(time.Second)
		} else if job.err == nil && !job.markFailed {
			delete(a.retryAfter, filename)
		}
		delete(a.jobs, filename)
		close(job.done)
		a.mu.Unlock()
		release()
		a.notify()
	}()
	return job, nil
}

func (a *daemonArchiver) upload(ctx context.Context, filename string, job *daemonArchiveJob, background bool) error {
	uploader, err := a.makeUploader(ctx)
	if err != nil {
		return err
	}
	job.uploader = uploader
	regularWAL := isWalFilename(filepath.Base(filename))
	if regularWAL && a.manager.IsWalAlreadyUploaded(filename) {
		confirmed, err := a.markerConfirmed(ctx, uploader, filename)
		if err != nil {
			return err
		}
		if confirmed {
			return nil
		}
	}
	if err := uploadWALFile(ctx, uploader, filename,
		a.preventOverwrite || strings.HasSuffix(filename, ".history")); err != nil {
		return err
	}
	// ASM strips extensions: do not create a marker for a .partial file that
	// could later be mistaken for the corresponding complete WAL segment.
	if !regularWAL {
		return nil
	}
	a.rememberUploaded(filename)
	if err := a.manager.MarkWalUploaded(filename); err != nil {
		job.markFailed = true // Avoid a tight re-upload loop if the ASM disk is full.
		tracelog.ErrorLogger.Printf("Error marking WAL %s as uploaded: %v", filename, err)
	} else if background && a.readyRename {
		tracelog.ErrorLogger.PrintOnError(uploader.PGArchiveStatusManager.RenameReady(filepath.Base(filename)))
	}
	return nil
}

// markerConfirmed reports whether an ASM marker for filename can be trusted.
// It can when this daemon uploaded the WAL itself. Otherwise the WAL must be
// in storage; when it is not, the stale marker is removed so that the caller
// uploads the WAL again.
func (a *daemonArchiver) markerConfirmed(ctx context.Context, uploader *WalUploader, filename string) (bool, error) {
	a.mu.Lock()
	_, here := a.uploadedHere[filename]
	a.mu.Unlock()
	if here {
		return true, nil
	}
	exists, err := a.walInStorage(ctx, uploader, filename)
	if err != nil {
		return false, fmt.Errorf("confirm %s is in storage: %w", filepath.Base(filename), err)
	}
	if exists {
		a.rememberUploaded(filename)
		return true, nil
	}
	tracelog.WarningLogger.Printf("WAL %s is marked as uploaded but is not in storage, uploading it again\n",
		filepath.Base(filename))
	if err := a.manager.UnmarkWalFile(filename); err != nil && !os.IsNotExist(err) {
		tracelog.ErrorLogger.Printf("unmark wal-g status for %s: %v", filename, err)
	}
	return false, nil
}

func (a *daemonArchiver) rememberUploaded(filename string) {
	a.mu.Lock()
	a.uploadedHere[filename] = struct{}{}
	a.mu.Unlock()
}

// forgetUploadedThrough drops filename and every earlier WAL of its directory
// once PostgreSQL has been told filename is archived: PostgreSQL archives in
// order, so it will not ask about them again, and the set stays bounded.
func (a *daemonArchiver) forgetUploadedThrough(filename string) {
	dir := filepath.Dir(filename)
	a.mu.Lock()
	defer a.mu.Unlock()
	for name := range a.uploadedHere {
		if name <= filename && filepath.Dir(name) == dir {
			delete(a.uploadedHere, name)
		}
	}
}

func (a *daemonArchiver) scan() {
	defer close(a.stopped)
	if a.window < 1 {
		<-a.ctx.Done()
		return
	}
	ticker := time.NewTicker(pollPauseDuration)
	defer ticker.Stop()
	var scan daemonArchiveScan
	defer scan.closeListing()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
		case <-a.wake:
		}
		anchor := a.scanAnchor()
		if anchor == "" {
			continue
		}
		a.refill(anchor, &scan)
	}
}

func (a *daemonArchiver) refill(anchor string, scan *daemonArchiveScan) {
	scan.follow(anchor)
	if len(scan.pending) == 0 {
		scan.pending = a.candidates(anchor, scan)
	}
	hadCandidates := len(scan.pending) > 0
	for len(scan.pending) > 0 {
		if a.ctx.Err() != nil {
			return
		}
		// Drain this bounded batch when directory progress is due. Preserve
		// the sequential cursor instead of skipping the unpredicted nearer run.
		canExtend := scan.canExtendPrediction(time.Now())
		if canExtend {
			a.extendPending(scan)
		}
		filename := scan.pending[0]
		if filename > anchor && a.needsUpload(filename) {
			if !a.retryFailed(anchor, filename) {
				return
			}
			job, err := a.startJob(a.ctx, filename, true)
			if err != nil || job == nil {
				break // Keep this candidate until a worker becomes available.
			}
		}
		scan.pending = scan.pending[1:]
		if canExtend {
			scan.cursor = max(scan.cursor, filename) // Follow the listed run after prediction ends.
		}
	}
	if len(scan.pending) == 0 {
		before := ""
		if hadCandidates {
			// Keep older retries moving, but discover the next batch before
			// allowing retries beyond the sequential cursor to take its slots.
			before = scan.cursor
		}
		a.retryFailed(anchor, before)
		if hadCandidates || scan.listing != nil {
			a.notify() // A batch is a memory bound, not an archival progress limit.
		}
	}
}

// Extend the nearer run before dispatching a far-ahead listed WAL.
func (a *daemonArchiver) extendPending(scan *daemonArchiveScan) {
	if scan.pending[0] <= scan.cursor {
		return
	}
	files := a.predictCandidates(scan.cursor)
	if len(files) == 0 {
		return
	}
	scan.cursor = files[len(files)-1]
	scan.pending = append(scan.pending, files...)
	slices.Sort(scan.pending)
	scan.pending = slices.Compact(scan.pending)
}

// Keep due retries until they can run, even when PostgreSQL is stuck on one WAL.
func (a *daemonArchiver) scanAnchor() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	for filename := range a.retryAfter {
		if filename <= a.anchor || filepath.Dir(filename) != filepath.Dir(a.anchor) {
			delete(a.retryAfter, filename)
		}
	}
	return a.anchor
}

func (a *daemonArchiver) retryCandidate(anchor string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var oldest string
	now := time.Now()
	for filename, retryAt := range a.retryAfter {
		if filename <= anchor || filepath.Dir(filename) != filepath.Dir(anchor) ||
			now.Before(retryAt) || a.jobs[filename] != nil {
			continue
		}
		if oldest == "" || filename < oldest {
			oldest = filename
		}
	}
	return oldest
}

// Retry failures below before, or all due retries if before is empty.
// Busy uploads and retry delays do not hold up the other workers.
func (a *daemonArchiver) retryFailed(anchor, before string) bool {
	for filename := a.retryCandidate(anchor); filename != ""; filename = a.retryCandidate(anchor) {
		if before != "" && filename >= before {
			return true
		}
		if !a.needsUpload(filename) {
			a.mu.Lock()
			if a.jobs[filename] == nil && !time.Now().Before(a.retryAfter[filename]) {
				delete(a.retryAfter, filename)
			}
			a.mu.Unlock()
			continue
		}
		job, err := a.startJob(a.ctx, filename, true)
		if err != nil || job == nil {
			return false
		}
	}
	return true
}

func (a *daemonArchiver) needsUpload(filename string) bool {
	if a.manager.IsWalAlreadyUploaded(filename) {
		return false
	}
	a.mu.Lock()
	busy := a.jobs[filename] != nil || time.Now().Before(a.retryAfter[filename])
	a.mu.Unlock()
	if busy {
		return false
	}
	_, err := os.Stat(filepath.Join(filepath.Dir(filename), archiveStatusDir, filepath.Base(filename)+readySuffix))
	return err == nil
}

const daemonArchiveRescanInterval = 5 * time.Second

// The cursor advances independently of client requests. Periodic streaming
// directory passes rediscover failures and late .ready files behind the cursor.
// Both predicted and listed candidates are retained in bounded batches while
// workers are busy; a large or sparse backlog does not need to fit in memory.
type daemonArchiveScan struct {
	dir             string
	cursor          string
	lastFullScan    time.Time
	lastListingRead time.Time
	nextRescan      time.Time
	pending         []string
	listing         *os.File
}

func (scan *daemonArchiveScan) canExtendPrediction(now time.Time) bool {
	deadline := scan.nextRescan
	if scan.listing != nil {
		deadline = scan.lastListingRead.Add(daemonArchiveRescanInterval)
	}
	return now.Before(deadline)
}

func (scan *daemonArchiveScan) closeListing() {
	if scan.listing != nil {
		_ = scan.listing.Close()
		scan.listing = nil
	}
}

func (scan *daemonArchiveScan) follow(anchor string) {
	dir := filepath.Dir(anchor)
	if scan.dir != dir {
		scan.closeListing()
		*scan = daemonArchiveScan{dir: dir, cursor: anchor, nextRescan: time.Now().Add(daemonArchiveRescanInterval)}
	}
	if anchor > scan.cursor {
		scan.cursor = anchor
	}
}

func (a *daemonArchiver) candidates(anchor string, scan *daemonArchiveScan) []string {
	scan.follow(anchor)
	files := a.predictCandidates(scan.cursor)
	var listed []string
	if scan.listing != nil {
		listed = a.listCandidates(anchor, scan)
	} else if !time.Now().Before(scan.nextRescan) || (len(files) == 0 && scan.lastFullScan.IsZero()) {
		scan.lastFullScan = time.Now()
		scan.nextRescan = scan.lastFullScan.Add(daemonArchiveRescanInterval)
		var err error
		scan.listing, err = os.Open(filepath.Join(scan.dir, archiveStatusDir))
		if err != nil {
			tracelog.ErrorLogger.Print(fmt.Errorf("scan archive_status: %w", err))
		} else {
			listed = a.listCandidates(anchor, scan)
		}
	}
	if len(files) > 0 {
		scan.cursor = files[len(files)-1]
	}
	// Retain both bounded batches, preferring the lowest filenames.
	files = append(files, listed...)
	slices.Sort(files)
	return slices.Compact(files)
}

func (a *daemonArchiver) predictCandidates(cursor string) []string {
	dir, name := filepath.Dir(cursor), filepath.Base(cursor)
	files := make([]string, 0, a.window)
	for len(files) < a.window {
		next, err := GetNextWalFilename(name)
		if err != nil {
			break
		}
		if _, err := os.Stat(filepath.Join(dir, archiveStatusDir, next+readySuffix)); err != nil &&
			!a.manager.IsWalAlreadyUploaded(filepath.Join(dir, next)) {
			break
		}
		files = append(files, filepath.Join(dir, next))
		name = next
	}
	return files
}

func (a *daemonArchiver) listCandidates(anchor string, scan *daemonArchiveScan) []string {
	names, err := scan.listing.Readdirnames(a.window)
	scan.lastListingRead = time.Now()
	if err != nil {
		scan.closeListing()
		if err != io.EOF {
			tracelog.ErrorLogger.Print(fmt.Errorf("scan archive_status: %w", err))
		}
		// Back off after completing the pass, even if draining it took a while.
		scan.nextRescan = time.Now().Add(daemonArchiveRescanInterval)
	}
	var files []string
	for _, entry := range names {
		name := strings.TrimSuffix(entry, readySuffix)
		filename := filepath.Join(scan.dir, name)
		if !strings.HasSuffix(entry, readySuffix) || !isWalFilename(name) || filename <= anchor {
			continue
		}
		if a.needsUpload(filename) {
			files = append(files, filename)
		}
	}
	return files
}
