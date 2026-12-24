package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/asm"
	"github.com/wal-g/wal-g/internal/compression"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/daemon"
	"github.com/wal-g/wal-g/internal/fsutil"
	"github.com/wal-g/wal-g/internal/ioextensions"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/internal/multistorage/stats"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
	"golang.org/x/sync/semaphore"
)

type archiveTestUploader struct {
	internal.Uploader
	upload   func(context.Context, ioextensions.NamedReader) error
	metadata func(context.Context, string, io.Reader) error
}

func (u archiveTestUploader) Upload(ctx context.Context, name string, body io.Reader) error {
	return u.metadata(ctx, name, body)
}

func (u archiveTestUploader) UploadFile(ctx context.Context, file ioextensions.NamedReader) error {
	return u.upload(ctx, file)
}

func archiveTestConfig(t *testing.T) {
	t.Helper()
	for key, value := range map[string]any{
		conf.UploadWalMetadata:          WalNoMetadataLevel,
		conf.PreventWalOverwriteSetting: false,
		conf.PgReadyRename:              false,
	} {
		old := viper.Get(key)
		viper.Set(key, value)
		t.Cleanup(func() { viper.Set(key, old) })
	}
}

func archiveTestFiles(t *testing.T, count int) []string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, archiveStatusDir), 0700))
	files := make([]string, count)
	for i := range files {
		files[i] = filepath.Join(dir, fmt.Sprintf("0000000100000000000000%02X", i))
		require.NoError(t, os.WriteFile(files[i], []byte("test WAL"), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, archiveStatusDir, filepath.Base(files[i])+readySuffix), nil, 0600))
	}
	return files
}

func archiveTestFactory(upload func(context.Context, ioextensions.NamedReader) error) func(context.Context) (*WalUploader, error) {
	return func(context.Context) (*WalUploader, error) {
		return &WalUploader{Uploader: archiveTestUploader{upload: upload}, PGArchiveStatusManager: asm.NewNopASM()}, nil
	}
}

// For tests that call refill directly, do not start scan: even an empty
// client anchor lets scanAnchor prune retries after a notification.
func archiveTestManualArchiver(t *testing.T, concurrency, window int, manager asm.ArchiveStatusManager,
	makeUploader func(context.Context) (*WalUploader, error)) *daemonArchiver {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	a := &daemonArchiver{
		ctx: ctx, cancel: cancel, makeUploader: makeUploader, manager: manager,
		workers:    semaphore.NewWeighted(int64(concurrency)),
		background: semaphore.NewWeighted(int64(concurrency - 1)),
		window:     window, timeout: time.Minute,
		preventOverwrite: viper.GetBool(conf.PreventWalOverwriteSetting),
		readyRename:      viper.GetBool(conf.PgReadyRename),
		foreground:       make(chan struct{}, 1), wake: make(chan struct{}, 1), stopped: make(chan struct{}),
		jobs: make(map[string]*daemonArchiveJob), retryAfter: make(map[string]time.Time),
		uploadedHere: make(map[string]struct{}), walInStorage: walInStorage,
	}
	if concurrency < 2 {
		a.window = 0
	}
	close(a.stopped) // No scanner to join; Close still cancels and joins uploads.
	return a
}

func archiveTestWait(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("archive pipeline made no progress")
	}
}

func archiveTestPush(t *testing.T, a *daemonArchiver, filename string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	require.NoError(t, a.Push(ctx, filename))
}

// A slow speculative upload must neither delay foreground acknowledgement nor
// prevent the other background worker from draining beyond the discovery batch.
func TestDaemonArchiverForegroundAndMarkerRefill(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 7)
	manager := asm.NewFakeASM()
	slowStarted, sixthStarted := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	counts := make(map[string]int)
	a := newDaemonArchiver(t.Context(), 3, 4, time.Minute, manager, archiveTestFactory(
		func(ctx context.Context, file ioextensions.NamedReader) error {
			mu.Lock()
			counts[file.Name()]++
			mu.Unlock()
			switch file.Name() {
			case files[0]:
				select {
				case <-slowStarted:
				case <-ctx.Done():
					return ctx.Err()
				}
			case files[1]:
				close(slowStarted)
				<-ctx.Done()
				return ctx.Err()
			case files[6]:
				close(sixthStarted)
			}
			_, err := io.Copy(io.Discard, file)
			return err
		}))
	defer a.Close()
	archiveTestPush(t, a, files[0]) // returns with files[1] still blocked
	require.Eventually(t, func() bool { return manager.IsWalAlreadyUploaded(files[4]) }, 3*time.Second, time.Millisecond)
	archiveTestWait(t, sixthStarted)
	archiveTestPush(t, a, files[2]) // hit ASM; no new request was needed to reach files[6]
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, counts[files[2]], "acknowledgement should not re-upload the WAL")
}

func TestDaemonArchiverJoinFailureAndRetry(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 2)
	manager := asm.NewFakeASM()
	started, fail := make(chan struct{}), make(chan struct{})
	want := errors.New("injected S3 failure")
	var attempts atomic.Int32
	a := newDaemonArchiver(t.Context(), 2, 1, time.Minute, manager, archiveTestFactory(
		func(ctx context.Context, file ioextensions.NamedReader) error {
			if file.Name() == files[1] && attempts.Add(1) == 1 {
				close(started)
				select {
				case <-fail:
					return want
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}))
	defer a.Close()
	archiveTestPush(t, a, files[0])
	archiveTestWait(t, started)
	// Keep a reference to the background job; the foreground must join it.
	a.mu.Lock()
	job := a.jobs[files[1]]
	a.mu.Unlock()
	require.NotNil(t, job)
	joined, err := a.startJob(t.Context(), files[1], false)
	require.NoError(t, err)
	require.Same(t, job, joined)
	close(fail)
	archiveTestWait(t, job.done)
	require.ErrorIs(t, job.err, want)
	require.False(t, manager.IsWalAlreadyUploaded(files[1]))
	archiveTestPush(t, a, files[1]) // foreground retry does not wait for BG cooldown
	require.EqualValues(t, 2, attempts.Load())
}

func TestDaemonArchiverCancellationKeepsConcurrencyBound(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 5)
	var active, peak atomic.Int32
	started := make(chan string, 8)
	a := newDaemonArchiver(t.Context(), 3, 4, time.Minute, asm.NewFakeASM(), archiveTestFactory(
		func(ctx context.Context, file ioextensions.NamedReader) error {
			n := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			started <- file.Name()
			<-ctx.Done()
			return ctx.Err()
		}))
	defer a.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- a.Push(ctx, files[0]) }()
	for range 3 {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("workers not started")
		}
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	// Disconnecting/timing out a caller must not release a still-running job's slot.
	ctx2, cancel2 := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel2()
	require.ErrorIs(t, a.Push(ctx2, files[4]), context.DeadlineExceeded)
	require.EqualValues(t, 3, active.Load())
	require.EqualValues(t, 3, peak.Load())
	a.Close()
	require.Zero(t, active.Load())
	require.Error(t, a.Push(t.Context(), files[0]))
}

func TestDaemonArchiverTimeoutAndRecovery(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 1)
	manager := asm.NewFakeASM()
	var attempts atomic.Int32
	a := newDaemonArchiver(t.Context(), 1, 31, 30*time.Millisecond, manager, archiveTestFactory(
		func(ctx context.Context, _ ioextensions.NamedReader) error {
			if attempts.Add(1) == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}))
	defer a.Close()
	require.ErrorIs(t, a.Push(t.Context(), files[0]), context.DeadlineExceeded)
	require.False(t, manager.IsWalAlreadyUploaded(files[0]))
	archiveTestPush(t, a, files[0])
	require.EqualValues(t, 2, attempts.Load())
}

func TestDaemonArchiverGapRefill(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 7)
	// Force the directory-list fallback, with more work than background slots.
	require.NoError(t, os.Remove(filepath.Join(filepath.Dir(files[1]), archiveStatusDir, filepath.Base(files[1])+readySuffix)))
	manager := asm.NewFakeASM()
	a := newDaemonArchiver(t.Context(), 2, 5, time.Minute, manager,
		archiveTestFactory(func(context.Context, ioextensions.NamedReader) error { return nil }))
	defer a.Close()
	archiveTestPush(t, a, files[0])
	require.Eventually(t, func() bool { return manager.IsWalAlreadyUploaded(files[6]) }, 3*time.Second, time.Millisecond,
		"cached listing must refill without waiting for the next five-second scan")
}

func TestDaemonArchiverCandidateRolloverAndCache(t *testing.T) {
	archiveTestConfig(t)
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, archiveStatusDir), 0700))
	anchor := filepath.Join(dir, "0000000100000000000000FF")
	next := filepath.Join(dir, "000000010000000100000000")
	require.NoError(t, os.WriteFile(filepath.Join(dir, archiveStatusDir, filepath.Base(next)+readySuffix), nil, 0600))
	manager := asm.NewFakeASM()
	a := &daemonArchiver{window: 2, manager: manager}
	var scan daemonArchiveScan
	require.Equal(t, []string{next}, a.candidates(anchor, &scan))
	require.True(t, scan.lastFullScan.IsZero(), "contiguous WALs must not need ReadDir")
	// READY_RENAME removes .ready, but ASM still provides the lookahead bridge.
	require.NoError(t, manager.MarkWalUploaded(next))
	require.NoError(t, os.Remove(filepath.Join(dir, archiveStatusDir, filepath.Base(next)+readySuffix)))
	scan.cursor = anchor // Rediscover the bridge using the persistent success marker.
	require.Equal(t, []string{next}, a.candidates(anchor, &scan))
	require.True(t, scan.lastFullScan.IsZero())
}

func TestDaemonArchiverProtocolAcknowledgesWithoutDraining(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 2)
	pgdata := t.TempDir()
	require.NoError(t, os.Symlink(filepath.Dir(files[0]), filepath.Join(pgdata, "pg_wal")))
	for key, value := range map[string]any{conf.PgDataSetting: pgdata, conf.PgDaemonWALUploadTimeout: "3s"} {
		old := viper.Get(key)
		viper.Set(key, value)
		t.Cleanup(func() { viper.Set(key, old) })
	}
	started := make(chan struct{})
	a := newDaemonArchiver(t.Context(), 2, 1, time.Minute, asm.NewFakeASM(), archiveTestFactory(
		func(ctx context.Context, file ioextensions.NamedReader) error {
			if filepath.Base(file.Name()) == filepath.Base(files[1]) {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			}
			select {
			case <-started:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}))
	defer a.Close()
	server, client := net.Pipe()
	done := make(chan struct{})
	go func() { defer close(done); processConnection(t.Context(), server, nil, a) }()
	defer func() { _ = client.Close(); archiveTestWait(t, done) }()
	require.NoError(t, client.SetDeadline(time.Now().Add(3*time.Second)))
	name := filepath.Base(files[0])
	msg := append(binary.BigEndian.AppendUint16(daemon.WalPushType.ToBytes(), uint16(len(name)+3)), []byte(name)...)
	_, err := client.Write(msg)
	require.NoError(t, err)
	reply := make([]byte, 1)
	_, err = io.ReadFull(client, reply)
	require.NoError(t, err)
	require.Equal(t, daemon.OkType.ToBytes(), reply)
}

func TestDaemonArchiverPersistentMarkersAndPartial(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 1)
	folder, err := fsutil.NewDiskDataFolder(t.TempDir())
	require.NoError(t, err)
	manager := asm.NewDataFolderASM(folder)
	var calls atomic.Int32
	factory := archiveTestFactory(func(context.Context, ioextensions.NamedReader) error { calls.Add(1); return nil })
	a := newDaemonArchiver(t.Context(), 1, 0, time.Minute, manager, factory)
	job, err := a.startJob(t.Context(), files[0], false)
	require.NoError(t, err)
	archiveTestWait(t, job.done)
	require.NoError(t, job.err)
	a.Close() // simulate daemon restart after upload, before acknowledgement
	a = newDaemonArchiver(t.Context(), 1, 0, time.Minute, manager, factory)
	defer a.Close()
	a.walInStorage = archiveTestInStorage(true, nil, nil) // the earlier process's upload is in storage
	archiveTestPush(t, a, files[0])
	require.EqualValues(t, 1, calls.Load())
	require.False(t, manager.IsWalAlreadyUploaded(files[0]))
	partial := files[0] + ".partial"
	require.NoError(t, os.WriteFile(partial, []byte("partial WAL"), 0600))
	job, err = a.startJob(t.Context(), partial, false)
	require.NoError(t, err)
	archiveTestWait(t, job.done)
	require.NoError(t, job.err)
	require.False(t, manager.IsWalAlreadyUploaded(files[0]), "partial upload cannot confirm the complete segment")
	// Conversely, a complete segment's marker cannot confirm a .partial object
	// under a different storage key or be consumed by that request.
	require.NoError(t, manager.MarkWalUploaded(files[0]))
	before := calls.Load()
	archiveTestPush(t, a, partial)
	require.Equal(t, before+1, calls.Load())
	require.True(t, manager.IsWalAlreadyUploaded(files[0]))
}

func archiveTestInStorage(exists bool, err error, calls *atomic.Int32) func(context.Context, *WalUploader, string) (bool, error) {
	return func(context.Context, *WalUploader, string) (bool, error) {
		if calls != nil {
			calls.Add(1)
		}
		return exists, err
	}
}

// A marker this daemon did not write is not proof that storage holds the WAL:
// it may have been left by an earlier process whose upload never landed.
// Acknowledging it would let PostgreSQL recycle a segment the archive lacks.
func TestDaemonArchiverReuploadsMarkedWalMissingFromStorage(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 1)
	folder, err := fsutil.NewDiskDataFolder(t.TempDir())
	require.NoError(t, err)
	manager := asm.NewDataFolderASM(folder)
	require.NoError(t, manager.MarkWalUploaded(files[0])) // left behind by an earlier daemon
	var uploads, checks atomic.Int32
	a := newDaemonArchiver(t.Context(), 1, 0, time.Minute, manager,
		archiveTestFactory(func(context.Context, ioextensions.NamedReader) error { uploads.Add(1); return nil }))
	defer a.Close()
	a.walInStorage = archiveTestInStorage(false, nil, &checks)
	archiveTestPush(t, a, files[0])
	require.EqualValues(t, 1, checks.Load())
	require.EqualValues(t, 1, uploads.Load(), "a WAL missing from storage must be uploaded before it is acknowledged")
	require.False(t, manager.IsWalAlreadyUploaded(files[0]))
}

// When storage cannot be asked, the WAL is neither acknowledged nor uploaded:
// PostgreSQL keeps the segment and retries archive_command.
func TestDaemonArchiverStorageCheckFailureDoesNotAcknowledge(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 1)
	manager := asm.NewFakeASM()
	require.NoError(t, manager.MarkWalUploaded(files[0]))
	var uploads atomic.Int32
	a := newDaemonArchiver(t.Context(), 1, 0, time.Minute, manager,
		archiveTestFactory(func(context.Context, ioextensions.NamedReader) error { uploads.Add(1); return nil }))
	defer a.Close()
	want := errors.New("storage unreachable")
	a.walInStorage = archiveTestInStorage(false, want, nil)
	require.ErrorIs(t, a.Push(t.Context(), files[0]), want)
	require.Zero(t, uploads.Load())
	require.True(t, manager.IsWalAlreadyUploaded(files[0]), "keep the marker until storage can be asked")
}

// A WAL this daemon uploaded is acknowledged from its own record, without
// asking storage again, so the check costs nothing on the common path.
func TestDaemonArchiverTrustsOwnUploadsWithoutStorageCheck(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 3)
	manager := asm.NewFakeASM()
	var checks atomic.Int32
	a := newDaemonArchiver(t.Context(), 2, 2, time.Minute, manager,
		archiveTestFactory(func(_ context.Context, file ioextensions.NamedReader) error {
			_, err := io.Copy(io.Discard, file)
			return err
		}))
	defer a.Close()
	a.walInStorage = archiveTestInStorage(false, nil, &checks)
	archiveTestPush(t, a, files[0])
	require.Eventually(t, func() bool { return manager.IsWalAlreadyUploaded(files[2]) }, 3*time.Second, time.Millisecond)
	archiveTestPush(t, a, files[1])
	archiveTestPush(t, a, files[2])
	require.Zero(t, checks.Load())
	a.mu.Lock()
	defer a.mu.Unlock()
	require.Empty(t, a.uploadedHere, "acknowledged WALs are forgotten")
}

// The same scenario against real storage: the earlier daemon's marker
// survives, its upload does not, and the WAL must reach storage before
// PostgreSQL is told it is archived.
func TestDaemonArchiverStaleMarkerAgainstStorage(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 1)
	for key, value := range map[string]any{
		conf.PgDataSetting: t.TempDir(), conf.CompressionMethodSetting: "none", conf.UseWalDeltaSetting: false,
	} {
		old := viper.Get(key)
		viper.Set(key, value)
		t.Cleanup(func() { viper.Set(key, old) })
	}
	st := memory.NewFolder("", memory.NewKVS())
	root := multistorage.NewFolder(map[string]storage.Folder{"primary": st}, &archiveTestStorageSelector{})
	manager := asm.NewFakeASM()
	require.NoError(t, manager.MarkWalUploaded(files[0]))
	a := newDaemonArchiver(t.Context(), 1, 0, time.Minute, manager, func(ctx context.Context) (*WalUploader, error) {
		return PrepareMultiStorageWalUploader(ctx, root, "")
	})
	defer a.Close()
	wal := st.GetSubFolder(utility.WalPath)
	exists, err := wal.Exists(t.Context(), filepath.Base(files[0]))
	require.NoError(t, err)
	require.False(t, exists)
	archiveTestPush(t, a, files[0])
	r, err := wal.ReadObject(t.Context(), filepath.Base(files[0]))
	require.NoError(t, err)
	data, err := io.ReadAll(r)
	require.NoError(t, r.Close())
	require.NoError(t, err)
	require.Equal(t, "test WAL", string(data))
}

type archiveTestStorageSelector struct {
	stats.Collector
	choice atomic.Int32
}

func (s *archiveTestStorageSelector) FirstAliveStorage(context.Context) (*string, error) {
	name := "primary"
	if s.choice.Load() == 1 {
		name = "secondary"
	}
	if s.choice.Load() == 2 {
		return nil, nil
	}
	return &name, nil
}

func (*archiveTestStorageSelector) ReportOperationResult(string, stats.OperationWeight, bool) {}

func TestDaemonArchiverReselectsStorageAndReportsNoAlive(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 3)
	for key, value := range map[string]any{
		conf.PgDataSetting: t.TempDir(), conf.CompressionMethodSetting: "none", conf.UseWalDeltaSetting: false,
	} {
		old := viper.Get(key)
		viper.Set(key, value)
		t.Cleanup(func() { viper.Set(key, old) })
	}
	primary, secondary := memory.NewFolder("", memory.NewKVS()), memory.NewFolder("", memory.NewKVS())
	selector := &archiveTestStorageSelector{}
	root := multistorage.NewFolder(map[string]storage.Folder{"primary": primary, "secondary": secondary}, selector)
	manager := asm.NewFakeASM()
	a := newDaemonArchiver(t.Context(), 1, 0, time.Minute, manager, func(ctx context.Context) (*WalUploader, error) {
		return PrepareMultiStorageWalUploader(ctx, root, "")
	})
	defer a.Close()
	archiveTestPush(t, a, files[0])
	selector.choice.Store(1)
	archiveTestPush(t, a, files[1])
	for i, folder := range []storage.Folder{primary, secondary} {
		r, err := folder.GetSubFolder(utility.WalPath).ReadObject(t.Context(), filepath.Base(files[i]))
		require.NoError(t, err)
		data, err := io.ReadAll(r)
		require.NoError(t, r.Close())
		require.NoError(t, err)
		require.Equal(t, "test WAL", string(data))
	}
	selector.choice.Store(2)
	require.ErrorIs(t, a.Push(t.Context(), files[2]), multistorage.ErrNoAliveStorages)
	require.False(t, manager.IsWalAlreadyUploaded(files[2]))
	selector.choice.Store(0)
	archiveTestPush(t, a, files[2])
}

func TestDaemonArchiverMetadataFailureDoesNotAcknowledge(t *testing.T) {
	archiveTestConfig(t)
	viper.Set(conf.UploadWalMetadata, WalIndividualMetadataLevel)
	files := archiveTestFiles(t, 1)
	manager := asm.NewFakeASM()
	var uploads atomic.Int32
	var metadataAttempts atomic.Int32
	want := errors.New("metadata upload failed")
	a := newDaemonArchiver(t.Context(), 1, 0, time.Minute, manager, func(context.Context) (*WalUploader, error) {
		return &WalUploader{Uploader: archiveTestUploader{
			upload: func(context.Context, ioextensions.NamedReader) error { uploads.Add(1); return nil },
			metadata: func(context.Context, string, io.Reader) error {
				if metadataAttempts.Add(1) == 1 {
					return want
				}
				return nil
			},
		}}, nil
	})
	defer a.Close()
	require.ErrorIs(t, a.Push(t.Context(), files[0]), want)
	require.True(t, manager.IsWalAlreadyUploaded(files[0]), "keep successful WAL marker for metadata retry")
	archiveTestPush(t, a, files[0])
	require.EqualValues(t, 1, uploads.Load())
	require.EqualValues(t, 2, metadataAttempts.Load())
	require.False(t, manager.IsWalAlreadyUploaded(files[0]))
}

func TestDaemonArchiverWalDeltaKeepsBatchPath(t *testing.T) {
	old := viper.Get(conf.UseWalDeltaSetting)
	viper.Set(conf.UseWalDeltaSetting, true)
	defer viper.Set(conf.UseWalDeltaSetting, old)
	a, err := configureDaemonArchiver(t.Context(), nil)
	require.NoError(t, err)
	require.Nil(t, a)
}

type archiveTestBrokenASM struct{ asm.ArchiveStatusManager }

func (archiveTestBrokenASM) MarkWalUploaded(string) error { return errors.New("ASM disk full") }

func TestDaemonArchiverMarkerFailureBacksOff(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 1)
	a := newDaemonArchiver(t.Context(), 2, 0, time.Minute,
		archiveTestBrokenASM{asm.NewFakeASM()},
		archiveTestFactory(func(context.Context, ioextensions.NamedReader) error { return nil }))
	defer a.Close()
	job, err := a.startJob(t.Context(), files[0], true)
	require.NoError(t, err)
	require.NotNil(t, job)
	archiveTestWait(t, job.done)
	require.NoError(t, job.err, "successful storage upload remains successful")
	a.mu.Lock()
	retryAt := a.retryAfter[files[0]]
	a.mu.Unlock()
	require.True(t, retryAt.After(time.Now()), "missing ASM marker must not cause a tight re-upload loop")
}

func TestDaemonArchiverServeAndClient(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 8)
	pgdata := t.TempDir()
	require.NoError(t, os.Symlink(filepath.Dir(files[0]), filepath.Join(pgdata, "pg_wal")))
	for key, value := range map[string]any{
		conf.PgDataSetting: pgdata, conf.PgDaemonWALUploadTimeout: "3s",
		conf.CompressionMethodSetting: "lz4", conf.UseWalDeltaSetting: false,
		conf.UploadConcurrencySetting: 3, conf.TotalBgUploadedLimit: 32,
	} {
		old := viper.Get(key)
		viper.Set(key, value)
		t.Cleanup(func() { viper.Set(key, old) })
	}
	st := memory.NewStorage("", memory.NewKVS())
	multi, err := multistorage.NewStorage(&multistorage.Config{}, st, nil)
	require.NoError(t, err)
	defer multi.Close()
	// Keep the socket path short enough for sockaddr_un on macOS.
	socketRoot := ""
	if runtime.GOOS == "darwin" {
		socketRoot = "/tmp"
	}
	socketDir, err := os.MkdirTemp(socketRoot, "walg-socket-")
	require.NoError(t, err)
	defer os.Remove(socketDir)
	socket := filepath.Join(socketDir, "s")
	l, err := net.Listen("unix", socket)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, l, multi) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Error("daemon failed to stop")
		}
	}()
	for _, file := range files {
		reply, err := daemon.SendCommand(&daemon.RunOptions{
			MessageType: daemon.WalPushType, SocketName: socket, MessageArgs: []string{filepath.Base(file)},
			DaemonOperationTimeout: 3 * time.Second, DaemonSocketConnectionTimeout: time.Second,
		})
		require.NoError(t, err)
		require.Equal(t, daemon.OkType, reply)
		r, err := st.RootFolder().GetSubFolder(utility.WalPath).ReadObject(t.Context(), filepath.Base(file)+".lz4")
		require.NoError(t, err)
		decoded, err := compression.FindDecompressor("lz4").Decompress(r)
		require.NoError(t, err)
		body, err := io.ReadAll(decoded)
		require.NoError(t, err)
		require.NoError(t, decoded.Close())
		require.NoError(t, r.Close())
		require.Equal(t, "test WAL", string(body))
	}
}
