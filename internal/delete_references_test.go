package internal_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func TestDeletionReferencesEmptyIndexIsSilent(t *testing.T) {
	refs, err := internal.NewDeletionReferences()
	require.NoError(t, err)
	defer refs.Close()
	var log bytes.Buffer
	defer tracelog.InfoLogger.SetOutput(tracelog.InfoLogger.Writer())
	tracelog.InfoLogger.SetOutput(&log)
	require.NoError(t, refs.Seal())
	require.NotContains(t, log.String(), "Deletion reference index:")
}

func TestDeletionReferencesDeduplicateSingleRun(t *testing.T) {
	// The input and two distinct hashes fit exactly. A single run skips merge.
	t.Setenv(conf.DeleteTempFileLimit, fmt.Sprint((3+2)*sha256.Size))
	refs, err := internal.NewDeletionReferences()
	require.NoError(t, err)
	defer refs.Close()
	for _, key := range []string{"shared", "other", "shared"} {
		require.NoError(t, refs.Add(key))
	}
	require.NoError(t, refs.Seal())
	for _, key := range []string{"shared", "other"} {
		found, err := refs.Contains(key)
		require.NoError(t, err)
		require.True(t, found, key)
	}
}

func TestDeletionReferencesMergesRuns(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
	// One duplicate is removed before writing the first run, another during merge.
	t.Setenv(conf.DeleteTempFileLimit, fmt.Sprint((40003+40002)*sha256.Size))
	refs, err := internal.NewDeletionReferences()
	require.NoError(t, err)
	defer refs.Close()
	// "80000" repeats within the first run, "0" repeats in the second run.
	require.NoError(t, refs.Add("80000"))
	require.NoError(t, refs.Add("0"))
	for i := 40000; i >= 0; i-- {
		require.NoError(t, refs.Add(fmt.Sprint(i*2)))
	}
	var log bytes.Buffer
	defer tracelog.InfoLogger.SetOutput(tracelog.InfoLogger.Writer())
	tracelog.InfoLogger.SetOutput(&log)
	require.NoError(t, refs.Seal())
	require.NoError(t, refs.Seal())
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1, "only the searchable index should remain")
	index, err := files[0].Info()
	require.NoError(t, err)
	require.EqualValues(t, 40001*sha256.Size, index.Size())
	require.Equal(t, 1, strings.Count(log.String(), fmt.Sprintf("Deletion reference index: %d bytes", index.Size())))
	for _, i := range []int{0, 2, 1310, 65536, 80000} {
		exists, err := refs.Contains(fmt.Sprint(i))
		require.NoError(t, err)
		require.True(t, exists)
	}
	for _, i := range []int{1, 1311, 65535, 80001} {
		exists, err := refs.Contains(fmt.Sprint(i))
		require.NoError(t, err)
		require.False(t, exists)
	}
}

func TestDeletionManifestRejectsUnknownReferences(t *testing.T) {
	for _, data := range []string{`{}`, `{"Files":{"a":{"StoragePath":null}}}`, `{"Files":{"a":{"StoragePath":"live","StoragePath":""}}}`, `{"Files":null}`, `{"Files":{"a":null}}`, `{"Files":{"a":{"StoragePath":"../other"}}}`, `{"Files":{}} trailing`} {
		problem, err := internal.WalkDeletionManifest(strings.NewReader(data), func(string, int64) error { return nil }, "")
		require.NoError(t, err)
		require.Error(t, problem, data)
	}
}

func TestDeletionTempLimitSharedByPlansAndReferences(t *testing.T) {
	t.Setenv(conf.DeleteTempFileLimit, fmt.Sprint(5*sha256.Size))
	plan := &internal.DeletionPlan{}
	defer plan.Close()
	stage, err := plan.NewStage("test", nil)
	require.NoError(t, err)
	obj := storage.NewLocalObject("object", time.Time{}, 1)
	refs, err := internal.NewDeletionReferences()
	require.NoError(t, err)
	defer refs.Close()
	for range 5 {
		require.NoError(t, refs.Add("key"))
	}
	require.ErrorContains(t, stage.Add(obj), conf.DeleteTempFileLimit)
	require.Zero(t, stage.Count)
	refs.Close()
	refs.Close()
	require.NoError(t, stage.Add(obj))
}

func TestDeletionTempLimitConcurrentWriters(t *testing.T) {
	t.Setenv(conf.DeleteTempFileLimit, fmt.Sprint(sha256.Size))
	writers := make([]*internal.DeletionReferences, 8)
	for i := range writers {
		refs, err := internal.NewDeletionReferences()
		require.NoError(t, err)
		defer refs.Close()
		writers[i] = refs
	}
	start := make(chan struct{})
	results := make(chan error, len(writers))
	for _, refs := range writers {
		go func() {
			<-start
			results <- refs.Add("key")
		}()
	}
	close(start)
	success := 0
	for range cap(results) {
		if err := <-results; err == nil {
			success++
		} else {
			require.ErrorContains(t, err, conf.DeleteTempFileLimit)
		}
	}
	require.Equal(t, 1, success)
}

func TestDeletionTempLimitSortFailure(t *testing.T) {
	t.Setenv(conf.DeleteTempFileLimit, fmt.Sprint(2*sha256.Size-1))
	for range 2 {
		refs, err := internal.NewDeletionReferences()
		require.NoError(t, err)
		require.NoError(t, refs.Add("key"))
		err = refs.Seal()
		refs.Close()
		require.ErrorContains(t, err, conf.DeleteTempFileLimit)
	}
}

func TestDeletionTempLimitInvalid(t *testing.T) {
	for _, value := range []string{"-1", "invalid", "9223372036854775808"} {
		t.Setenv(conf.DeleteTempFileLimit, value)
		_, err := internal.NewDeletionReferences()
		require.ErrorContains(t, err, conf.DeleteTempFileLimit)
	}
}
