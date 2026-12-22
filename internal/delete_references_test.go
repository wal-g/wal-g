package internal_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func TestDeletionReferencesMergesRuns(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	t.Setenv("TEMP", dir)
	// The input and initial runs fit exactly. Merging must first release the input.
	t.Setenv(conf.DeleteTempFileLimit, fmt.Sprint(2*40001*40))
	refs, err := internal.NewDeletionReferences()
	require.NoError(t, err)
	defer refs.Close()
	for i := 40000; i >= 0; i-- {
		require.NoError(t, refs.Add(fmt.Sprint(i*2)))
	}
	require.NoError(t, refs.Seal())
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1, "only the searchable index should remain")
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

func TestDeletionReferencesUniqueAccounting(t *testing.T) {
	previous, err := internal.NewDeletionReferences()
	require.NoError(t, err)
	defer previous.Close()
	require.NoError(t, previous.Add("old"))
	require.NoError(t, previous.Seal())
	current, err := internal.NewDeletionReferences()
	require.NoError(t, err)
	defer current.Close()
	require.NoError(t, current.AddSized("old", 10))
	require.NoError(t, current.AddSized("new", 20))
	require.NoError(t, current.AddSized("new", 20))
	require.NoError(t, current.Seal())
	size, err := current.SumNotIn(previous)
	require.NoError(t, err)
	require.EqualValues(t, 20, size)
}

func TestDeletionTempLimitSharedByPlansAndReferences(t *testing.T) {
	t.Setenv(conf.DeleteTempFileLimit, "200")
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
	t.Setenv(conf.DeleteTempFileLimit, "40")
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
	t.Setenv(conf.DeleteTempFileLimit, "79")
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
