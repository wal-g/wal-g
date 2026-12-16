package utility_test

import (
	"archive/tar"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/utility"
)

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

func TestWriteLocalFileClosesHandleBeforeRemoveOnCopyError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	file, err := os.Create(path)
	require.NoError(t, err)

	reader := io.MultiReader(strings.NewReader("partial"), failingReader{})
	err = utility.WriteLocalFile(reader, &tar.Header{Mode: 0644}, file, false)
	require.Error(t, err)

	_, statErr := os.Stat(path)
	require.True(t, os.IsNotExist(statErr))
	require.Error(t, file.Close(), "handle must already be closed")
}
