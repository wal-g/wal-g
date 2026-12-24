package sh

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func TestSHFolder(t *testing.T) {
	if os.Getenv("PG_TEST_STORAGE") != "ssh" {
		t.Skip("Credentials needed to run SSH tests")
	}

	st, err := ConfigureStorage(
		t.Context(),
		// Configuration source docker/pg_tests/scripts/configs/ssh_backup_test_config.json
		fmt.Sprintf("ssh://wal-g_ssh/tmp/sh-folder-test-%x", rand.Int63()),
		map[string]string{
			usernameSetting:       "root",
			portSetting:           "6942",
			privateKeyPathSetting: filepath.ToSlash(path.Join(os.TempDir(), "SSH_KEY")), // run in docker on dev machine or CI
			// PrivateKeyPath: "../../../docker/pg/SSH_KEY", // local manual run on dev machine
		},
	)

	require.NoError(t, err)

	storage.RunFolderTest(st.RootFolder(), t)
}

type failedOpenClient struct {
	SFTPClient
	err error
}

func (c failedOpenClient) Open(string) (*sftp.File, error) { return nil, c.err }

func TestReadObjectOpenErrors(t *testing.T) {
	for _, cause := range []error{os.ErrPermission, io.ErrUnexpectedEOF, os.ErrNotExist} {
		once := new(sync.Once)
		once.Do(func() {})
		folder := NewFolder(&SFTPLazy{client: failedOpenClient{err: cause}, once: once}, "archive")
		_, err := folder.ReadObject(t.Context(), "listed_sentinel.json")
		var missing storage.ObjectNotFoundError
		if cause == os.ErrNotExist {
			require.ErrorAs(t, err, &missing)
			continue
		}
		require.ErrorIs(t, err, cause)
		require.False(t, errors.As(err, &missing))
	}
}

type recordingSFTPClient struct {
	SFTPClient
	statPaths   []string
	mkdirPaths  []string
	createPaths []string
}

func (c *recordingSFTPClient) Stat(p string) (os.FileInfo, error) {
	c.statPaths = append(c.statPaths, p)
	return nil, os.ErrNotExist
}

func (c *recordingSFTPClient) MkdirAll(p string) error {
	c.mkdirPaths = append(c.mkdirPaths, p)
	return nil
}

func (c *recordingSFTPClient) Create(p string) (*sftp.File, error) {
	c.createPaths = append(c.createPaths, p)
	return nil, errors.New("stop after create")
}

func TestSHFolderUsesPOSIXPaths(t *testing.T) {
	rec := &recordingSFTPClient{}
	once := new(sync.Once)
	once.Do(func() {})
	folder := NewFolder(&SFTPLazy{client: rec, once: once}, "/backups/repo/")

	exists, err := folder.Exists(t.Context(), "basebackups_005/base_1/metadata.json")
	require.NoError(t, err)
	require.False(t, exists)

	_, err = folder.StatObject(t.Context(), "basebackups_005/base_1/metadata.json")
	var missing storage.ObjectNotFoundError
	require.ErrorAs(t, err, &missing)

	err = folder.PutObject(t.Context(), "wal_005/000000010000000000000001.zst", strings.NewReader("x"))
	require.ErrorContains(t, err, "stop after create")

	wantObj := "/backups/repo/basebackups_005/base_1/metadata.json"
	require.Equal(t, []string{wantObj, wantObj}, rec.statPaths)
	require.Equal(t, []string{"/backups/repo/wal_005"}, rec.mkdirPaths)
	require.Len(t, rec.createPaths, 1)
	require.True(t, strings.HasPrefix(rec.createPaths[0], "/backups/repo/wal_005/000000010000000000000001.zst.tmp."))
	require.NotContains(t, rec.createPaths[0], "\\")
}
