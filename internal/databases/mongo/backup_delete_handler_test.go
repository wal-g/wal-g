package mongo

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	mocks "github.com/wal-g/wal-g/internal/databases/mongo/archive/mocks"
	"github.com/wal-g/wal-g/internal/databases/mongo/models"
	"github.com/wal-g/wal-g/utility"
)

type deletionTestDownloader struct{ mocks.Downloader }

func (d *deletionTestDownloader) BackupMetaForDeletion(ctx context.Context, name string) (*models.Backup, error) {
	return d.BackupMeta(ctx, name)
}

func TestHandleBackupDelete(t *testing.T) {
	type args struct {
		backupName string
		downloader *deletionTestDownloader
		purger     *mocks.Purger
		dryRun     bool
	}
	tests := []struct {
		name    string
		args    args
		wantErr error
	}{
		{
			name: "delete_first",
			args: args{
				backupName: "first",
				downloader: func() *deletionTestDownloader {
					dl := &deletionTestDownloader{}
					dl.On("BackupMeta", mock.Anything, mock.MatchedBy(func(backupName string) bool { return backupName == "first" })).
						Return(&models.Backup{BackupName: "first"}, nil).Once()
					return dl
				}(),
				purger: func() *mocks.Purger {
					pr := &mocks.Purger{}
					pr.On("DeleteBackups", mock.Anything, mock.MatchedBy(func(backups []*models.Backup) bool { return len(backups) == 1 && backups[0].BackupName == "first" })).
						Return(nil).Once()
					return pr
				}(),
				dryRun: false,
			},
			wantErr: nil,
		},
		{
			name: "delete_first_dryrun",
			args: args{
				backupName: "first",
				downloader: func() *deletionTestDownloader {
					dl := &deletionTestDownloader{}
					dl.On("BackupMeta", mock.Anything, mock.MatchedBy(func(backupName string) bool { return backupName == "first" })).
						Return(&models.Backup{BackupName: "first"}, nil).Once()
					return dl
				}(),
				purger: &mocks.Purger{},
				dryRun: true,
			},
			wantErr: nil,
		},
		{
			name: "delete_nonexistent",
			args: args{
				backupName: "nonexistent",
				downloader: func() *deletionTestDownloader {
					dl := &deletionTestDownloader{}
					dl.On("BackupMeta", mock.Anything, mock.MatchedBy(func(backupName string) bool { return backupName == "nonexistent" })).
						Return(nil, fmt.Errorf("can not fetch stream sentinel: test")).Once()
					return dl
				}(),
				purger: &mocks.Purger{},
				dryRun: false,
			},
			wantErr: fmt.Errorf("can not fetch stream sentinel: test"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := HandleBackupDelete(t.Context(), tt.args.backupName, tt.args.downloader, tt.args.purger, tt.args.dryRun)
			if tt.wantErr != nil {
				assert.EqualError(t, err, tt.wantErr.Error())
				return
			}
			assert.Nil(t, err)
			tt.args.downloader.AssertExpectations(t)
			tt.args.purger.AssertExpectations(t)
		})
	}
}

func TestHandleBackupDeleteLatestDeletesJournal(t *testing.T) {
	storageDir := t.TempDir()
	previousPrefix := viper.Get("WALG_FILE_PREFIX")
	viper.Set("WALG_FILE_PREFIX", storageDir)
	t.Cleanup(func() { viper.Set("WALG_FILE_PREFIX", previousPrefix) })

	backupsDir := filepath.Join(storageDir, utility.BaseBackupPath)
	require.NoError(t, os.MkdirAll(backupsDir, 0o755))
	journal := filepath.Join(backupsDir, internal.JournalPrefix+"last")
	require.NoError(t, os.WriteFile(journal, []byte("{}"), 0o600))

	downloader := &deletionTestDownloader{}
	downloader.On("BackupMeta", mock.Anything, internal.LatestString).Return(&models.Backup{BackupName: "last"}, nil)
	purger := &mocks.Purger{}
	purger.On("DeleteBackups", mock.Anything, mock.Anything).Return(nil)

	require.NoError(t, HandleBackupDelete(t.Context(), internal.LatestString, downloader, purger, false))
	require.NoFileExists(t, journal)
}
