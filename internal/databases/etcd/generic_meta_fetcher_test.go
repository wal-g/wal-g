package etcd_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/etcd"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/testtools"
)

func init() {
	internal.ConfigureSettings("")
	config.InitConfig()
	config.Configure()
}

func TestFetch(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backupName := "test"
	data := "Data"
	date := time.Date(2002, 3, 21, 0, 0, 0, 0, time.UTC)

	testObject := etcd.StreamSentinelDto{
		StartLocalTime: date,
		IsPermanent:    false,
		UserData:       data,
	}

	var expectedResult = internal.GenericMetadata{
		BackupName:  backupName,
		StartTime:   date,
		IsPermanent: false,
		UserData:    data,
	}

	_ = internal.UploadDto(t.Context(), folder, testObject, internal.SentinelNameFromBackup(backupName))

	actualResult, err := etcd.NewGenericMetaFetcher().Fetch(t.Context(), backupName, folder)
	assert.NoError(t, err)

	isEqualTimeStart := expectedResult.StartTime.Equal(actualResult.StartTime)
	assert.True(t, isEqualTimeStart)

	expectedResult.StartTime = actualResult.StartTime
	expectedResult.FinishTime = actualResult.FinishTime

	assert.NoError(t, err)
	assert.Equal(t, expectedResult, actualResult)
}

func TestFetchSentinelJSON(t *testing.T) {
	t.Parallel()
	const backupName = "test-backup"

	testcases := []struct {
		name       string
		sentinel   string
		startTime  time.Time
		permanent  bool
		userData   any
		wantError  bool
		skipUpload bool
	}{
		{
			name:       "missing sentinel",
			skipUpload: true,
		},
		{
			name:     "empty object",
			sentinel: `{}`,
		},
		{
			name:     "explicit false and null",
			sentinel: `{"IsPermanent":false,"UserData":null}`,
		},
		{
			name:      "nested user data and ignored fields",
			sentinel:  `{"IsPermanent":true,"UserData":{"tags":["daily",false,null]},"SnapshotSize":42,"extra":"ignored"}`,
			permanent: true,
			userData:  map[string]any{"tags": []any{"daily", false, nil}},
		},
		{
			name:      "timestamp with offset and fractional seconds",
			sentinel:  `{"StartLocalTime":"2026-01-02T03:04:05.123456789+05:00"}`,
			startTime: time.Date(2026, time.January, 1, 22, 4, 5, 123456789, time.UTC),
		},
		{
			name:      "empty file",
			wantError: true,
		},
		{
			name:      "truncated JSON",
			sentinel:  `{"IsPermanent":true,`,
			wantError: true,
		},
		{
			name:      "invalid date after a valid field",
			sentinel:  `{"IsPermanent":true,"StartLocalTime":"yesterday"}`,
			wantError: true,
		},
		{
			name:      "wrong permanence type",
			sentinel:  `{"IsPermanent":"true"}`,
			wantError: true,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			folder := memory.NewFolder("", memory.NewKVS())
			path := internal.SentinelNameFromBackup(backupName)
			if !tc.skipUpload {
				require.NoError(t, folder.PutObject(ctx, path, strings.NewReader(tc.sentinel)))
			}

			got, err := etcd.NewGenericMetaFetcher().Fetch(ctx, backupName, folder)

			if tc.skipUpload {
				var notFound storage.ObjectNotFoundError
				require.ErrorAs(t, err, &notFound)
				require.Equal(t, internal.GenericMetadata{}, got)
				return
			}

			if tc.wantError {
				require.ErrorContains(t, err, "failed to fetch dto")
				require.Equal(t, internal.GenericMetadata{}, got)
				return
			}

			require.NoError(t, err)
			got.StartTime = got.StartTime.UTC()
			require.Equal(t, internal.GenericMetadata{
				BackupName:  backupName,
				StartTime:   tc.startTime,
				IsPermanent: tc.permanent,
				UserData:    tc.userData,
			}, got)
		})
	}
}
