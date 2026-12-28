package s3

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

// This file contains one table-driven test.
// The test case definitions and data follow the test function,
// followed by the S3 mock implementation.
func TestDeleteObjectsSkipRetained(t *testing.T) {
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			deferredAction := func() {}

			var logs bytes.Buffer
			var s3mock *s3Mock
			var folder *Folder
			var ctx context.Context
			var err error

			defer func() {
				deferredAction()
			}()

			// Arrange.
			{
				// Temporarily redirect logger output and restore it after the test case.
				initialLoggerWriter := tracelog.WarningLogger.Writer()
				tracelog.WarningLogger.SetOutput(&logs)
				deferredAction = func() {
					tracelog.WarningLogger.SetOutput(initialLoggerWriter)
				}

				s3mock = &s3Mock{
					t:       t,
					objects: tc.objects,
				}

				folder = &Folder{
					s3API:  s3mock,
					bucket: aws.String("bucket"),
					path:   "prefix/",
					config: &Config{
						EnableVersioning: VersioningDisabled,
						DeleteBatchSize:  tc.batchSize,
					},
				}
				ctx = t.Context()
				if tc.skipRetained {
					ctx = storage.WithSkipRetainedDeletion(ctx)
				}

			}

			// Act.
			{
				err = folder.DeleteObjects(ctx, s3mock.objectsToDelete())
			}

			// Assert.
			{
				if tc.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}

				for _, obj := range tc.objects {
					if obj.headErr != nil {
						require.ErrorContains(t, err, "S3 refused deletion of "+obj.prefix+obj.name+" version "+obj.versionID)
					}
				}

				if tc.expectedMessageInLogs != "" {
					require.Contains(t, logs.String(), tc.expectedMessageInLogs)
				}

				require.Equal(t, tc.wantDeleteCalls, s3mock.deleteCalls, "S3 delete calls")
				require.Equal(t, tc.wantHeadCalls, s3mock.headCalls, "S3 HEAD calls")
			}

		})
	}
}

// region testCase

type s3ObjectInfo struct {
	name        string
	prefix      string
	versionID   string
	deleteCode  string
	lockedUntil time.Time
	headErr     error
	requestErr  error
}

type testCase struct {
	name                  string
	skipRetained          bool
	objects               []s3ObjectInfo
	batchSize             int
	wantErr               bool
	wantDeleteCalls       int
	wantHeadCalls         int
	expectedMessageInLogs string
}

// endregion

var testCases = []testCase{
	{
		name:         "success",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:      "file_001",
				prefix:    "prefix/",
				versionID: "version-1",
			},
			{
				name:      "file_002",
				prefix:    "prefix/",
				versionID: "version-2",
			},
		},
		batchSize:       1,
		wantDeleteCalls: 2,
	},
	{
		name: "default mode fails without retention check",
		objects: []s3ObjectInfo{
			{
				name:        "file_001",
				prefix:      "prefix/",
				versionID:   "version-1",
				deleteCode:  "AccessDenied",
				lockedUntil: time.Now().Add(time.Hour),
			},
			{
				name:      "file_002",
				prefix:    "prefix/",
				versionID: "version-2",
			},
		},
		batchSize:       1,
		skipRetained:    false,
		wantErr:         true,
		wantDeleteCalls: 1,
	},
	{
		name:         "locked then fatal error stops",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:        "file_001",
				prefix:      "prefix/",
				versionID:   "version-1",
				deleteCode:  "AccessDenied",
				lockedUntil: time.Now().Add(time.Hour),
			},
			{
				name:       "file_002",
				prefix:     "prefix/",
				versionID:  "version-2",
				deleteCode: "InternalError",
			},
		},
		batchSize:       2,
		wantErr:         true,
		wantDeleteCalls: 1,
		wantHeadCalls:   1,
	},
	{
		name:         "active retention continues to next batch",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:        "file_001",
				prefix:      "prefix/",
				versionID:   "version-1",
				deleteCode:  "AccessDenied",
				lockedUntil: time.Now().Add(time.Hour),
			},
			{
				name:        "file_002",
				prefix:      "prefix/",
				versionID:   "version-2",
				deleteCode:  "AccessDenied",
				lockedUntil: time.Now().Add(time.Hour),
			},
		},
		batchSize:             1,
		expectedMessageInLogs: `2 S3 objects with active retention; objects: ["prefix/file_001" "prefix/file_002"]; not shown: 0`,
		wantDeleteCalls:       2,
		wantHeadCalls:         2,
	},
	{
		name:         "expired retention stops",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:        "file_001",
				prefix:      "prefix/",
				versionID:   "version-1",
				deleteCode:  "AccessDenied",
				lockedUntil: time.Now().Add(-time.Hour),
			},
			{
				name:      "file_002",
				prefix:    "prefix/",
				versionID: "version-2",
			},
		},
		batchSize:       1,
		wantErr:         true,
		wantDeleteCalls: 1,
		wantHeadCalls:   1,
	},
	{
		name:         "ordinary access denial stops",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:       "file_001",
				prefix:     "prefix/",
				versionID:  "version-1",
				deleteCode: "AccessDenied",
			},
			{
				name:      "file_002",
				prefix:    "prefix/",
				versionID: "version-2",
			},
		},
		batchSize:       1,
		wantErr:         true,
		wantDeleteCalls: 1,
		wantHeadCalls:   1,
	},
	{
		name:         "other object error stops",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:       "file_001",
				prefix:     "prefix/",
				versionID:  "version-1",
				deleteCode: "InternalError",
			},
			{
				name:      "file_002",
				prefix:    "prefix/",
				versionID: "version-2",
			},
		},
		batchSize:       1,
		wantErr:         true,
		wantDeleteCalls: 1,
	},
	{
		name:         "metadata error stops",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:       "file_001",
				prefix:     "prefix/",
				versionID:  "version-1",
				deleteCode: "AccessDenied",
				headErr:    errors.New("head failed"),
			},
			{
				name:      "file_002",
				prefix:    "prefix/",
				versionID: "version-2",
			},
		},
		batchSize:       1,
		wantErr:         true,
		wantDeleteCalls: 1,
		wantHeadCalls:   1,
	},
	{
		name:         "request error stops",
		skipRetained: true,
		objects: []s3ObjectInfo{
			{
				name:       "file_001",
				prefix:     "prefix/",
				versionID:  "version-1",
				requestErr: errors.New("request failed"),
			},
			{
				name:      "file_002",
				prefix:    "prefix/",
				versionID: "version-2",
			},
		},
		batchSize:       1,
		wantErr:         true,
		wantDeleteCalls: 1,
	},
}

// region s3Mock

type s3Mock struct {
	API
	t           *testing.T
	objects     []s3ObjectInfo
	deleteCalls int
	headCalls   int
}

func (c *s3Mock) DeleteObjects(_ context.Context, in *awss3.DeleteObjectsInput, _ ...func(*awss3.Options)) (*awss3.DeleteObjectsOutput, error) {
	c.deleteCalls++

	out := &awss3.DeleteObjectsOutput{}
	for _, requested := range in.Delete.Objects {
		var obj s3ObjectInfo
		found := false
		for _, candidate := range c.objects {
			if candidate.prefix+candidate.name == aws.ToString(requested.Key) && candidate.versionID == aws.ToString(requested.VersionId) {
				obj = candidate
				found = true
				break
			}
		}
		if aws.ToString(in.Bucket) != "bucket" || !found {
			c.t.Fatalf("unexpected S3 object: bucket=%q key=%q version=%q", aws.ToString(in.Bucket), aws.ToString(requested.Key), aws.ToString(requested.VersionId))
		}
		if obj.requestErr != nil {
			return nil, obj.requestErr
		}
		if obj.deleteCode != "" {
			out.Errors = append(out.Errors, types.Error{
				Key:       requested.Key,
				VersionId: requested.VersionId,
				Code:      aws.String(obj.deleteCode),
			})
		} else {
			out.Deleted = append(out.Deleted, types.DeletedObject{
				Key:       requested.Key,
				VersionId: requested.VersionId,
			})
		}
	}

	return out, nil
}

func (c *s3Mock) HeadObject(_ context.Context, in *awss3.HeadObjectInput, _ ...func(*awss3.Options)) (*awss3.HeadObjectOutput, error) {
	c.headCalls++

	var obj s3ObjectInfo
	found := false
	for _, candidate := range c.objects {
		if candidate.prefix+candidate.name == aws.ToString(in.Key) && candidate.versionID == aws.ToString(in.VersionId) {
			obj = candidate
			found = true
			break
		}
	}
	if aws.ToString(in.Bucket) != "bucket" || !found {
		c.t.Fatalf("unexpected S3 object: bucket=%q key=%q version=%q", aws.ToString(in.Bucket), aws.ToString(in.Key), aws.ToString(in.VersionId))
	}
	out := &awss3.HeadObjectOutput{}
	if !obj.lockedUntil.IsZero() {
		out.ObjectLockMode = types.ObjectLockModeCompliance
		out.ObjectLockRetainUntilDate = &obj.lockedUntil
	}

	return out, obj.headErr
}

func (c *s3Mock) objectsToDelete() []storage.Object {
	objectsToDelete := make([]storage.Object, 0, len(c.objects))
	for _, obj := range c.objects {
		objectsToDelete = append(objectsToDelete, storage.NewLocalObjectWithVersion(
			obj.name,
			time.Time{},
			0,
			obj.versionID,
			"",
		))
	}
	return objectsToDelete
}

// endregion
