package s3_test

import (
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/s3"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/test/mocks"
	"go.uber.org/mock/gomock"
)

func TestLockedDeletion(t *testing.T) {
	const name = "wal_005/000000010000000000000001.lz4"
	const key = "root/" + name
	for scenario, mixed := range map[string]bool{"protected": false, "mixed": true} {
		t.Run(scenario, func(t *testing.T) {
			api := mocks.NewMockAPI(gomock.NewController(t))
			folder := s3.NewFolder(api, nil, "root", &s3.Config{Bucket: "test", DeleteBatchSize: 6})
			ctx := storage.WithLockedDeletionFilter(t.Context(), func(o storage.Object) bool { return o.GetName() == name })
			var objects []storage.Object
			out := &awss3.DeleteObjectsOutput{}
			add := func(id, code string) {
				objects = append(objects, storage.NewLocalObjectWithVersion(name, time.Time{}, 0, id, ""))
				out.Errors = append(out.Errors, types.Error{Key: aws.String(key), VersionId: aws.String(id), Code: aws.String(code)})
			}
			expectHead := func(id string, result *awss3.HeadObjectOutput, err error) {
				api.EXPECT().HeadObject(gomock.Any(), &awss3.HeadObjectInput{
					Bucket: aws.String("test"), Key: aws.String(key), VersionId: aws.String(id),
				}).Return(result, err)
			}
			api.EXPECT().DeleteObjects(gomock.Any(), gomock.Any(), gomock.Any()).Return(out, nil)
			add("protected", "AccessDenied")
			expectHead("protected", &awss3.HeadObjectOutput{ObjectLockRetainUntilDate: aws.Time(time.Now().Add(time.Hour))}, nil)
			if mixed {
				add("expired", "AccessDenied")
				expectHead("expired", &awss3.HeadObjectOutput{ObjectLockRetainUntilDate: aws.Time(time.Now().Add(-time.Hour))}, nil)
				add("unknown", "AccessDenied")
				expectHead("unknown", &awss3.HeadObjectOutput{}, nil)
				add("failed", "AccessDenied")
				expectHead("failed", nil, errors.New("metadata unavailable"))
				add("other", "InternalError")
			}
			add("held", "AccessDenied")
			expectHead("held", &awss3.HeadObjectOutput{ObjectLockLegalHoldStatus: types.ObjectLockLegalHoldStatusOn}, nil)
			for len(objects) < 7 {
				objects = append(objects, storage.NewLocalObject("success", time.Time{}, 0))
			}
			if !mixed {
				api.EXPECT().DeleteObjects(gomock.Any(), gomock.Any(), gomock.Any()).Return(&awss3.DeleteObjectsOutput{
					Deleted: []types.DeletedObject{{Key: aws.String("root/success")}},
				}, nil)
				require.NoError(t, folder.DeleteObjects(ctx, objects))
				stats := storage.LockedDeletionFromContext(ctx)
				require.EqualValues(t, 1, stats.Deleted.Load())
				require.EqualValues(t, 7, stats.Submitted.Load())
				require.EqualValues(t, 2, stats.Skipped.Load())
				require.Zero(t, stats.Failed.Load())
				return
			}
			err := folder.DeleteObjects(ctx, objects)
			require.ErrorContains(t, err, "expired")
			stats := storage.LockedDeletionFromContext(ctx)
			require.EqualValues(t, 6, stats.Submitted.Load())
			require.EqualValues(t, 2, stats.Skipped.Load())
			require.EqualValues(t, 4, stats.Failed.Load())
			require.NotContains(t, err.Error(), "protected")
			require.NotContains(t, err.Error(), "held")
		})
	}
}

func TestLockedDeletionRejectsMismatchedHead(t *testing.T) {
	api := mocks.NewMockAPI(gomock.NewController(t))
	folder := s3.NewFolder(api, nil, "", &s3.Config{Bucket: "test"})
	obj := storage.NewLocalObjectWithVersion("wal", time.Time{}, 0, "v1", "")
	ctx := storage.WithLockedDeletionFilter(t.Context(), func(storage.Object) bool { return true })
	api.EXPECT().DeleteObjects(gomock.Any(), gomock.Any(), gomock.Any()).Return(&awss3.DeleteObjectsOutput{
		Errors: []types.Error{{Key: aws.String("wal"), VersionId: aws.String("v1"), Code: aws.String("AccessDenied")}},
	}, nil)
	api.EXPECT().HeadObject(gomock.Any(), gomock.Any()).Return(&awss3.HeadObjectOutput{
		VersionId: aws.String("v2"), ObjectLockLegalHoldStatus: types.ObjectLockLegalHoldStatusOn,
	}, nil)
	require.ErrorContains(t, folder.DeleteObjects(ctx, []storage.Object{obj}), "did not confirm")
}

func TestLockedDeletionRequiresExactVersion(t *testing.T) {
	api := mocks.NewMockAPI(gomock.NewController(t))
	folder := s3.NewFolder(api, nil, "", &s3.Config{Bucket: "test"})
	obj := storage.NewLocalObjectWithVersion("wal", time.Time{}, 0, "v1", "")
	for _, id := range []string{"", "v2", "v1"} {
		out := &awss3.DeleteObjectsOutput{Errors: []types.Error{{
			Key: aws.String("wal"), VersionId: aws.String(id), Code: aws.String("AccessDenied"),
		}}}
		api.EXPECT().DeleteObjects(gomock.Any(), gomock.Any(), gomock.Any()).Return(out, nil)
		ctx := t.Context()
		if id != "v1" {
			ctx = storage.WithLockedDeletionFilter(ctx, func(storage.Object) bool { return true })
		}
		require.ErrorContains(t, folder.DeleteObjects(ctx, []storage.Object{obj}), "AccessDenied")
	}
}
