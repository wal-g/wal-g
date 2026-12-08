package s3

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func (folder *Folder) CompliancePeriod() time.Duration {
	if folder.uploader.RetentionMode != string(types.ObjectLockModeCompliance) || folder.uploader.RetentionPeriod <= 0 {
		return 0
	}
	return folder.uploader.RetentionPeriod * time.Second
}

func (folder *Folder) RetainObject(ctx context.Context, key string, until time.Time) error {
	head, err := folder.headObject(ctx, key)
	if err != nil {
		return err
	}
	if head == nil {
		return storage.NewObjectNotFoundError(folder.path + key)
	}
	version := aws.ToString(head.VersionId)
	if version == "" {
		return fmt.Errorf("cannot protect unversioned S3 object %q", key)
	}
	if current := head.ObjectLockRetainUntilDate; current != nil && !current.Before(until) {
		if head.ObjectLockMode == types.ObjectLockModeCompliance {
			return nil
		}
		until = *current
	}
	client, ok := folder.s3API.(interface {
		PutObjectRetention(context.Context, *s3.PutObjectRetentionInput, ...func(*s3.Options)) (*s3.PutObjectRetentionOutput, error)
	})
	if !ok {
		return fmt.Errorf("S3 client does not implement PutObjectRetention")
	}
	_, err = client.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{
		Bucket: folder.bucket, Key: aws.String(folder.path + key), VersionId: head.VersionId,
		Retention: &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeCompliance, RetainUntilDate: &until},
	})
	if err != nil {
		// A concurrent backup may have already extended this version further,
		// or the server may have applied the write before the response was lost.
		current, checkErr := folder.headObject(ctx, key)
		if checkErr == nil && current != nil && aws.ToString(current.VersionId) == version &&
			current.ObjectLockMode == types.ObjectLockModeCompliance && current.ObjectLockRetainUntilDate != nil &&
			!current.ObjectLockRetainUntilDate.Before(until) {
			return nil
		}
		return fmt.Errorf("retain S3 object %q version %q: %w", key, version, err)
	}
	return nil
}
