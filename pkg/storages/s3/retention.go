package s3

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ExtendRetention uses the same WAL-G settings as a fresh upload. Shared
// Greenplum manifests reference the current object by key.
func (folder *Folder) ExtendRetention(ctx context.Context, key string) error {
	mode, until := folder.uploader.objectLock(ctx)
	if until == nil {
		return nil
	}

	// Use a whole second so the persisted deadline and a subsequent HEAD
	// agree even when the SDK or server drops fractional precision.
	deadline := until.Add(time.Second - time.Nanosecond).Truncate(time.Second)
	client, ok := folder.s3API.(interface {
		PutObjectRetention(context.Context, *s3.PutObjectRetentionInput, ...func(*s3.Options)) (*s3.PutObjectRetentionOutput, error)
	})
	if !ok {
		return fmt.Errorf("S3 client does not support PutObjectRetention")
	}
	_, err := client.PutObjectRetention(ctx, &s3.PutObjectRetentionInput{
		Bucket: folder.bucket,
		Key:    aws.String(folder.path + key),
		Retention: &types.ObjectLockRetention{
			Mode:            types.ObjectLockRetentionMode(mode),
			RetainUntilDate: &deadline,
		},
	})
	if err == nil {
		return nil
	}

	// Older uploads included the full deduplication window. S3 can reject a
	// shorter lock, or the write may have succeeded despite a lost response.
	current, checkErr := folder.headObject(ctx, key)
	if checkErr == nil && current != nil && current.ObjectLockRetainUntilDate != nil &&
		!current.ObjectLockRetainUntilDate.Before(deadline) &&
		(current.ObjectLockMode == mode || current.ObjectLockMode == types.ObjectLockModeCompliance) {
		return nil
	}
	return fmt.Errorf("extend retention for S3 object %q: %w", folder.path+key, err)
}
