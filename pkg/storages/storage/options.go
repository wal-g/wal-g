package storage

import (
	"context"
	"time"
)

type additionalRetentionKey struct{}

type skipRetentionKey struct{}

// WithoutRetention omits WAL-G's configured retention for one write.
// Bucket-level default retention may still apply.
func WithoutRetention(ctx context.Context) context.Context {
	return context.WithValue(ctx, skipRetentionKey{}, true)
}

func SkipRetentionFromContext(ctx context.Context) bool {
	skip, _ := ctx.Value(skipRetentionKey{}).(bool)
	return skip
}

// WithAdditionalRetention extends the destination's compliance retention for one write.
func WithAdditionalRetention(ctx context.Context, extra time.Duration) context.Context {
	return context.WithValue(ctx, additionalRetentionKey{}, extra)
}

func AdditionalRetentionFromContext(ctx context.Context) time.Duration {
	extra, _ := ctx.Value(additionalRetentionKey{}).(time.Duration)
	return extra
}

type storageClassKey struct{}

// WithStorageClass sets the storage class for a write. An empty class uses the destination default.
func WithStorageClass(ctx context.Context, class string) context.Context {
	return context.WithValue(ctx, storageClassKey{}, class)
}

//nolint:revive // StorageClass is the S3 API term.
func StorageClassFromContext(ctx context.Context) string {
	class, _ := ctx.Value(storageClassKey{}).(string)
	return class
}

type metadataStorageClassKey struct{}

// WithMetadataStorageClass requests the destination's metadata class for one write.
func WithMetadataStorageClass(ctx context.Context) context.Context {
	return context.WithValue(ctx, metadataStorageClassKey{}, true)
}

func MetadataStorageClassRequested(ctx context.Context) bool {
	requested, _ := ctx.Value(metadataStorageClassKey{}).(bool)
	return requested
}

// WithSkipRetainedDeletion allows cleanup to defer deletion of S3 objects whose
// retention is still active. Other deletion errors remain fatal.
func WithSkipRetainedDeletion(ctx context.Context) context.Context {
	return context.WithValue(ctx, skipRetainedDeletionKey{}, true)
}

type skipRetainedDeletionKey struct{}

func SkipRetainedDeletionFromContext(ctx context.Context) bool {
	skip, _ := ctx.Value(skipRetainedDeletionKey{}).(bool)
	return skip
}
