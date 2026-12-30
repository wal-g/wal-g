package storage

import (
	"context"
	"sync/atomic"
)

type lockedDeletionKey struct{}

// LockedDeletion tracks backend responses separately from logical selections,
// which may fan out to more than one storage.
type LockedDeletion struct {
	Eligible  func(Object) bool
	Submitted atomic.Int64
	Deleted   atomic.Int64
	Skipped   atomic.Int64
	Failed    atomic.Int64
}

// WithLockedDeletionFilter allows a cleanup operation to defer selected objects
// only when the backend verifies active protection on the exact version.
func WithLockedDeletionFilter(ctx context.Context, eligible func(Object) bool) context.Context {
	return context.WithValue(ctx, lockedDeletionKey{}, &LockedDeletion{Eligible: eligible})
}

func LockedDeletionFromContext(ctx context.Context) *LockedDeletion {
	policy, _ := ctx.Value(lockedDeletionKey{}).(*LockedDeletion)
	return policy
}
