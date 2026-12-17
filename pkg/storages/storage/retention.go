package storage

import (
	"context"
	"time"
)

// ObjectRetention extends the compliance lock on the current version of a key.
type ObjectRetention interface {
	CompliancePeriod() time.Duration
	RetainObject(ctx context.Context, key string, until time.Time) error
}

type retentionDeadlineKey struct{}

// WithRetentionDeadline gives the commit objects the same deadline as their dependencies.
func WithRetentionDeadline(ctx context.Context, until time.Time) context.Context {
	return context.WithValue(ctx, retentionDeadlineKey{}, until)
}

func RetentionDeadline(ctx context.Context) time.Time {
	until, _ := ctx.Value(retentionDeadlineKey{}).(time.Time)
	return until
}
