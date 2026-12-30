package s3

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"golang.org/x/sync/errgroup"
)

// Keep the original error order and never probe a version outside this request.
func (folder *Folder) checkDeleteFailures(ctx context.Context, policy *storage.LockedDeletion,
	part []storage.Object, failures []types.Error,
) []types.Error {
	type version struct{ key, id string }
	eligible := make(map[version]bool)
	for _, obj := range part {
		if obj.GetVersionID() != "" && policy.Eligible(obj) {
			eligible[version{folder.path + obj.GetName(), obj.GetVersionID()}] = true
		}
	}
	skipped := make([]bool, len(failures))
	var checks errgroup.Group
	checks.SetLimit(8)
	for i, failure := range failures {
		if ctx.Err() != nil {
			break
		}
		v := version{aws.ToString(failure.Key), aws.ToString(failure.VersionId)}
		if aws.ToString(failure.Code) != "AccessDenied" || !eligible[v] {
			continue
		}
		checks.Go(func() error {
			if ctx.Err() == nil {
				skipped[i] = folder.isLockedVersion(ctx, &failures[i])
			}
			return nil
		})
	}
	_ = checks.Wait()
	unresolved := failures[:0]
	for i, failure := range failures {
		if !skipped[i] {
			unresolved = append(unresolved, failure)
		}
	}
	policy.Skipped.Add(int64(len(failures) - len(unresolved)))
	policy.Failed.Add(int64(len(unresolved)))
	return unresolved
}

func (folder *Folder) isLockedVersion(ctx context.Context, failure *types.Error) bool {
	key, id := aws.ToString(failure.Key), aws.ToString(failure.VersionId)
	head, err := folder.headVersion(ctx, key, failure.VersionId)
	switch {
	case err != nil:
		failure.Message = aws.String(fmt.Sprintf("%s (HeadObject failed: %v)", aws.ToString(failure.Message), err))
	case head == nil || (head.VersionId != nil && *head.VersionId != id):
		failure.Message = aws.String(aws.ToString(failure.Message) + " (HeadObject did not confirm the requested version)")
	default:
		until := aws.ToTime(head.ObjectLockRetainUntilDate)
		hold := head.ObjectLockLegalHoldStatus == types.ObjectLockLegalHoldStatusOn
		if hold || until.After(time.Now()) {
			expiry := "unset"
			if !until.IsZero() {
				expiry = until.UTC().Format(time.RFC3339)
			}
			tracelog.WarningLogger.Printf("S3 Object Lock: deferring deletion of %q", key)
			tracelog.DebugLogger.Printf("S3 Object Lock: %q version %q "+
				"(retainUntil=%s legalHold=%t)", key, id, expiry, hold)
			return true
		}
		failure.Message = aws.String(aws.ToString(failure.Message) + " (active Object Lock not confirmed)")
	}
	return false
}
