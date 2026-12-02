package internal

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

func deleteObjectsPhased(ctx context.Context, folder storage.Folder, objects []storage.Object) error {
	var sentinels, markers, payload []storage.Object
	for _, obj := range objects {
		if strings.HasSuffix(obj.GetName(), utility.SentinelSuffix) {
			if strings.Contains(obj.GetAdditionalInfo(), "DELETE") {
				markers = append(markers, obj)
			} else {
				sentinels = append(sentinels, obj)
			}
		} else {
			payload = append(payload, obj)
		}
	}
	for _, batch := range [][]storage.Object{sentinels, markers} {
		if len(batch) > 0 {
			if err := folder.DeleteObjects(ctx, batch); err != nil {
				return err
			}
		}
	}
	seen := map[string]bool{}
	for _, obj := range append(sentinels, markers...) {
		identity := multistorage.GetStorage(obj) + "/" + obj.GetName()
		if seen[identity] {
			continue
		}
		seen[identity] = true
		selected, err := multistorage.UseSpecificStorage(ctx, multistorage.GetStorage(obj), folder)
		if err != nil {
			return err
		}
		if err := waitForSentinelDeletion(ctx, selected, obj); err != nil {
			return err
		}
	}
	for len(payload) > 0 {
		n := min(len(payload), 500)
		if err := folder.DeleteObjects(ctx, payload[:n]); err != nil {
			return err
		}
		payload = payload[n:]
	}
	return nil
}

// Poll the same key and storage after DELETE, allowing briefly stale existence
// checks. Do not repeat DELETE: a new sentinel may have been written meanwhile.
func waitForSentinelDeletion(ctx context.Context, folder storage.Folder, obj storage.Object) error {
	identity := multistorage.GetStorage(obj) + "/" + obj.GetName()
	_, err := backoff.Retry(ctx, func() (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, backoff.Permanent(err)
		}
		exists, err := folder.Exists(ctx, obj.GetName())
		if err != nil {
			return false, backoff.Permanent(err)
		}
		if exists {
			return false, fmt.Errorf("sentinel deletion unconfirmed: %s", identity)
		}
		return true, ctx.Err()
	}, backoff.WithMaxTries(5), backoff.WithMaxElapsedTime(0),
		backoff.WithBackOff(&backoff.ExponentialBackOff{
			InitialInterval: 250 * time.Millisecond,
			Multiplier:      2,
			MaxInterval:     2 * time.Second,
		}),
		backoff.WithNotify(func(_ error, delay time.Duration) {
			tracelog.DebugLogger.Printf("Sentinel still visible after deletion: %s; retrying in %s", identity, delay)
		}))
	return err
}
