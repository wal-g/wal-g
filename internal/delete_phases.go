package internal

import (
	"context"
	"strings"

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
	// A read replica can still return a sentinel after a successful delete.
	// Use the result of each delete batch to decide whether to proceed.
	for _, batch := range [][]storage.Object{sentinels, markers} {
		if len(batch) > 0 {
			if err := folder.DeleteObjects(ctx, batch); err != nil {
				return err
			}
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
