package storage

import "context"

// ExtendRetention applies the destination's configured retention to a reused
// object. Folders without retention support need no work on reuse.
func ExtendRetention(ctx context.Context, folder Folder, key string) error {
	if extender, ok := folder.(interface {
		ExtendRetention(context.Context, string) error
	}); ok {
		return extender.ExtendRetention(ctx, key)
	}
	return nil
}
