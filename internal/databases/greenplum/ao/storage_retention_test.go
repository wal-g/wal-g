package ao

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

type retentionFolder struct {
	storage.Folder
	attempts []string
	failOn   string
}

func (f *retentionFolder) ExtendRetention(_ context.Context, key string) error {
	f.attempts = append(f.attempts, key)
	if key == f.failOn {
		return storage.NewObjectNotFoundError(key)
	}
	return nil
}

func TestExtendChainRetention(t *testing.T) {
	t.Run("a full file needs only its own lock", func(t *testing.T) {
		folder := &retentionFolder{}
		u := StorageUploader{uploader: internal.NewRegularUploader(nil, folder)}

		require.NoError(t, u.extendChainRetention(t.Context(), "base_aoseg"))
		require.Equal(t, []string{"aosegments/base_aoseg"}, folder.attempts)
	})

	t.Run("renew each delta from newest to oldest, then the full file", func(t *testing.T) {
		folder := &retentionFolder{}
		u := StorageUploader{uploader: internal.NewRegularUploader(nil, folder)}

		require.NoError(t, u.extendChainRetention(t.Context(), "base_D_5_D_7_aoseg"))
		require.Equal(t, []string{
			"aosegments/base_D_5_D_7_aoseg",
			"aosegments/base_D_5_aoseg",
			"aosegments/base_aoseg",
		}, folder.attempts)
	})

	t.Run("stop at the first missing delta", func(t *testing.T) {
		folder := &retentionFolder{failOn: "aosegments/base_D_5_aoseg"}
		u := StorageUploader{uploader: internal.NewRegularUploader(nil, folder)}

		err := u.extendChainRetention(t.Context(), "base_D_5_D_7_aoseg")
		require.ErrorAs(t, err, &storage.ObjectNotFoundError{})
		require.ErrorContains(t, err, folder.failOn)
		require.Equal(t, []string{
			"aosegments/base_D_5_D_7_aoseg",
			"aosegments/base_D_5_aoseg",
		}, folder.attempts)
	})
}
