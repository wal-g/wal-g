package postgres_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/testtools"
)

func TestVisitRecoveryWALFork(t *testing.T) {
	folder := testtools.MakeDefaultInMemoryStorageFolder()
	reader := internal.NewFolderReader(folder)
	size := postgres.LSN(postgres.WalSegmentSize)
	for _, tc := range []struct {
		name          string
		fork          postgres.LSN
		parent, child []postgres.WalSegmentNo
	}{
		{"mid-segment", 3*size + 1, []postgres.WalSegmentNo{1, 2}, []postgres.WalSegmentNo{3, 4}},
		{"boundary", 4 * size, []postgres.WalSegmentNo{1, 2, 3}, []postgres.WalSegmentNo{4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, folder.PutObject(t.Context(), "00000005.history", strings.NewReader("1\t"+size.String()+"\tstart\n2\t"+tc.fork.String()+"\tfork\n")))
			var names []string
			visit := func(name string) error { names = append(names, name); return nil }
			require.NoError(t, postgres.VisitRecoveryWAL(t.Context(), reader, size+1, 2*size, 5*size, 2, 5, visit))
			want := []string{"00000002.history"}
			for _, no := range tc.parent {
				want = append(want, no.GetFilename(2))
			}
			want = append(want, "00000005.history")
			for _, no := range tc.child {
				want = append(want, no.GetFilename(5))
			}
			require.Equal(t, want, names)
		})
	}
}
