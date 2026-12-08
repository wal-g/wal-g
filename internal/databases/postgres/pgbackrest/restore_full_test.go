package pgbackrest

import (
	"bytes"
	"compress/gzip"
	"crypto/sha1"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/memory"
)

func TestRestoreFullBundle(t *testing.T) {
	const label = "20250430-211837F"
	repo := memory.NewFolder("", memory.NewKVS())
	base := repo.GetSubFolder("backup/seg-1/" + label)
	gz := func(s string) []byte {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		_, err := w.Write([]byte(s))
		require.NoError(t, err)
		require.NoError(t, w.Close())
		return b.Bytes()
	}
	control, version, large := gz("control"), gz("9.4"), gz("outside bundle")
	manifest := fmt.Sprintf(`[backrest]
backrest-format=5
[backup]
backup-label="%s"
backup-type="full"
backup-bundle=true
[backup:option]
option-compress-type="gz"
[backup:target]
pg_data={"path":"/old/primary","type":"path"}
[target:path]
pg_data={}
pg_data/global={}
[target:file:default]
mode="0600"
[target:file]
pg_data/PG_VERSION={"size":3,"repo-size":%d,"checksum":"%x","bni":1,"bno":%d}
pg_data/global/pg_control={"size":7,"repo-size":%d,"checksum":"%x","bni":1}
pg_data/empty={"size":0}
pg_data/12345.1={"size":14,"checksum":"%x"}
`, label, len(version), sha1.Sum([]byte("9.4")), len(control), len(control), sha1.Sum([]byte("control")), sha1.Sum([]byte("outside bundle")))
	put := func(key string, data []byte) {
		require.NoError(t, base.PutObject(t.Context(), key, bytes.NewReader(data)))
	}
	put("backup.manifest", []byte(manifest))
	put("bundle/1", append(control, version...))
	put("pg_data/12345.1.gz", large)
	dest := filepath.Join(t.TempDir(), "data")
	require.NoError(t, RestoreFull(t.Context(), repo, "seg-1", label, dest))
	for name, want := range map[string]string{"PG_VERSION": "9.4", "global/pg_control": "control", "empty": "", "12345.1": "outside bundle"} {
		got, err := os.ReadFile(filepath.Join(dest, name))
		require.NoError(t, err)
		require.Equal(t, want, string(got))
	}
	require.Error(t, RestoreFull(t.Context(), repo, "seg-1", label, dest))
	require.Error(t, RestoreFull(t.Context(), repo, "seg0", label, filepath.Join(t.TempDir(), "data")))
	put("pg_data/12345.1.gz", gz("wrong contents"))
	require.ErrorContains(t, RestoreFull(t.Context(), repo, "seg-1", label, filepath.Join(t.TempDir(), "data")), "checksum")
	put("pg_data/12345.1.gz", large)
	put("bundle/1", control)
	require.Error(t, RestoreFull(t.Context(), repo, "seg-1", label, filepath.Join(t.TempDir(), "data")))
}
