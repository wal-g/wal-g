package postgres

import (
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheckWALFileMagic(t *testing.T) {
	tests := []struct {
		name      string
		header    []byte
		wantError error
	}{
		{
			name:   "accepts minimum valid magic",
			header: []byte{0x61, 0xD0, 0x00, 0x00},
		},
		{
			name:      "rejects magic below minimum",
			header:    []byte{0x60, 0xD0, 0x00, 0x00},
			wantError: InvalidWalFileMagicError{},
		},
		{
			name:      "rejects empty file",
			header:    []byte{},
			wantError: io.EOF,
		},
		{
			name:      "reports missing file",
			wantError: fs.ErrNotExist,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			filePath := filepath.Join(t.TempDir(), "wal")
			if test.header != nil {
				require.NoError(t, os.WriteFile(filePath, test.header, 0600))
			}

			err := checkWALFileMagic(filePath)
			switch test.wantError.(type) {
			case nil:
				require.NoError(t, err)
			case InvalidWalFileMagicError:
				require.ErrorAs(t, err, new(InvalidWalFileMagicError))
			default:
				require.ErrorIs(t, err, test.wantError)
			}
		})
	}
}
