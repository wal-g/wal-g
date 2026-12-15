package postgres

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	pgerrors "github.com/wal-g/wal-g/internal/databases/postgres/errors"
)

func TestIncrementalPageReaderFullScanLayouts(t *testing.T) {
	fixture, err := os.ReadFile(pagedFileName)
	require.NoError(t, err)
	// Fixture blocks 2, 3 and 4 have LSNs below, equal to and above sampleLSN.
	// Add a new (zero) page to check that it is copied regardless of the base LSN.
	source := make([]byte, 4*DatabasePageSize)
	copy(source, fixture[2*DatabasePageSize:5*DatabasePageSize])

	for _, tc := range []struct {
		name             string
		pageLayout       byte
		additionalLayout uint16
		corruptHeader    bool
		wantError        bool
	}{
		{name: "PostgreSQL default", pageLayout: 4},
		{name: "Greenplum reader still accepts PostgreSQL", pageLayout: 4, additionalLayout: 14},
		{name: "Greenplum and Cloudberry layout", pageLayout: 14, additionalLayout: 14},
		{name: "PostgreSQL rejects layout 14", pageLayout: 14, wantError: true},
		{name: "intermediate layout is unsupported", pageLayout: 13, additionalLayout: 14, wantError: true},
		{name: "additional layout still requires valid header", pageLayout: 14, additionalLayout: 14, corruptHeader: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pages := bytes.Clone(source)
			for block := range int64(3) {
				// The low byte of pd_pagesize_version holds the layout version.
				pages[block*DatabasePageSize+18] = tc.pageLayout
			}
			if tc.corruptHeader {
				binary.LittleEndian.PutUint16(pages[12:], 1) // pd_lower lies inside the page header
			}

			path := filepath.Join(t.TempDir(), "relation")
			require.NoError(t, os.WriteFile(path, pages, 0600))
			reader, size, err := readIncrementalFile(t.Context(), path, int64(len(pages)), sampleLSN, nil, tc.additionalLayout)
			if tc.wantError {
				var invalid pgerrors.InvalidBlockError
				require.ErrorAs(t, err, &invalid)
				require.Nil(t, reader)
				return
			}
			require.NoError(t, err)
			defer reader.Close()

			increment, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.Equal(t, size, int64(len(increment)))
			stream := bytes.NewReader(increment)
			fileSize, count, blockMap, err := GetIncrementHeaderFields(stream)
			require.NoError(t, err)
			require.Equal(t, uint64(len(pages)), fileSize)
			require.Equal(t, uint32(3), count)
			var blocks [3]uint32
			require.NoError(t, binary.Read(bytes.NewReader(blockMap), binary.LittleEndian, &blocks))
			require.Equal(t, [3]uint32{1, 2, 3}, blocks)
			payload, err := io.ReadAll(stream)
			require.NoError(t, err)
			require.Equal(t, pages[DatabasePageSize:], payload)
		})
	}
}
