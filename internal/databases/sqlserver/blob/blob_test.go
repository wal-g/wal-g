package blob

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/memory"
)

func TestPutBlockList_CommittedModeReportsUploadedRevAsGarbage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	idx := NewIndex(ctx, memory.NewFolder("", memory.NewKVS()))
	id := "data_00002"

	// Upload and commit the block, then upload it again.
	idx.PutBlock(id, 1)
	_, err := idx.PutBlockList(&XBlockListIn{Blocks: []XBlockIn{{ID: id, Mode: BlockUncommitted}}})
	require.NoError(t, err)
	assert.Equal(t, id+".2", idx.PutBlock(id, 1))

	// Keeping the committed copy must delete the re-uploaded revision.
	garbage, err := idx.PutBlockList(&XBlockListIn{Blocks: []XBlockIn{{ID: id, Mode: BlockCommitted}}})
	require.NoError(t, err)
	assert.Equal(t, []string{id + ".2"}, garbage)
	assert.Zero(t, idx.icache[id].UploadedRev)
	assert.Zero(t, idx.icache[id].UploadedSize)
}
