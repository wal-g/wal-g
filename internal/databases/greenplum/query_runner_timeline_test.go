package greenplum

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/databases/postgres"
)

func TestBuildReadTimelineBySegmentUsesVersionedWalFunctions(t *testing.T) {
	tests := []struct {
		name     string
		version  int
		function string
	}{
		{name: "Greenplum 6", version: 90400, function: "pg_xlogfile_name"},
		{name: "Greenplum 7", version: 120000, function: "pg_walfile_name"},
		{name: "Cloudberry", version: 140000, function: "pg_walfile_name"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runner := &GpQueryRunner{PgQueryRunner: &postgres.PgQueryRunner{Version: test.version}}
			query, err := runner.buildReadTimelineBySegment()
			require.NoError(t, err)
			require.Contains(t, query, "pg_catalog.substr(pg_catalog."+test.function+"(pg_catalog.")
			require.Contains(t, query, "FROM gp_dist_random('pg_catalog.gp_id')")
			require.Contains(t, query, "UNION ALL\nSELECT -1, pg_catalog.substr(")
			require.Contains(t, query, "FROM pg_catalog.gp_id")
		})
	}
}

func TestValidateRestorePointTimelinesRequiresExactTopology(t *testing.T) {
	restoreLSNs := map[int]string{-1: "0/10", 0: "0/20"}
	require.NoError(t, validateRestorePointTimelines(restoreLSNs, map[int]uint32{-1: 1, 0: 2}))
	require.Error(t, validateRestorePointTimelines(restoreLSNs, map[int]uint32{-1: 1}))
	require.Error(t, validateRestorePointTimelines(restoreLSNs, map[int]uint32{-1: 1, 1: 2}))
	require.Error(t, validateRestorePointTimelines(restoreLSNs, map[int]uint32{-1: 1, 0: 0}))
}

func TestReadTimelineBySegmentBestEffort(t *testing.T) {
	restoreLSNs := map[int]string{-1: "0/10", 0: "0/20"}
	valid := map[int]uint32{-1: 1, 0: 2}

	actual := readTimelineBySegmentBestEffort(
		t.Context(),
		restoreLSNs,
		func(context.Context) (map[int]uint32, error) { return valid, nil },
	)
	require.Equal(t, valid, actual)

	actual = readTimelineBySegmentBestEffort(
		t.Context(),
		restoreLSNs,
		func(context.Context) (map[int]uint32, error) { return nil, errors.New("query failed") },
	)
	require.Nil(t, actual)

	actual = readTimelineBySegmentBestEffort(
		t.Context(),
		restoreLSNs,
		func(context.Context) (map[int]uint32, error) { return map[int]uint32{-1: 1}, nil },
	)
	require.Nil(t, actual)
}

func TestResolveGreenplumTimelineFallbacks(t *testing.T) {
	postgres.SetWalSize(64)
	walSegmentNo := postgres.WalSegmentNo(4)
	timeline1 := walSegmentNo.GetFilename(1) + ".lz4"
	timeline2 := walSegmentNo.GetFilename(2) + ".br"

	timeline, err := resolveGreenplumTimeline(
		RestorePointMetadata{TimelineBySegment: map[int]uint32{0: 2}},
		0,
		walSegmentNo,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint32(2), timeline)

	timeline, err = resolveGreenplumTimeline(
		RestorePointMetadata{Name: "legacy", TimeLine: 3},
		-1,
		walSegmentNo,
		[]string{timeline1, timeline2},
	)
	require.NoError(t, err)
	require.Equal(t, uint32(3), timeline)

	legacy := RestorePointMetadata{Name: "legacy"}
	timeline, err = resolveGreenplumTimeline(legacy, 0, walSegmentNo, []string{timeline1})
	require.NoError(t, err)
	require.Equal(t, uint32(1), timeline)

	_, err = resolveGreenplumTimeline(legacy, 0, walSegmentNo, []string{timeline1, timeline2})
	require.ErrorContains(t, err, "found 2 endpoint WAL timelines")

	_, err = resolveGreenplumTimeline(legacy, 0, walSegmentNo, nil)
	require.ErrorContains(t, err, "found 0 endpoint WAL timelines")
}
