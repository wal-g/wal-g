package greenplum

import (
	"context"
	"fmt"
	"regexp"
	"strconv"

	"github.com/apache/cloudberry-go-libs/cluster"
	"github.com/jackc/pgx/v5"
	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal/databases/greenplum/ao"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/internal/walparser"
)

// GpQueryRunner is implementation for controlling Greenplum
type GpQueryRunner struct {
	*postgres.PgQueryRunner
}

type aoRelPgClassInfo struct {
	oid           uint32
	relNameMd5    string
	relFileNodeID uint32
	relNAtts      int16
	spcNode       uint32
	storage       ao.RelStorageType
}

// NewGpQueryRunner builds QueryRunner from available connection
func NewGpQueryRunner(ctx context.Context, conn *pgx.Conn) (*GpQueryRunner, error) {
	pgQueryRunner, err := postgres.NewPgQueryRunner(ctx, conn)
	if err != nil {
		return nil, err
	}
	r := &GpQueryRunner{PgQueryRunner: pgQueryRunner}
	return r, nil
}

func ToGpQueryRunner(queryRunner *postgres.PgQueryRunner) *GpQueryRunner {
	return &GpQueryRunner{PgQueryRunner: queryRunner}
}

// BuildCreateGreenplumRestorePoint formats a query to create a restore point
func (queryRunner *GpQueryRunner) buildCreateGreenplumRestorePoint(
	restorePointName string,
	version Version,
) (string, error) {
	var queryTemplate string

	switch version.Flavor {
	case Greenplum:
		queryTemplate = "SELECT (public.gp_create_restore_point('%s'))::text"
	case Cloudberry:
		queryTemplate = "SELECT (pg_catalog.gp_create_restore_point('%s'))::text"
	default:
		return "", postgres.NewUnsupportedPostgresVersionError(queryRunner.Version)
	}

	return fmt.Sprintf(queryTemplate, restorePointName), nil
}

// CreateGreenplumRestorePoint creates a restore point
func (queryRunner *GpQueryRunner) CreateGreenplumRestorePoint(
	ctx context.Context,
	restorePointName string,
) (restoreLSNs map[int]string, err error) {
	conn := queryRunner.Connection
	version, err := queryRunner.GetGreenplumVersion(ctx)
	if err != nil {
		return nil, fmt.Errorf("error getting version: %w", err)
	}

	createRestorePointQuery, err := queryRunner.buildCreateGreenplumRestorePoint(restorePointName, version)
	if err != nil {
		return nil, fmt.Errorf("error building create restore point query: %w", err)
	}

	rows, err := conn.Query(ctx, createRestorePointQuery)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	restoreLSNs = make(map[int]string)
	restorePointPattern := regexp.MustCompile(`(-?\d+),([0-9A-F]+/[0-9A-F]+)`)
	for rows.Next() {
		var row string
		if err := rows.Scan(&row); err != nil {
			tracelog.WarningLogger.Printf("CreateGreenplumRestorePoint:  %v\n", err.Error())
		}
		match := restorePointPattern.FindStringSubmatch(row)
		if match == nil {
			return nil, fmt.Errorf("failed to parse CreateGreenplumRestorePoint output row: %s", row)
		}
		contentID, err := strconv.Atoi(match[1])
		if err != nil {
			return nil, errors.Wrapf(err, "failed to parse the contentID value (%s)", match[1])
		}
		restoreLSNs[contentID] = match[2]
	}

	if rows.Err() != nil {
		return nil, rows.Err()
	}
	return restoreLSNs, nil
}

func (queryRunner *GpQueryRunner) buildReadTimelineBySegment() (string, error) {
	var timelineExpression string
	switch {
	case queryRunner.Version >= 100000:
		timelineExpression = "pg_catalog.substr(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_insert_lsn()), 1, 8)"
	case queryRunner.Version >= 90000:
		timelineExpression = "pg_catalog.substr(pg_catalog.pg_xlogfile_name(pg_catalog.pg_current_xlog_insert_location()), 1, 8)"
	default:
		return "", postgres.NewUnsupportedPostgresVersionError(queryRunner.Version)
	}

	// Without FROM, Cloudberry can evaluate pg_walfile_name on a segment
	// and report its local timeline for the coordinator.
	return fmt.Sprintf(`SELECT gp_segment_id, %s
FROM gp_dist_random('pg_catalog.gp_id')
UNION ALL
SELECT -1, %s
FROM pg_catalog.gp_id;`, timelineExpression, timelineExpression), nil
}

// ReadTimelineBySegment returns the current WAL timeline for every primary
// segment and the coordinator (content ID -1).
func (queryRunner *GpQueryRunner) ReadTimelineBySegment(ctx context.Context) (map[int]uint32, error) {
	query, err := queryRunner.buildReadTimelineBySegment()
	if err != nil {
		return nil, err
	}
	rows, err := queryRunner.Connection.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	timelines := make(map[int]uint32)
	for rows.Next() {
		var contentID int
		var hexTimeline string
		if err := rows.Scan(&contentID, &hexTimeline); err != nil {
			return nil, err
		}
		value, err := strconv.ParseUint(hexTimeline, 16, 32)
		if err != nil {
			return nil, fmt.Errorf("parse timeline for Greenplum segment %d: %w", contentID, err)
		}
		timelines[contentID] = uint32(value)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return timelines, nil
}

const getGreenplumSegmentsInfoQuery = `SELECT
	dbid,
	content,
	role::text,
	port,
	hostname,
	datadir
FROM pg_catalog.gp_segment_configuration
WHERE role OPERATOR(pg_catalog.=) 'p'
ORDER BY content, role DESC;`

// GetGreenplumSegmentsInfo returns the information about segments
func (queryRunner *GpQueryRunner) GetGreenplumSegmentsInfo(ctx context.Context) ([]cluster.SegConfig, error) {
	conn := queryRunner.Connection
	rows, err := conn.Query(ctx, getGreenplumSegmentsInfoQuery)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	segments := make([]cluster.SegConfig, 0)
	for rows.Next() {
		var dbID int
		var contentID int
		var role string
		var port int
		var hostname string
		var dataDir string
		if err := rows.Scan(&dbID, &contentID, &role, &port, &hostname, &dataDir); err != nil {
			tracelog.WarningLogger.Printf("GetGreenplumSegmentsInfo:  %v\n", err.Error())
		}
		segment := cluster.SegConfig{
			DbID:      dbID,
			ContentID: contentID,
			Role:      role,
			Port:      port,
			Hostname:  hostname,
			DataDir:   dataDir,
		}
		segments = append(segments, segment)
	}

	return segments, rows.Err()
}

// GetGreenplumVersion returns version
func (queryRunner *GpQueryRunner) GetGreenplumVersion(ctx context.Context) (Version, error) {
	conn := queryRunner.Connection

	var versionStr string
	if err := conn.QueryRow(ctx, "SELECT pg_catalog.version()").Scan(&versionStr); err != nil {
		return Version{}, err
	}

	version, err := parseGreenplumVersion(versionStr)
	if err != nil {
		return Version{}, fmt.Errorf("error parsing version: %w", err)
	}

	return version, nil
}

// BuildIsInBackup formats a query to retrieve information about running backups
func (queryRunner *GpQueryRunner) buildIsInBackup() string {
	return `
SELECT pg_catalog.pg_is_in_backup(), gp_segment_id FROM gp_dist_random('gp_id')
UNION ALL
SELECT pg_catalog.pg_is_in_backup(), -1;
`
}

// TryGetLock tries to take advisory lock
func (queryRunner *GpQueryRunner) TryGetLock(ctx context.Context) (err error) {
	conn := queryRunner.Connection
	var lockFree bool
	err = conn.QueryRow(ctx, "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtext('gp_backup'))").Scan(&lockFree)
	if err != nil {
		return err
	}

	if !lockFree {
		return fmt.Errorf("lock is already taken")
	}
	return nil
}

// buildAbortBackupSegments aborts the running backup on the segments
func (queryRunner *GpQueryRunner) buildAbortBackupSegments() string {
	return `SELECT pg_catalog.pg_stop_backup(), gp_segment_id FROM gp_dist_random('gp_id');`
}

// buildAbortBackupSegments aborts the running backup on the master instance
func (queryRunner *GpQueryRunner) buildAbortBackupMaster() string {
	return `SELECT pg_catalog.pg_stop_backup();`
}

// IsInBackup check if there is backup running
func (queryRunner *GpQueryRunner) IsInBackup(ctx context.Context) (isInBackupByContentID map[int]bool, err error) {
	conn := queryRunner.Connection

	rows, err := conn.Query(ctx, queryRunner.buildIsInBackup())
	if err != nil {
		return nil, errors.Wrap(err, "QueryRunner IsInBackup: query failed")
	}

	defer rows.Close()
	results := make(map[int]bool)
	for rows.Next() {
		var contentID int
		var isInBackup bool
		if err := rows.Scan(&isInBackup, &contentID); err != nil {
			tracelog.WarningLogger.Printf("QueryRunner IsInBackup:  %v\n", err.Error())
		}
		results[contentID] = isInBackup
	}

	if rows.Err() != nil {
		return nil, rows.Err()
	}

	return results, nil
}

// AbortBackup stops the backup process on all segments
func (queryRunner *GpQueryRunner) AbortBackup(ctx context.Context) (err error) {
	tracelog.InfoLogger.Println("Calling pg_stop_backup() on all segments...")
	conn := queryRunner.Connection

	// Cleanup must not be cancellable: a signal must not strand segments mid-abort.
	cleanupCtx := context.WithoutCancel(ctx)

	errs := make([]error, 0)
	_, err = conn.Exec(cleanupCtx, "SET statement_timeout=0;")
	if err != nil {
		errs = append(errs, errors.Wrap(err, "QueryRunner AbortBackup: failed setting statement timeout in transaction"))
	}

	_, err = conn.Exec(cleanupCtx, queryRunner.buildAbortBackupSegments())
	if err != nil {
		errs = append(errs, errors.Wrap(err, "QueryRunner IsInBackup: segment backups stop error"))
	}
	tracelog.DebugLogger.Println("Stopped backups on segments")

	_, err = conn.Exec(cleanupCtx, queryRunner.buildAbortBackupMaster())
	if err != nil {
		errs = append(errs, errors.Wrap(err, "QueryRunner IsInBackup: master backup stop error"))
	}
	tracelog.DebugLogger.Println("Stopped backups on master")

	var finalErr error
	for i := range errs {
		finalErr = errors.Wrap(finalErr, errs[i].Error())
	}

	return finalErr
}

// FetchAOStorageMetadata queries the storage metadata for AO & AOCS tables (GreenplumDB)
func (queryRunner *GpQueryRunner) FetchAOStorageMetadata(ctx context.Context,
	dbInfo postgres.PgDatabaseInfo) (ao.RelFileStorageMap, error) {
	queryRunner.Mu.Lock()
	defer queryRunner.Mu.Unlock()

	tracelog.InfoLogger.Printf("Querying pg_class for %s", dbInfo.Name)
	getStatQuery, err := queryRunner.buildAORelPgClassQuery(ctx)
	conn := queryRunner.Connection
	if err != nil {
		return nil, errors.Wrap(err, "failed to build the pg_class query")
	}

	rows, err := conn.Query(ctx, getStatQuery)
	if err != nil {
		return nil, errors.Wrap(err, "pg_class query failed")
	}

	defer rows.Close()
	relPgClassInfo := make(map[string]aoRelPgClassInfo)
	for rows.Next() {
		var oid uint32
		var relNameMd5 string
		var aoSegTableFqn string
		var relFileNodeID uint32
		var spcNode uint32
		var storage ao.RelStorageType
		var relNAtts int16
		if err := rows.Scan(&oid, &relNameMd5, &aoSegTableFqn, &relFileNodeID, &spcNode, &storage, &relNAtts); err != nil {
			return nil, errors.Wrapf(err, "failed to parse query result")
		}
		row := aoRelPgClassInfo{
			oid:           oid,
			relNameMd5:    relNameMd5,
			relFileNodeID: relFileNodeID,
			relNAtts:      relNAtts,
			spcNode:       spcNode,
			storage:       storage,
		}
		relPgClassInfo[aoSegTableFqn] = row
	}
	if rows.Err() != nil {
		return nil, rows.Err()
	}

	relStorageMap := make(ao.RelFileStorageMap)

	for aoSegTableFqn, row := range relPgClassInfo {
		var queryFunc func() (pgx.Rows, error)
		switch row.storage {
		case ao.AppendOptimized:
			queryFunc = func() (pgx.Rows, error) {
				query, err := queryRunner.buildAOMetadataQuery(aoSegTableFqn)
				if err != nil {
					return nil, err
				}

				return conn.Query(ctx, query)
			}
		case ao.ColumnOriented:
			queryFunc = func() (pgx.Rows, error) {
				query, err := queryRunner.buildAOCSMetadataQuery()
				if err != nil {
					return nil, err
				}

				return conn.Query(ctx, query, row.oid)
			}
		default:
			tracelog.WarningLogger.Printf("Unexpected relation storage type %c for relfilenode %d in database %s",
				row.storage, row.relFileNodeID, dbInfo.Name)
			continue
		}

		err = loadStorageMetadata(relStorageMap, dbInfo, queryFunc, aoSegTableFqn, relPgClassInfo)
		if err != nil {
			tracelog.WarningLogger.Printf("failed to fetch the AOCS storage metadata: %v\n", err)
		}
	}

	return relStorageMap, nil
}

func loadStorageMetadata(relStorageMap ao.RelFileStorageMap, dbInfo postgres.PgDatabaseInfo,
	queryFn func() (pgx.Rows, error), aoSegTableFqn string, relPgClassInfo map[string]aoRelPgClassInfo) error {
	rows, err := queryFn()
	if err != nil {
		return errors.Wrap(err, "storage metadata query failed")
	}

	defer rows.Close()
	for rows.Next() {
		var segNo int
		var modCount int64
		var eof int64

		if err := rows.Scan(&segNo, &modCount, &eof); err != nil {
			tracelog.WarningLogger.Printf("failed to parse query result: %v\n", err.Error())
		}

		cInfo := relPgClassInfo[aoSegTableFqn]
		relFileLoc := walparser.NewBlockLocation(walparser.Oid(cInfo.spcNode), dbInfo.Oid, walparser.Oid(cInfo.relFileNodeID), uint32(segNo))
		// if tablespace id is zero, use the default database tablespace id
		if relFileLoc.RelationFileNode.SpcNode == walparser.Oid(0) {
			relFileLoc.RelationFileNode.SpcNode = dbInfo.TblSpcOid
		}
		relStorageMap[*relFileLoc] = ao.NewRelFileMetadata(cInfo.relNameMd5, cInfo.storage, eof, modCount)
	}
	if rows.Err() != nil {
		return rows.Err()
	}
	return nil
}

const gpAoRelationPgClassQuery = `
SELECT seg.aooid, pg_catalog.md5(seg.aotablefqn),
	'pg_aoseg.' OPERATOR(pg_catalog.||) pg_catalog.quote_ident(aoseg_c.relname) AS aosegtablefqn,
	seg.relfilenode, seg.reltablespace, seg.relstorage, seg.relnatts 
FROM pg_catalog.pg_class aoseg_c
JOIN (
	SELECT pg_ao.relid AS aooid, pg_ao.segrelid, 
			aotables.aotablefqn, aotables.relstorage, 
			aotables.relnatts, aotables.relfilenode, aotables.reltablespace
	FROM pg_catalog.pg_appendonly pg_ao
	JOIN (
		SELECT
		    c.oid,
		    pg_catalog.quote_ident(n.nspname) OPERATOR(pg_catalog.||) '.' OPERATOR(pg_catalog.||) pg_catalog.quote_ident(c.relname)
			AS aotablefqn, 
			c.relstorage,
			c.relnatts,
			c.relfilenode,
			c.reltablespace 
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON c.relnamespace OPERATOR(pg_catalog.=) n.oid
		WHERE relstorage IN ( 'a', 'c' ) AND relpersistence OPERATOR(pg_catalog.=) 'p'
		) aotables ON pg_ao.relid OPERATOR(pg_catalog.=) aotables.oid
	) seg ON aoseg_c.oid OPERATOR(pg_catalog.=) seg.segrelid;
`

const cbAoRelationPgClassQuery = `
SELECT seg.aooid, pg_catalog.md5(seg.aotablefqn),
	'pg_aoseg.' OPERATOR(pg_catalog.||) pg_catalog.quote_ident(aoseg_c.relname) AS aosegtablefqn,
	seg.relfilenode, seg.reltablespace, seg.relstorage, seg.relnatts 
FROM pg_catalog.pg_class aoseg_c
JOIN (
	SELECT pg_ao.relid AS aooid, pg_ao.segrelid, 
			aotables.aotablefqn, aotables.relstorage, 
			aotables.relnatts, aotables.relfilenode, aotables.reltablespace
	FROM pg_catalog.pg_appendonly pg_ao
	JOIN (
            SELECT 
                c.oid,
                pg_catalog.quote_ident(n.nspname) OPERATOR(pg_catalog.||) '.' OPERATOR(pg_catalog.||) pg_catalog.quote_ident(c.relname)
				AS aotablefqn,
                ASCII(CASE WHEN am.amname OPERATOR(pg_catalog.=) 'ao_row'
				THEN 'a' WHEN am.amname OPERATOR(pg_catalog.=) 'ao_column'
				THEN 'c' ELSE 'unknown' END) as relstorage,
                c.relnatts,
                c.relfilenode,
                c.reltablespace
            FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON c.relnamespace OPERATOR(pg_catalog.=) n.oid
                JOIN pg_catalog.pg_am am ON c.relam OPERATOR(pg_catalog.=) am.oid
            WHERE
                am.amname in ('ao_row', 'ao_column') AND relpersistence OPERATOR(pg_catalog.=) 'p'
		) aotables ON pg_ao.relid OPERATOR(pg_catalog.=) aotables.oid
	) seg ON aoseg_c.oid OPERATOR(pg_catalog.=) seg.segrelid;
`

func (queryRunner *GpQueryRunner) buildAORelPgClassQuery(ctx context.Context) (string, error) {
	version, err := queryRunner.GetGreenplumVersion(ctx)
	if err != nil {
		return "", err
	}

	switch version.Flavor {
	case Greenplum:
		{
			switch {
			case queryRunner.Version >= 120000:
				return cbAoRelationPgClassQuery, nil
			case queryRunner.Version >= 90000:
				return gpAoRelationPgClassQuery, nil
			case queryRunner.Version == 0:
				return "", postgres.NewNoPostgresVersionError()
			default:
				return "", postgres.NewUnsupportedPostgresVersionError(queryRunner.Version)
			}
		}
	case Cloudberry:
		return cbAoRelationPgClassQuery, nil
	default:
		return "", fmt.Errorf("unsupported greenplum flavor: %s", version.Flavor.String())
	}
}

func (queryRunner *GpQueryRunner) buildAOCSMetadataQuery() (string, error) {
	switch {
	case queryRunner.Version >= 90000:
		return `SELECT aocs.physical_segno as segno, aocs.modcount, aocs.eof " +
			"FROM gp_toolkit.__gp_aocsseg($1::oid) aocs;`, nil
	case queryRunner.Version == 0:
		return "", postgres.NewNoPostgresVersionError()
	default:
		return "", postgres.NewUnsupportedPostgresVersionError(queryRunner.Version)
	}
}

func (queryRunner *GpQueryRunner) buildAOMetadataQuery(aoSegTableFqn string) (string, error) {
	switch {
	case queryRunner.Version >= 90000:
		return fmt.Sprintf(`SELECT segno, modcount, eof FROM %s;`, aoSegTableFqn), nil
	case queryRunner.Version == 0:
		return "", postgres.NewNoPostgresVersionError()
	default:
		return "", postgres.NewUnsupportedPostgresVersionError(queryRunner.Version)
	}
}
