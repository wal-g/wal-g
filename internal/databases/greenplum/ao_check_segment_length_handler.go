package greenplum

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/greenplum/ao"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

type dbInfo struct {
	DBName string
	Oid    uint32
}

type relNames struct {
	FileName   uint32
	TableName  string
	SegRelName string
	Size       int64
}

type AOLengthCheckSegmentHandler struct {
	port       string
	segnum     string
	rootFolder storage.Folder
}

func NewAOLengthCheckSegmentHandler(port, segnum string, rootFolder storage.Folder) (*AOLengthCheckSegmentHandler, error) {
	return &AOLengthCheckSegmentHandler{
		port:       port,
		segnum:     segnum,
		rootFolder: rootFolder}, nil
}

func (checker *AOLengthCheckSegmentHandler) CheckAOTableLengthSegment(ctx context.Context) {
	DBNames, err := checker.getDatabasesInfo(ctx)
	if err != nil {
		tracelog.ErrorLogger.FatalfOnError("unable to list databases %v", err)
	}

	for _, db := range DBNames {
		tracelog.DebugLogger.Println(db.DBName)
		conn, err := checker.connect(ctx, db.DBName)
		if err != nil {
			tracelog.ErrorLogger.FatalfOnError("unable to get connection %v", err)
		}

		AOTablesSize, err := checker.getTablesSizes(ctx, conn, db.Oid)
		if err != nil {
			tracelog.ErrorLogger.FatalfOnError("unable to get metadata EOF %v", err)
		}
		tracelog.DebugLogger.Printf("AO/AOCS relations in db: %d", len(AOTablesSize))

		entries, err := os.ReadDir(fmt.Sprintf("/var/lib/greenplum/data1/primary/%s/base/%d/", fmt.Sprintf("gpseg%s", checker.segnum), db.Oid))
		if err != nil {
			tracelog.ErrorLogger.FatalfOnError("unable to list tables` file directory %v", err)
		}

		for _, file := range entries {
			fileName := fmt.Sprintf("/base/%d/%s", db.Oid, strings.Split(file.Name(), ".")[0])
			fileInfo, err := file.Info()
			if err != nil {
				if os.IsNotExist(err) {
					tracelog.WarningLogger.Println(fileName, " deleted during filepath walk")
				} else {
					tracelog.ErrorLogger.FatalfOnError("unable to get file data %v", err)
				}
			}
			if !fileInfo.IsDir() {
				metaInfo, ok := AOTablesSize[fileName]
				if !ok {
					continue
				}
				tracelog.DebugLogger.Printf("found file for table: %s with size: %d", metaInfo.TableName, fileInfo.Size())
				metaInfo.Size -= fileInfo.Size()
				AOTablesSize[fileName] = metaInfo
			}
		}

		errors := checker.checkFileSizes(AOTablesSize)
		if len(errors) > 0 {
			tracelog.ErrorLogger.Fatalf("ao table length check failed, tables files are too short:\n%s\n", strings.Join(errors, "\n"))
		}

		err = conn.Close(ctx)
		if err != nil {
			tracelog.WarningLogger.Println("failed to close connection")
		}
	}
	tracelog.InfoLogger.Println("ao table length check passed")
}

func (checker *AOLengthCheckSegmentHandler) CheckAOBackupLengthSegment(ctx context.Context, backupName string) {
	DBNames, err := checker.getDatabasesInfo(ctx)
	if err != nil {
		tracelog.ErrorLogger.FatalfOnError("unable to list databases %v", err)
	}

	s3Files, err := checker.getAOBackupFilesData(ctx)
	if err != nil {
		tracelog.ErrorLogger.FatalfOnError("unable to get files data from s3 %v", err)
	}

	backupFilesMetadata, err := checker.getAOMetadata(ctx, backupName)
	if err != nil {
		tracelog.ErrorLogger.FatalfOnError("unable to get backup data %v", err)
	}
	tracelog.DebugLogger.Printf("AO/AOCS backupped files count: %d", len(backupFilesMetadata))

	errors := make([]string, 0)

	for _, db := range DBNames {
		entries, err := os.ReadDir(fmt.Sprintf("/var/lib/greenplum/data1/primary/%s/base/%d/", fmt.Sprintf("gpseg%s", checker.segnum), db.Oid))
		if err != nil {
			tracelog.ErrorLogger.FatalfOnError("unable to list tables` file directory %v", err)
		}

		for _, file := range entries {
			fileName := fmt.Sprintf("/base/%d/%s", db.Oid, file.Name())
			fileInfo, err := file.Info()
			if err != nil {
				if os.IsNotExist(err) {
					tracelog.WarningLogger.Println(fileName, " deleted during filepath walk")
				} else {
					tracelog.ErrorLogger.FatalfOnError("unable to get file data %v", err)
				}
			}
			backupFile, ok := backupFilesMetadata[fileName]
			if !ok {
				continue
			}
			tracelog.DebugLogger.Printf("found file : %s with size: %d", fileName, fileInfo.Size())
			if backupFile.EOF > fileInfo.Size() {
				errors = append(errors, fmt.Sprintf("table file %s is shorter than backup for %d", fileName, backupFile.EOF-fileInfo.Size()))
			}

			if backupFile.EOF > s3Files[backupFile.StoragePath] {
				errors = append(errors, fmt.Sprintf("s3 file %s is shorter than backup for %d",
					backupFile.StoragePath, backupFile.EOF-s3Files[backupFile.StoragePath]))
			}
		}
	}

	if len(errors) > 0 {
		tracelog.ErrorLogger.Fatalf("ao backup length check failed, backup is too long:\n%s\n", strings.Join(errors, "\n"))
	}
	tracelog.InfoLogger.Println("ao backup length check passed")
}

func (checker *AOLengthCheckSegmentHandler) checkFileSizes(AOTablesSize map[string]relNames) []string {
	errors := make([]string, 0)
	for _, v := range AOTablesSize {
		if v.Size > 0 {
			errors = append(errors, fmt.Sprintf("file for table %s is shorter than expected for %d", v.TableName, v.Size))
		}
	}
	return errors
}

func (checker *AOLengthCheckSegmentHandler) connect(ctx context.Context, db string) (*pgx.Conn, error) {
	return postgres.Connect(ctx, func(config *pgx.ConnConfig) error {
		a, err := strconv.Atoi(checker.port)
		if err != nil {
			return err
		}
		config.Port = uint16(a)
		if db != "" {
			config.Database = db
		}
		return nil
	})
}

func (checker *AOLengthCheckSegmentHandler) getTablesSizes(ctx context.Context, conn *pgx.Conn, dbOID uint32) (map[string]relNames, error) {
	rows, err := conn.Query(ctx, `SELECT 
  a.relfilenode file, 
  pg_catalog.quote_ident(n.nspname) OPERATOR(pg_catalog.||) '.' OPERATOR(pg_catalog.||) pg_catalog.quote_ident(a.relname) tname, 
  b.relname segname 
FROM 
  (
    SELECT 
      relname, 
      relid, 
      segrelid, 
      relpersistence, 
      relfilenode, 
      relnamespace 
    FROM 
      pg_catalog.pg_class
      JOIN pg_catalog.pg_appendonly ON oid OPERATOR(pg_catalog.=) relid
  ) a, 
  (
    SELECT 
      relname, 
      segrelid 
    FROM 
      pg_catalog.pg_class 
      JOIN pg_catalog.pg_appendonly ON oid OPERATOR(pg_catalog.=) segrelid
  ) b, 
  pg_catalog.pg_namespace n 
WHERE 
  a.relpersistence OPERATOR(pg_catalog.=) 'p' 
  AND a.segrelid OPERATOR(pg_catalog.=) b.segrelid 
  AND a.relnamespace OPERATOR(pg_catalog.=) n.oid;`)
	if err != nil {
		return nil, fmt.Errorf("unable to get ao/aocs tables %v", err)
	}
	defer rows.Close()

	AOTables := make([]relNames, 0)
	for rows.Next() {
		row := relNames{}
		if err := rows.Scan(&row.FileName, &row.TableName, &row.SegRelName); err != nil {
			return nil, fmt.Errorf("unable to parse query output %v", err)
		}
		AOTables = append(AOTables, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("unable to read ao/aocs tables %v", err)
	}

	AOTablesSize := make(map[string]relNames, 0)
	for _, table := range AOTables {
		table.Size, err = checker.getTableMetadataEOF(ctx, table, conn)
		if err != nil {
			return nil, fmt.Errorf("unable to get table metadata %v", err)
		}
		AOTablesSize[fmt.Sprintf("/base/%d/%d", dbOID, table.FileName)] = table
		tracelog.DebugLogger.Printf("table: %s size: %d", table.TableName, table.Size)
	}
	return AOTablesSize, nil
}

func (checker *AOLengthCheckSegmentHandler) getDatabasesInfo(ctx context.Context) ([]dbInfo, error) {
	conn, err := checker.connect(ctx, "")
	if err != nil {
		tracelog.ErrorLogger.FatalfOnError("unable to get connection %v", err)
	}
	defer func() {
		if err := conn.Close(ctx); err != nil {
			tracelog.WarningLogger.Println("failed close conn")
		}
	}()

	rows, err := conn.Query(ctx, "SELECT datname, oid FROM pg_catalog.pg_database WHERE datallowconn")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	names := make([]dbInfo, 0)
	for rows.Next() {
		db := dbInfo{}
		if err = rows.Scan(&db.DBName, &db.Oid); err != nil {
			return nil, err
		}
		tracelog.DebugLogger.Printf("existing database: %s oid: %d", db.DBName, db.Oid)
		names = append(names, db)
	}

	return names, rows.Err()
}

func (checker *AOLengthCheckSegmentHandler) getTableMetadataEOF(ctx context.Context, row relNames, conn *pgx.Conn) (int64, error) {
	//query to get expected table size in metadata
	var query string
	if !strings.Contains(row.SegRelName, "aocs") {
		query = fmt.Sprintf("SELECT sum(eof) FROM pg_aoseg.%s", row.SegRelName)
	} else {
		query = fmt.Sprintf("SELECT sum(eof) FROM gp_toolkit.__gp_aocsseg('%s')", row.TableName)
	}

	// sum is NULL for empty table
	var metaEOF *int64
	if err := conn.QueryRow(ctx, query).Scan(&metaEOF); err != nil {
		return 0, err
	}
	if metaEOF == nil {
		return 0, nil
	}
	return *metaEOF, nil
}

func (checker *AOLengthCheckSegmentHandler) getAOMetadata(ctx context.Context, backupName string) (ao.BackupFiles, error) {
	rootFolder := checker.rootFolder

	var backup internal.Backup

	backup, err := internal.GetBackupByName(ctx, backupName,
		fmt.Sprintf("%s/seg%s/%s", utility.SegmentsPath, checker.segnum, utility.BaseBackupPath), rootFolder)
	if err != nil {
		tracelog.ErrorLogger.Printf("failed to get backup with name: %s", backupName)
		return nil, err
	}

	tracelog.DebugLogger.Printf("backup %s", backup.Name)
	files := ao.NewFilesMetadataDTO()

	err = internal.FetchDto(ctx, backup.Folder, &files, ao.GetFilesMetadataPath(backup.Name))
	if err != nil {
		tracelog.ErrorLogger.Printf("failed to fetch file data")
		return nil, err
	}

	tracelog.DebugLogger.Printf("successfully loaded file metadata from backup")

	return files.Files, nil
}

func (checker *AOLengthCheckSegmentHandler) getAOBackupFilesData(ctx context.Context) (map[string]int64, error) {
	rootFolder := checker.rootFolder
	aoFolder := rootFolder.GetSubFolder(fmt.Sprintf("%s/seg%s/%s/aosegments/", utility.SegmentsPath, checker.segnum, utility.BaseBackupPath))

	files, _, err := aoFolder.ListFolder(ctx)
	if err != nil {
		tracelog.ErrorLogger.Printf("failed to list s3 objects: %v", err)
		return nil, err
	}

	fileData := make(map[string]int64, len(files))

	for _, file := range files {
		fileData[file.GetName()] = file.GetSize()
	}

	tracelog.DebugLogger.Printf("successfully loaded file data from backup")

	return fileData, nil
}
