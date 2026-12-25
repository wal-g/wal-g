package binary

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/mongo/archive"
	"github.com/wal-g/wal-g/internal/databases/mongo/models"
	"github.com/wal-g/wal-g/internal/databases/mongo/stages"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const adminDB = "admin"
const localDB = "local"
const LatestBackupString = "LATEST_BACKUP"
const LatestOnReplica = "LATEST_ON_REPLICA"

const cursorCreateRetries = 10
const mongoConnectRetries = 3

var fastBackupCursorRetryDelays = []time.Duration{
	0,
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
}

type MongodService struct {
	Context     context.Context //nolint:containedctx // long-lived mongod client connection service
	MongoClient *mongo.Client
}

const mongoConnectRetryBudgetSlack = time.Minute

func mongoConnectElapsedBudget(timeout time.Duration) time.Duration {
	return (mongoConnectRetries+1)*timeout + mongoConnectRetryBudgetSlack
}

func mongoConnectRetryOptions(maxElapsedTime time.Duration) []backoff.RetryOption {
	return []backoff.RetryOption{
		backoff.WithMaxElapsedTime(maxElapsedTime),
		backoff.WithMaxTries(mongoConnectRetries + 1),
		backoff.WithNotify(func(err error, duration time.Duration) {
			tracelog.InfoLogger.Printf("Unable to connect due '%+v', next retry: %v", err, duration)
		}),
	}
}

func CreateMongodService(ctx context.Context, appName, mongodbURI string, timeout time.Duration) (*MongodService, error) {
	mongoClient, err := backoff.Retry(ctx,
		func() (*mongo.Client, error) {
			// v2 dropped SocketTimeout, client-wide SetTimeout would bound backup cursor lifetime, rely on ctx instead
			client, err := mongo.Connect(
				options.Client().ApplyURI(mongodbURI).
					SetServerSelectionTimeout(timeout).
					SetConnectTimeout(timeout).
					SetAppName(appName).
					SetDirect(true).
					SetRetryReads(false))
			if err != nil {
				return nil, errors.Wrap(err, "unable to connect to mongod")
			}
			if err := client.Ping(ctx, nil); err != nil {
				return nil, errors.Wrap(err, "ping to mongod is failed")
			}
			return client, nil
		},
		mongoConnectRetryOptions(mongoConnectElapsedBudget(timeout))...,
	)
	if err != nil {
		return nil, err
	}

	return &MongodService{
		Context:     ctx,
		MongoClient: mongoClient,
	}, nil
}

func CreateBackgroundMongodService(ctx context.Context, appName, mongodbURI string) (*MongodService, error) {
	mongoClient, err := backoff.Retry(ctx,
		func() (*mongo.Client, error) {
			client, err := mongo.Connect(
				options.Client().ApplyURI(mongodbURI).
					SetMaxPoolSize(1).
					SetMinPoolSize(1).
					SetServerSelectionTimeout(time.Minute * 10).
					SetConnectTimeout(time.Minute * 10).
					SetAppName(appName).
					SetDirect(true).
					SetRetryReads(false))
			if err != nil {
				return nil, errors.Wrap(err, "unable to connect to mongod")
			}
			if err := client.Ping(ctx, nil); err != nil {
				return nil, errors.Wrap(err, "ping to mongod is failed")
			}
			return client, nil
		},
		mongoConnectRetryOptions(backoff.DefaultMaxElapsedTime)...,
	)
	if err != nil {
		return nil, err
	}

	return &MongodService{
		Context:     ctx,
		MongoClient: mongoClient,
	}, nil
}

func (mongodService *MongodService) MongodVersion() (string, error) {
	versionHolder := struct {
		Version string `bson:"version"`
	}{}
	err := mongodService.MongoClient.Database(adminDB).RunCommand(
		mongodService.Context,
		bson.M{"buildInfo": 1},
	).Decode(&versionHolder)

	return versionHolder.Version, err
}

type MongodConfig struct {
	Net struct {
		BindIP string `bson:"bindIp" json:"bindIp"`
		Port   int    `bson:"port" json:"port"`
	} `bson:"net" json:"net"`
	Storage struct {
		DBPath string `bson:"dbPath" json:"dbPath"`
	} `bson:"storage" json:"storage"`
}

func (mongodService *MongodService) MongodConfig() (*MongodConfig, error) {
	getCmdLineOpts := struct {
		Parsed MongodConfig `bson:"parsed" json:"parsed"`
	}{}
	err := mongodService.MongoClient.Database(adminDB).RunCommand(
		mongodService.Context,
		bson.M{"getCmdLineOpts": 1},
	).Decode(&getCmdLineOpts)

	return &getCmdLineOpts.Parsed, err
}

func (mongodService *MongodService) GetReplSetName() (string, error) {
	replSetNameHolder := struct {
		ReplSetName string `bson:"setName"`
	}{}
	err := mongodService.MongoClient.Database(adminDB).RunCommand(
		mongodService.Context,
		bson.M{"isMaster": 1},
	).Decode(&replSetNameHolder)

	return replSetNameHolder.ReplSetName, err
}

func (mongodService *MongodService) GetBackupCursor() (cursor *mongo.Cursor, err error) {
	fastRetry, err := conf.GetBoolSettingDefault(conf.MongoDBBackupCursorFastRetry, false)
	if err != nil {
		return nil, errors.Wrapf(err, "unable to parse %s", conf.MongoDBBackupCursorFastRetry)
	}
	if fastRetry {
		return getBackupCursorWithRetryDelays(
			mongodService.Context,
			mongodService.openBackupCursor,
			fastBackupCursorRetryDelays,
		)
	}

	for i := 0; i < cursorCreateRetries; i++ {
		cursor, err = mongodService.openBackupCursor()
		if err == nil {
			break // success!
		}
		if !backupCursorErrorIsRetried(err) {
			return nil, err
		}
		if i+1 < cursorCreateRetries {
			minutes := time.Duration(i + 1)
			tracelog.WarningLogger.Printf("%+v. Sleep %d minutes and retry", err, minutes)
			select {
			case <-mongodService.Context.Done():
				return nil, mongodService.Context.Err()
			case <-time.After(time.Minute * minutes):
			}
		}
	}

	return cursor, err
}

func (mongodService *MongodService) openBackupCursor() (*mongo.Cursor, error) {
	return mongodService.MongoClient.Database(adminDB).Aggregate(mongodService.Context, mongo.Pipeline{
		{{Key: "$backupCursor", Value: bson.D{}}},
	})
}

func getBackupCursorWithRetryDelays(
	ctx context.Context,
	openBackupCursor func() (*mongo.Cursor, error),
	retryDelays []time.Duration,
) (cursor *mongo.Cursor, err error) {
	for attempt := 0; ; attempt++ {
		cursor, err = openBackupCursor()
		if err == nil || !backupCursorErrorIsRetried(err) || attempt == len(retryDelays) {
			return cursor, err
		}

		delay := retryDelays[attempt]
		if delay == 0 {
			tracelog.WarningLogger.Printf("%+v. Retry immediately", err)
		} else {
			tracelog.WarningLogger.Printf("%+v. Sleep %s and retry", err, delay)
		}

		if err := waitForBackupCursorRetry(ctx, delay); err != nil {
			return nil, err
		}
	}
}

func waitForBackupCursorRetry(ctx context.Context, delay time.Duration) error {
	if delay == 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func backupCursorErrorIsRetried(err error) bool {
	return strings.Contains(err.Error(), "(Location50915)") ||
		strings.Contains(err.Error(), "(BackupCursorOpenConflictWithCheckpoint)") // mongodb take checkpoint
}

func (mongodService *MongodService) GetBackupCursorExtended(backupCursorMeta *BackupCursorMeta) (*mongo.Cursor, error) {
	return mongodService.MongoClient.Database(adminDB).Aggregate(mongodService.Context, mongo.Pipeline{
		{{
			Key: "$backupCursorExtend", Value: bson.D{
				{Key: "backupId", Value: backupCursorMeta.ID},
				{Key: "timestamp", Value: backupCursorMeta.OplogEnd.TS},
			},
		}},
	})
}

func (mongodService *MongodService) FixReplset(rsConfig RsConfig) error {
	ctx := mongodService.Context
	localDatabase := mongodService.MongoClient.Database(localDB)

	if err := replaceData(ctx, localDatabase.Collection("replset.election"), true, nil); err != nil {
		return errors.Wrap(err, "unable to fix data in local.replset.election")
	}

	if rsConfig.Empty() {
		if err := replaceData(ctx, localDatabase.Collection("system.replset"), false, nil); err != nil {
			return errors.Wrap(err, "unable to fix data in local.system.replset")
		}
	} else {
		if err := updateRsConfig(ctx, localDatabase, rsConfig); err != nil {
			return err
		}
	}

	return nil
}

type minValidOpTime struct {
	TS bson.Timestamp `bson:"ts"`
	T  int64          `bson:"t"`
}

type minValidFix struct {
	id    bson.ObjectID
	begin minValidOpTime
	top   minValidOpTime
}

// Recovery can leave begin unchanged when the stable checkpoint is already at the oplog top.
func (mongodService *MongodService) minValidFixAfterRecovery() (*minValidFix, error) {
	ctx := mongodService.Context
	localDatabase := mongodService.MongoClient.Database(localDB)

	var marker struct {
		ID               bson.ObjectID   `bson:"_id"`
		Begin            *minValidOpTime `bson:"begin"`
		DoingInitialSync bool            `bson:"doingInitialSync"`
	}
	err := localDatabase.Collection("replset.minvalid").FindOne(ctx, bson.M{}).Decode(&marker)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrap(err, "unable to read local.replset.minvalid")
	}
	if marker.DoingInitialSync {
		return nil, errors.New("mongod skipped oplog recovery because initial sync is in progress")
	}
	if marker.Begin == nil {
		return nil, nil
	}

	var top minValidOpTime
	opts := options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}}).SetProjection(bson.M{"ts": 1, "t": 1})
	if err := localDatabase.Collection("oplog.rs").FindOne(ctx, bson.M{}, opts).Decode(&top); err != nil {
		return nil, errors.Wrap(err, "unable to read the last oplog entry after recovery")
	}
	if *marker.Begin == top {
		return nil, nil
	}
	if marker.Begin.TS.After(top.TS) || marker.Begin.T > top.T {
		return nil, errors.Errorf("local.replset.minvalid.begin %+v is ahead of the oplog top %+v", *marker.Begin, top)
	}
	return &minValidFix{id: marker.ID, begin: *marker.Begin, top: top}, nil
}

func (fix *minValidFix) apply(mongodService *MongodService) error {
	collection := mongodService.MongoClient.Database(localDB).Collection("replset.minvalid")
	result, err := collection.UpdateOne(mongodService.Context, bson.M{
		"_id":              fix.id,
		"begin.ts":         fix.begin.TS,
		"begin.t":          fix.begin.T,
		"doingInitialSync": bson.M{"$ne": true},
	}, bson.M{"$set": bson.M{"begin": fix.top}})
	if err != nil {
		return errors.Wrap(err, "unable to update local.replset.minvalid.begin")
	}
	if result.MatchedCount != 1 {
		return errors.New("local.replset.minvalid changed after oplog recovery")
	}
	tracelog.InfoLogger.Printf("Updated local.replset.minvalid.begin from %+v to %+v", fix.begin, fix.top)
	return nil
}

func (mongodService *MongodService) FixShardIdentity(shConfig ShConfig) error {
	ctx := mongodService.Context
	adminDatabase := mongodService.MongoClient.Database(adminDB)

	if shConfig.Empty() {
		_, err := adminDatabase.Collection("system.version").DeleteOne(ctx, bson.D{
			{Key: "_id", Value: "shardIdentity"},
		})
		if err != nil {
			return errors.Wrap(err, "unable to fix data in admin.system.version")
		}
	} else {
		val := adminDatabase.Collection("system.version").FindOne(ctx, bson.D{{Key: "_id", Value: "shardIdentity"}})
		if val.Err() != nil {
			tracelog.WarningLogger.Printf("Unable to find system.version in admin database. Skipping this step, assuming oplog replay will fix this")
		} else {
			var systemShConfig bson.M
			err := val.Decode(&systemShConfig)
			if err != nil {
				return errors.Wrap(err, "couldn't decode shard config")
			}

			systemShConfig["shardName"] = shConfig.ShardName
			systemShConfig["configsvrConnectionString"] = shConfig.MongoCfgConnectionString

			_, err = adminDatabase.Collection("system.version").
				UpdateOne(ctx,
					bson.D{{Key: "_id", Value: "shardIdentity"}},
					bson.D{{Key: "$set", Value: systemShConfig}})
			if err != nil {
				return errors.Wrap(err, "unable to update shardIdentity in system.version")
			}
			tracelog.InfoLogger.Printf("Successfully fixed admin.system.version document with proper shardIdentity")
		}
	}
	return nil
}

func (mongodService *MongodService) FixMongoCfg(mongocfgConfig MongoCfgConfig) error {
	if mongocfgConfig.Empty() {
		return nil
	}

	ctx := mongodService.Context
	configDatabase := mongodService.MongoClient.Database("config")

	_, err := configDatabase.Collection("mongos").DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "failed to drop config.mongos collection")
	}
	_, err = configDatabase.Collection("lockpings").DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "failed to drop config.lockpings collection")
	}
	return fixConfigShards(ctx, configDatabase.Collection("shards"), mongocfgConfig.Shards)
}

func fixConfigShards(ctx context.Context, shards *mongo.Collection, shardHosts map[string]string) error {
	shardNames := make([]string, 0, len(shardHosts))
	for shardName := range shardHosts {
		shardNames = append(shardNames, shardName)
	}

	_, err := shards.DeleteMany(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$nin", Value: shardNames}}}})
	if err != nil {
		return errors.Wrap(err, "failed to delete stale shards from config.shards collection")
	}

	for shardName, connStr := range shardHosts {
		res, err := shards.UpdateOne(ctx,
			bson.D{{Key: "_id", Value: shardName}},
			bson.D{
				{Key: "$set", Value: bson.D{{Key: "host", Value: connStr}}},
				{Key: "$unset", Value: bson.D{{Key: "replSetConfigVersion", Value: ""}}},
			})
		if err != nil {
			return errors.Wrap(err, fmt.Sprintf("unable to update shard info for name '%s'", shardName))
		}
		if res.MatchedCount > 0 {
			continue
		}
		tracelog.WarningLogger.Printf("Shard '%s' is missing in config.shards, inserting it with host only", shardName)
		_, err = shards.InsertOne(ctx, bson.D{{Key: "_id", Value: shardName}, {Key: "host", Value: connStr}})
		if err != nil {
			return errors.Wrap(err, fmt.Sprintf("unable to insert shard info for name '%s'", shardName))
		}
	}
	tracelog.InfoLogger.Printf("Successfully updated config.shards collection")

	return nil
}

func (mongodService *MongodService) CleanCacheAndSessions(shConfig ShConfig) error {
	ctx := mongodService.Context
	configDatabase := mongodService.MongoClient.Database("config")

	colls, err := configDatabase.ListCollectionNames(ctx, bson.D{{Key: "name", Value: bson.M{"$regex": `^cache\.`}}})
	if err != nil {
		return errors.Wrap(err, "failed to list config.cache.* collections")
	}
	for _, coll := range colls {
		_, err := configDatabase.Collection(coll).DeleteMany(ctx, bson.D{})
		if err != nil {
			return errors.Wrapf(err, "failed to drop %s collection", coll)
		}
	}

	const retry = 5
	for i := 0; i < retry; i++ {
		_, err = configDatabase.Collection("system.sessions").DeleteMany(ctx, bson.D{})
		if err == nil || !strings.Contains(err.Error(), "(BackgroundOperationInProgressForNamespace)") {
			break
		}
		tracelog.DebugLogger.Printf("drop config.system.sessions: BackgroundOperationInProgressForNamespace, retrying")
		time.Sleep(time.Second * time.Duration(i+1))
	}
	if err != nil {
		return errors.Wrap(err, "drop config.system.sessions")
	}
	return nil
}

func updateRsConfig(ctx context.Context, localDatabase *mongo.Database, rsConfig RsConfig) error {
	var systemRsConfig bson.M
	err := localDatabase.Collection("system.replset").FindOne(ctx, bson.D{}).Decode(&systemRsConfig)
	if err != nil {
		return errors.Wrap(err, "unable to read rs config from system.replset")
	}

	systemRsConfig["members"] = makeBsonRsMembers(rsConfig)

	if systemRsConfig["_id"] != rsConfig.RsName {
		systemRsConfig["_id"] = rsConfig.RsName
		_, err = localDatabase.Collection("system.replset").InsertOne(ctx, systemRsConfig)
		if err != nil {
			return errors.Wrap(err, "unable to insert updated rs config to system.replset")
		}
		deleteResult, err := localDatabase.Collection("system.replset").
			DeleteMany(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$ne", Value: rsConfig.RsName}}}})
		if err != nil {
			return errors.Wrap(err, "unable to delete other documents to system.replset")
		}
		tracelog.DebugLogger.Printf("Removed %d documents from system.replset", deleteResult.DeletedCount)
	} else {
		updateResult, err := localDatabase.Collection("system.replset").
			UpdateMany(ctx,
				bson.D{{Key: "_id", Value: systemRsConfig["_id"]}},
				bson.D{{Key: "$set", Value: systemRsConfig}})
		if err != nil {
			return errors.Wrap(err, "unable to update rs config in system.replset")
		}
		if updateResult.MatchedCount != 1 {
			return errors.Errorf("MatchedCount = %v during update rs config in system.replset",
				updateResult.MatchedCount)
		}
		tracelog.InfoLogger.Printf("Updated %d documents in system.replset", updateResult.MatchedCount)
	}

	return nil
}

func replaceData(ctx context.Context, collection *mongo.Collection, drop bool, insertData bson.M) error {
	findCursor, err := collection.Find(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, fmt.Sprintf("unable to find all from %v", collection.Name()))
	}
	data := bson.D{}
	for findCursor.Next(ctx) {
		err := findCursor.Decode(&data)
		if err != nil {
			return errors.Wrap(err, fmt.Sprintf("unable to decode item from %v", collection.Name()))
		}
		bytes, err := json.Marshal(data)
		if err != nil {
			return errors.Wrap(err, fmt.Sprintf("unable to marchal data from %v", collection.Name()))
		}
		tracelog.InfoLogger.Printf("[%v] %v", collection.Name(), string(bytes))
	}

	if drop {
		err = collection.Drop(ctx)
	} else {
		_, err = collection.DeleteMany(ctx, bson.D{})
	}
	if err != nil {
		return errors.Wrap(err, fmt.Sprintf("unable to drop data from %v", collection.Name()))
	}

	if insertData != nil {
		_, err = collection.InsertOne(ctx, insertData)
		if err != nil {
			return errors.Wrap(err, fmt.Sprintf("unable to insert data to %v", collection.Name()))
		}
	}

	return nil
}

func makeBsonRsMembers(rsConfig RsConfig) bson.A {
	bsonMembers := bson.A{}

	for i := 0; i != len(rsConfig.RsMembers); i++ {
		bsonMembers = append(bsonMembers, bson.M{"_id": rsConfig.RsMemberIDs[i], "host": rsConfig.RsMembers[i]})
	}

	return bsonMembers
}

func (mongodService *MongodService) Shutdown(ctx context.Context) error {
	err := mongodService.MongoClient.Database(adminDB).RunCommand(ctx,
		bson.D{{Key: "shutdown", Value: 1}},
	).Err()
	if err != nil && !mongo.IsNetworkError(err) {
		return errors.Wrap(err, "unable to shutdown mongod")
	}
	return nil
}

type BackupCursorOplogTS struct {
	TS bson.Timestamp `bson:"ts"`
	T  int64          `bson:"t"`
}

type BackupCursorMeta struct {
	ID                       bson.Binary         `bson:"backupId"`
	DBPath                   string              `bson:"dbpath"`
	OplogStart               BackupCursorOplogTS `bson:"oplogStart"`
	OplogEnd                 BackupCursorOplogTS `bson:"oplogEnd"`
	CheckpointTS             bson.Timestamp      `bson:"checkpointTimestamp"`
	DisableIncrementalBackup bool                `bson:"disableIncrementalBackup"`
	IncrementalBackup        bool                `bson:"incrementalBackup"`
	BlockSize                int64               `bson:"blockSize"`
}

type BackupCursorFile struct {
	FileName string `bson:"filename" json:"filename"`
	FileSize int64  `bson:"fileSize" json:"fileSize"`
}

type RestoreArgs struct {
	BackupName     string
	RestoreVersion string

	SkipBackupDownload bool
	SkipChecks         bool
	SkipMongoReconfig  bool

	Whitelist []string
	Blacklist []string
}

type RsConfig struct {
	RsName      string
	RsMembers   []string
	RsMemberIDs []int
}

type ReplyOplogConfig struct {
	Since models.Timestamp
	Until models.Timestamp

	IgnoreErrCodes map[string][]int32

	OplogAlwaysUpsert    *bool
	OplogApplicationMode *string

	HasPitr             bool
	Partial             bool
	WithCatchUpReconfig bool
	MinimalConfigPath   string

	Whitelist map[string]map[string]struct{}
	Blacklist map[string]map[string]struct{}

	FsyncInterval     time.Duration
	ApplyBatchSize    int
	MaxMongodRestarts int
}

type ShConfig struct {
	ShardName                string
	MongoCfgConnectionString string
}

type MongoCfgConfig struct {
	Shards map[string]string
}

func NewRsConfig(rsName string, rsMembers []string, rsMemberIDs []int) RsConfig {
	if len(rsMemberIDs) == 0 {
		rsMemberIDs = make([]int, len(rsMembers))
		for i := 0; i < len(rsMembers); i++ {
			rsMemberIDs[i] = i
		}
	}
	return RsConfig{
		RsName:      rsName,
		RsMembers:   rsMembers,
		RsMemberIDs: rsMemberIDs,
	}
}

func NewShConfig(shardName string, connectionString string) ShConfig {
	return ShConfig{
		ShardName:                shardName,
		MongoCfgConnectionString: connectionString,
	}
}

func NewReplyOplogConfig(
	ctx context.Context,
	sincePitrStr, untilPitrStr string, partial, withCatchUpReconfig bool, minimalConfigPath string,
) (ReplyOplogConfig, error) {
	var roConfig ReplyOplogConfig
	var err error
	roConfig.HasPitr = true
	roConfig.FsyncInterval, err = conf.GetDurationSettingDefault(conf.OplogReplayFsyncInterval, 10*time.Minute)
	if err != nil {
		return roConfig, err
	}
	if roConfig.FsyncInterval <= 0 {
		return roConfig, fmt.Errorf("%s must be positive", conf.OplogReplayFsyncInterval)
	}
	roConfig.ApplyBatchSize, err = getOplogReplayApplyBatchSize()
	if err != nil {
		return roConfig, err
	}
	roConfig.MaxMongodRestarts = 5
	if value, ok := conf.GetSetting(conf.OplogReplayMaxMongodRestarts); ok {
		roConfig.MaxMongodRestarts, err = strconv.Atoi(value)
		if err != nil || roConfig.MaxMongodRestarts < 0 {
			return roConfig, fmt.Errorf("%s must be a non-negative integer", conf.OplogReplayMaxMongodRestarts)
		}
	}

	// resolve archiving settings
	downloader, err := archive.NewStorageDownloader(ctx, archive.NewDefaultStorageSettings())
	if err != nil {
		return roConfig, err
	}
	roConfig.Since, err = processTimestamp(ctx, sincePitrStr, downloader)
	if err != nil {
		return roConfig, err
	}
	roConfig.Until, err = processTimestamp(ctx, untilPitrStr, downloader)
	if err != nil {
		return roConfig, err
	}
	if ignoreErrCodesStr, ok := conf.GetSetting(conf.OplogReplayIgnoreErrorCodes); ok {
		if err = json.Unmarshal([]byte(ignoreErrCodesStr), &roConfig.IgnoreErrCodes); err != nil {
			return roConfig, err
		}
	}

	oplogAlwaysUpsert, hasOplogAlwaysUpsert, err := conf.GetBoolSetting(conf.OplogReplayOplogAlwaysUpsert)
	if err != nil {
		return roConfig, err
	}
	if hasOplogAlwaysUpsert {
		roConfig.OplogAlwaysUpsert = &oplogAlwaysUpsert
	}

	if oplogApplicationMode, hasOplogApplicationMode := conf.GetSetting(
		conf.OplogReplayOplogApplicationMode); hasOplogApplicationMode {
		roConfig.OplogApplicationMode = &oplogApplicationMode
	}

	roConfig.Partial = partial
	roConfig.WithCatchUpReconfig = withCatchUpReconfig
	roConfig.MinimalConfigPath = minimalConfigPath

	return roConfig, err
}

func parseOplogReplayApplyBatchSize(value string) (int, error) {
	size, err := strconv.Atoi(value)
	if err != nil || size <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", conf.OplogReplayApplyBatchSize)
	}
	return size, nil
}

func getOplogReplayApplyBatchSize() (int, error) {
	value, ok := conf.GetSetting(conf.OplogReplayApplyBatchSize)
	if !ok {
		return stages.DefaultReplayApplyBatchSize, nil
	}
	return parseOplogReplayApplyBatchSize(value)
}

func processTimestamp(ctx context.Context, arg string, downloader *archive.StorageDownloader) (models.Timestamp, error) {
	switch arg {
	case internal.LatestString:
		return downloader.LastKnownArchiveTS(ctx)
	case LatestBackupString:
		lastBackupName, err := downloader.LastBackupName(ctx)
		if err != nil {
			return models.Timestamp{}, err
		}
		backupMeta, err := downloader.BackupMeta(ctx, lastBackupName)
		if err != nil {
			return models.Timestamp{}, err
		}
		return models.TimestampFromBson(backupMeta.MongoMeta.BackupLastTS), nil
	case LatestOnReplica:
		return models.Timestamp{}, nil
	default:
		return models.TimestampFromStr(arg)
	}
}

func NewMongoCfgConfig(shardConnectionStrings []string) (MongoCfgConfig, error) {
	res := MongoCfgConfig{
		Shards: make(map[string]string),
	}
	for _, shardConnStr := range shardConnectionStrings {
		shardName, _, found := strings.Cut(shardConnStr, "/")
		if !found {
			return res, fmt.Errorf("%s does not contain shard name separator '/'", shardConnStr)
		}
		res.Shards[shardName] = shardConnStr
	}
	return res, nil
}

func (rsConfig RsConfig) Empty() bool {
	return rsConfig.RsName == "" && len(rsConfig.RsMembers) == 0
}

func (shConfig ShConfig) Empty() bool {
	return shConfig.ShardName == ""
}

func (mongocfgConfig MongoCfgConfig) Empty() bool {
	return len(mongocfgConfig.Shards) == 0
}

func (rsConfig RsConfig) Validate() error {
	if rsConfig.RsName == "" && len(rsConfig.RsMembers) > 0 || rsConfig.RsName != "" && len(rsConfig.RsMembers) == 0 {
		return errors.Errorf("rsConfig should be all empty or full populated, but rsConfig = %+v", rsConfig)
	}
	if len(rsConfig.RsMembers) > len(rsConfig.RsMemberIDs) {
		return errors.Errorf("not all replica set members have corresponding ID")
	}
	if len(rsConfig.RsMembers) < len(rsConfig.RsMemberIDs) {
		return errors.Errorf("excessive number of replica set IDs")
	}
	return nil
}

func (shConfig ShConfig) Validate() error {
	if (shConfig.ShardName == "") != (shConfig.MongoCfgConnectionString == "") {
		return fmt.Errorf("got shard name %s, but mongocfg connection string is %s", shConfig.ShardName, shConfig.MongoCfgConnectionString)
	}
	return nil
}

func (args RestoreArgs) IsPartial() bool {
	return len(args.Whitelist)+len(args.Blacklist) > 0
}
