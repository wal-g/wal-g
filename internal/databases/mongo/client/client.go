package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/mongodb/mongo-tools/common/db"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal/databases/mongo/models"
	"github.com/wal-g/wal-g/utility"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	_ = []MongoDriver{&MongoClient{}}
	_ = []OplogCursor{&MongoOplogCursor{}}
	_ = []OplogCursor{&MongoOplogCursor{}, &BsonCursor{}}
)

const (
	driverAppName       = "wal-g-mongo"
	oplogDatabaseName   = "local"
	oplogCollectionName = "oplog.rs"
)

type OplogAppMode string

const (
	OplogAppModeInitSync   OplogAppMode = "InitialSync"
	OplogAppModeRecovering OplogAppMode = "Recovering"
	OplogAppModeSecondary  OplogAppMode = "Secondary"
)

var (
	OplogAppModes = map[OplogAppMode]struct{}{
		OplogAppModeInitSync:   {},
		OplogAppModeRecovering: {},
		OplogAppModeSecondary:  {},
	}
)

// CmdResponse is used to unmarshal mongodb cmd responses
type CmdResponse struct {
	Ok     int    `bson:"ok"`
	ErrMsg string `bson:"errmsg, omitempty"`
}

// Optime ...
type OpTime struct {
	TS   bson.Timestamp `bson:"ts" json:"ts"`
	Term int64          `bson:"t" json:"t"`
}

// IsMasterLastWrite ...
type IsMasterLastWrite struct {
	OpTime         OpTime `bson:"opTime"`
	MajorityOpTime OpTime `bson:"majorityOpTime"`
}

// IsMaster is used to unmarshal results of IsMaster command
type IsMaster struct {
	IsMaster  bool              `bson:"ismaster"`
	LastWrite IsMasterLastWrite `bson:"lastWrite"`
}

// MongoDriver defines methods to work with mongodb.
//
//go:generate mockery --name MongoDriver
type MongoDriver interface {
	CreateIndexes(ctx context.Context, dbName, collName string, indexes []IndexDocument) error
	DropIndexes(ctx context.Context, dbName string, rawCommand bson.D) error
	EnsureIsMaster(ctx context.Context) error
	IsMaster(ctx context.Context) (models.IsMaster, error)
	LastWriteTS(ctx context.Context) (lastTS, lastMajTS models.Timestamp, err error)
	TailOplogFrom(ctx context.Context, from models.Timestamp) (OplogCursor, error)
	ApplyOp(ctx context.Context, op *db.Oplog) error
	ApplyOps(ctx context.Context, ops []*db.Oplog) error
	Fsync(ctx context.Context) error
	Close(ctx context.Context, shutdown bool) error
	ChangeOplogLastTimestamp(ctx context.Context, opTime models.OpTime) error
	LastOplogTS(ctx context.Context) (lastTS models.Timestamp, err error)
	CatchUpStartTS(ctx context.Context) (models.Timestamp, error)
}

// OplogCursor defines methods to work with mongodb cursor.
//
//go:generate mockery --name OplogCursor
type OplogCursor interface {
	Close(ctx context.Context) error
	Data() []byte
	Err() error
	Next(context.Context) bool
	Push([]byte) error
}

// MongoOplogCursor implements OplogCursor.
type MongoOplogCursor struct {
	*mongo.Cursor
	pushed []byte
}

// NewMongoOplogCursor builds MongoOplogCursor.
func NewMongoOplogCursor(c *mongo.Cursor) *MongoOplogCursor {
	return &MongoOplogCursor{c, nil}
}

// Data returns current cursor document
func (m *MongoOplogCursor) Data() []byte {
	return m.Current
}

// Push returns document back to cursor
func (m *MongoOplogCursor) Push(data []byte) error {
	if m.pushed != nil {
		return fmt.Errorf("cursor already has one unread pushed document")
	}
	m.pushed = data
	return nil
}

// Next fills Current by next document, returns true if there were no errors and the cursor has not been exhausted.
func (m *MongoOplogCursor) Next(ctx context.Context) bool {
	if m.pushed != nil {
		m.Current = m.pushed
		m.pushed = nil
		return true
	}
	return m.Cursor.Next(ctx)
}

// ApplyOplog is used to replay oplog entry.
type ApplyOplog struct {
	Operation  string       `bson:"op"`
	Namespace  string       `bson:"ns"`
	Object     bson.D       `bson:"o"`
	Query      bson.D       `bson:"o2,omitempty"`
	UI         *bson.Binary `bson:"ui,omitempty"`
	LSID       bson.Raw     `bson:"lsid,omitempty"`
	TxnNumber  *int64       `bson:"txnNumber,omitempty"`
	PrevOpTime bson.Raw     `bson:"prevOpTime,omitempty"`
}

type applyOpsResponse struct {
	Ok      int    `bson:"ok"`
	ErrMsg  string `bson:"errmsg"`
	Applied int    `bson:"applied"`
	Results []bool `bson:"results"`
}

func (r applyOpsResponse) check(expected int) error {
	if r.Ok != 1 {
		return fmt.Errorf("applyOps command failed: %s", r.ErrMsg)
	}
	if r.Applied != expected || len(r.Results) != expected {
		return fmt.Errorf("applyOps applied %d of %d entries and returned %d results", r.Applied, expected, len(r.Results))
	}
	for i, applied := range r.Results {
		if !applied {
			return fmt.Errorf("applyOps failed at entry %d of %d", i+1, expected)
		}
	}
	return nil
}

// MongoClient implements MongoDriver
type MongoClient struct {
	c           *mongo.Client
	applyOpsCmd bson.D
}

// Options defines mongo client options
type Options struct {
	OplogApplicationMode *OplogAppMode
	OplogAlwaysUpsert    *bool
}

type Option func(*Options)

// OplogApplicationMode sets applyOps argument oplogApplicationMode
func OplogApplicationMode(mode OplogAppMode) Option {
	return func(args *Options) {
		args.OplogApplicationMode = &mode
	}
}

// OplogAlwaysUpsert sets applyOps argument alwaysUpsert
func OplogAlwaysUpsert(alwaysUpsert bool) Option {
	return func(args *Options) {
		args.OplogAlwaysUpsert = &alwaysUpsert
	}
}

// NewMongoClient builds MongoClient
func NewMongoClient(ctx context.Context, uri string, setters ...Option) (*MongoClient, error) {
	// Default Options
	args := &Options{}
	for _, setter := range setters {
		setter(args)
	}

	applyOpsCmd := bson.D{
		{Key: "applyOps"},
	}
	if args.OplogApplicationMode != nil {
		oplogApplicationMode := *args.OplogApplicationMode
		if _, ok := OplogAppModes[oplogApplicationMode]; !ok {
			return nil, fmt.Errorf("unsupported oplogApplicationMode: %s", oplogApplicationMode)
		}
		applyOpsCmd = append(applyOpsCmd, bson.E{Key: "oplogApplicationMode", Value: oplogApplicationMode})
	}
	if args.OplogAlwaysUpsert != nil {
		applyOpsCmd = append(applyOpsCmd, bson.E{Key: "alwaysUpsert", Value: *args.OplogAlwaysUpsert})
	}

	client, err := mongo.Connect(
		options.Client().ApplyURI(uri).
			SetAppName(driverAppName).
			SetDirect(true).
			SetRetryReads(false))
	if err != nil {
		return nil, err
	}

	return &MongoClient{
		c:           client,
		applyOpsCmd: applyOpsCmd,
	}, client.Ping(ctx, nil)
}

// IndexDocument holds information about a collection's index.
type IndexDocument struct {
	Options bson.M `bson:",inline"`
	Key     bson.D `bson:"key"`
}

func (mc *MongoClient) CreateIndexes(ctx context.Context, dbName, collName string, indexes []IndexDocument) error {
	rawCommand := bson.D{
		{Key: "createIndexes", Value: collName},
		{Key: "indexes", Value: indexes},
	}

	if err := mc.c.Database(dbName).RunCommand(ctx, rawCommand).Err(); err != nil {
		return fmt.Errorf("createIndexes command %q failed: %w", rawCommand, err)
	}

	return nil
}

func (mc *MongoClient) DropIndexes(ctx context.Context, dbName string, rawCommand bson.D) error {
	if err := mc.c.Database(dbName).RunCommand(ctx, rawCommand).Err(); err != nil {
		mongoErr, isMongoErr := errors.AsType[mongo.CommandError](err)

		if isMongoErr && mongoErr.Name == "BackgroundOperationInProgressForNamespace" {
			// In Mongo versions Prior to 5.2, an attempt to drop an index during an in-progress build of another index
			// on the same collection results in an error:
			// https://www.mongodb.com/docs/manual/reference/command/dropIndexes/#behavior

			// We just ignore these error and continue a replay
			tracelog.WarningLogger.Printf("Unable to drop index, skipped. Error is: %+v\n", err)
			return nil
		}

		return fmt.Errorf("dropIndexes command %q failed: %w", rawCommand, err)
	}

	return nil
}

func (mc *MongoClient) EnsureIsMaster(ctx context.Context) error {
	im, err := mc.IsMaster(ctx)
	if err != nil {
		return err
	}

	if !im.IsMaster {
		return fmt.Errorf("current node is not a primary")
	}
	return nil
}

func (mc *MongoClient) IsMaster(ctx context.Context) (models.IsMaster, error) {
	im := IsMaster{}
	err := mc.c.Database("test").RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}}).Decode(&im)
	if err != nil {
		return models.IsMaster{}, fmt.Errorf("isMaster command failed: %w", err)
	}

	return models.IsMaster{
		IsMaster: im.IsMaster,
		LastWrite: models.IsMasterLastWrite{
			OpTime: models.OpTime{
				TS: models.TimestampFromBson(im.LastWrite.OpTime.TS),
			},
			MajorityOpTime: models.OpTime{
				TS: models.TimestampFromBson(im.LastWrite.MajorityOpTime.TS),
			},
		},
	}, nil
}

// LastWriteTS fetches timestamps with last write
func (mc *MongoClient) LastWriteTS(ctx context.Context) (lastTS, lastMajTS models.Timestamp, err error) {
	im, err := mc.IsMaster(ctx)
	if err != nil {
		return models.Timestamp{}, models.Timestamp{}, fmt.Errorf("isMaster command failed: %+v", err)
	}
	return im.LastWrite.OpTime.TS, im.LastWrite.MajorityOpTime.TS, nil
}

// LastOplogTS returns timestamp of last oplog entry
func (mc *MongoClient) LastOplogTS(ctx context.Context) (lastTS models.Timestamp, err error) {
	var op db.Oplog
	oplogCol, err := mc.getOplogCollection(ctx)
	if err != nil {
		return models.Timestamp{}, err
	}
	opts := options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})
	if err = oplogCol.FindOne(ctx, bson.D{}, opts).Decode(&op); err != nil {
		return models.Timestamp{}, err
	}
	return models.TimestampFromBson(op.Timestamp), nil
}

// CatchUpStartTS returns the last point known to be applied to the data files.
func (mc *MongoClient) CatchUpStartTS(ctx context.Context) (models.Timestamp, error) {
	lastOplogTS, err := mc.LastOplogTS(ctx)
	if err != nil {
		return models.Timestamp{}, err
	}

	var minValid struct {
		AppliedThrough *struct {
			TS bson.Timestamp `bson:"ts"`
		} `bson:"appliedThrough"`
	}
	err = mc.c.Database(oplogDatabaseName).
		Collection("replset.minvalid").
		FindOne(ctx, bson.M{}).
		Decode(&minValid)
	if err != nil {
		return models.Timestamp{}, fmt.Errorf("failed to get appliedThrough: %w", err)
	}
	if minValid.AppliedThrough == nil || minValid.AppliedThrough.TS == (bson.Timestamp{}) {
		return lastOplogTS, nil
	}

	appliedThroughTS := models.TimestampFromBson(minValid.AppliedThrough.TS)
	if models.LessTS(lastOplogTS, appliedThroughTS) {
		return models.Timestamp{}, fmt.Errorf(
			"appliedThrough %s is ahead of the last oplog entry %s",
			appliedThroughTS.String(), lastOplogTS.String())
	}
	return appliedThroughTS, nil
}

// Close disconnects from mongodb
//
// If shutdown specified, gracefully shutdowns MongoDB before close
func (mc *MongoClient) Close(ctx context.Context, shutdown bool) error {
	if shutdown {
		err := mc.Shutdown(ctx)
		if err != nil {
			return err
		}
	}

	err := mc.c.Disconnect(ctx)
	if err != nil && shutdown {
		tracelog.ErrorLogger.Printf("Disconnect after shutdown ended with error: %v", err)
		return nil
	}
	return err
}

// TailOplogFrom gives OplogCursor to tail oplog from
func (mc *MongoClient) TailOplogFrom(ctx context.Context, from models.Timestamp) (OplogCursor, error) {
	coll, err := mc.getOplogCollection(ctx)
	if err != nil {
		return nil, err
	}

	bsonTS := models.BsonTimestampFromOplogTS(from)
	filter := bson.M{"ts": bson.M{"$gte": bsonTS}}
	cur, err := coll.Find(ctx, filter, options.Find().SetCursorType(options.TailableAwait))

	if err == nil && cur.ID() == 0 {
		err = fmt.Errorf("dead cursor from oplog find")
	}
	if err != nil {
		return nil, fmt.Errorf("oplog lookup failed: %w", err)
	}

	return NewMongoOplogCursor(cur), nil
}

func (mc *MongoClient) getOplogCollection(ctx context.Context) (*mongo.Collection, error) {
	odb := mc.c.Database(oplogDatabaseName)
	colls, err := odb.ListCollectionNames(ctx, bson.M{"name": oplogCollectionName})
	if err != nil {
		return nil, fmt.Errorf("can not list collections in 'local' database: %w", err)
	}
	if len(colls) != 1 {
		return nil, fmt.Errorf("collection '%s' was not found in database '%s'",
			oplogCollectionName, oplogDatabaseName)
	}

	return odb.Collection(oplogCollectionName), nil
}

// ApplyOp calls applyOps and checks its response.
func (mc *MongoClient) ApplyOp(ctx context.Context, dbop *db.Oplog) error {
	return mc.ApplyOps(ctx, []*db.Oplog{dbop})
}

func (mc *MongoClient) ApplyOps(ctx context.Context, dbops []*db.Oplog) error {
	// mongod complains if 'ts' or 'history' are passed to applyOps
	if len(dbops) == 0 {
		return fmt.Errorf("MongoClient:ApplyOps: no oplog entries")
	}
	ops := make([]ApplyOplog, 0, len(dbops))
	expected := 0
	for _, dbop := range dbops {
		if dbop == nil {
			return fmt.Errorf("MongoClient:ApplyOps: dbop is nil")
		}
		ops = append(ops, ApplyOplog{
			Operation:  dbop.Operation,
			Namespace:  dbop.Namespace,
			Object:     dbop.Object,
			Query:      dbop.Query,
			UI:         dbop.UI,
			LSID:       dbop.LSID,
			TxnNumber:  dbop.TxnNumber,
			PrevOpTime: dbop.PrevOpTime,
		})
		if dbop.Operation != "n" {
			expected++
		}
	}

	cmd := slices.Clone(mc.applyOpsCmd)
	cmd[0] = bson.E{Key: "applyOps", Value: ops}
	apply := mc.c.Database("admin").RunCommand(ctx, cmd)
	if err := apply.Err(); err != nil {
		return err
	}
	resp := applyOpsResponse{}
	if err := apply.Decode(&resp); err != nil {
		return fmt.Errorf("can not decode applyOps response for %d entries: %w", len(dbops), err)
	}
	return resp.check(expected)
}

// BsonCursor implements OplogCursor with source io.reader
type BsonCursor struct {
	r      io.Reader
	raw    []byte
	pushed []byte
	err    error
}

// NewBsonCursor builds BsonCursor.
func NewBsonCursor(r io.Reader) *BsonCursor {
	return &BsonCursor{r: r}
}

// Close closes this cursor.
func (b *BsonCursor) Close(ctx context.Context) error {
	b.raw = nil
	return nil
}

// Data returns current cursor document.
func (b *BsonCursor) Data() []byte {
	return b.raw
}

// Err returns the last error.
func (b *BsonCursor) Err() error {
	return b.err
}

// Next gets the next document for this cursor, returns true if there were no errors.
func (b *BsonCursor) Next(ctx context.Context) bool {
	if b.err != nil {
		return false
	}
	if b.pushed != nil {
		b.raw = b.pushed
		b.pushed = nil
		return true
	}

	b.raw, b.err = bson.ReadDocument(b.r)
	return b.err == nil
}

// Push returns document back to cursor
func (b *BsonCursor) Push(data []byte) error {
	if b.pushed != nil {
		return fmt.Errorf("cursor already has one unread pushed document")
	}
	b.pushed = data
	return nil
}

// WaitForBecomePrimary waits until mongo client connection node becomes primary
func WaitForBecomePrimary(ctx context.Context, mc *MongoClient, checkTimeout time.Duration) error {
	reconnect := time.NewTimer(checkTimeout)
	for {
		select {
		case <-reconnect.C:
			err := mc.EnsureIsMaster(ctx)
			if err == nil {
				return nil
			}
			tracelog.InfoLogger.Printf("Waiting: %v", err)
			utility.ResetTimer(reconnect, checkTimeout)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ChangeOplogLastTimestamp do some actions to change system lastOpTimeFetchedTimestamp
//
// 1) Manually inserts noop operation with "ts" timestamp
//
// 2) Change timestamp value of "replset.minvalid" collection's document
//
// 3) Change timestamp of "replset.oplogTruncateAfterPoint" collection's document
func (mc *MongoClient) ChangeOplogLastTimestamp(ctx context.Context, opTime models.OpTime) error {
	if err := mc.addNoopToOplog(ctx, opTime); err != nil {
		return err
	}

	if err := mc.changeMinValueTimestamp(ctx, opTime); err != nil {
		return err
	}

	if err := mc.changeOplogTruncateAfterPointTimestamp(ctx); err != nil {
		return err
	}

	return mc.Fsync(ctx)
}

func (mc *MongoClient) changeMinValueTimestamp(ctx context.Context, opTime models.OpTime) error {
	minValidCol := mc.c.Database(oplogDatabaseName).Collection("replset.minvalid")
	type opTimeDoc struct {
		TS bson.Timestamp `bson:"ts"`
		T  int64          `bson:"t"`
	}
	var minValue = struct {
		ID             bson.ObjectID  `bson:"_id,omitempty"`
		TS             bson.Timestamp `bson:"ts"`
		T              int64          `bson:"t"`
		Begin          *opTimeDoc     `bson:"begin"`
		AppliedThrough *opTimeDoc     `bson:"appliedThrough"`
	}{}

	if err := minValidCol.FindOne(ctx, bson.M{}).Decode(&minValue); err != nil {
		return err
	}
	// the data files contain everything up to opTime after the replay, so the
	// recovery start point must not stay behind it; only fields already present
	// in the document are updated, mongod versions differ in which ones they use
	newOpTime := opTimeDoc{
		TS: models.BsonTimestampFromOplogTS(opTime.TS),
		T:  opTime.Term,
	}
	set := bson.M{
		"ts": newOpTime.TS,
		"t":  newOpTime.T,
	}
	if minValue.Begin != nil {
		set["begin"] = newOpTime
	}
	if minValue.AppliedThrough != nil {
		set["appliedThrough"] = newOpTime
	}
	result, err := minValidCol.UpdateOne(ctx, bson.M{"_id": minValue.ID}, bson.M{
		"$set": set,
	})

	if result.ModifiedCount == 0 && result.MatchedCount > 0 {
		return err
	} else if result.ModifiedCount == 0 {
		return fmt.Errorf("need to debug I guess")
	}

	return err
}

func (mc *MongoClient) changeOplogTruncateAfterPointTimestamp(ctx context.Context) error {
	otapCol := mc.c.Database(oplogDatabaseName).Collection("replset.oplogTruncateAfterPoint")
	var otap = struct {
		ID string         `bson:"_id,omitempty"`
		TS bson.Timestamp `bson:"oplogTruncateAfterPoint"`
	}{}

	if err := otapCol.FindOne(ctx, bson.M{}).Decode(&otap); err != nil {
		return err
	}
	result, err := otapCol.UpdateOne(ctx, bson.M{"_id": otap.ID}, bson.M{
		"$set": bson.M{
			"oplogTruncateAfterPoint": bson.Timestamp{},
		},
	})

	if result.ModifiedCount == 0 && result.MatchedCount > 0 {
		return err
	} else if result.ModifiedCount == 0 {
		return fmt.Errorf("need to debug I guess")
	}
	return err
}

func (mc *MongoClient) addNoopToOplog(ctx context.Context, opTime models.OpTime) error {
	oplogCollection, err := mc.getOplogCollection(ctx)
	if err != nil {
		return err
	}

	opts := options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})
	var lastEntry bson.M
	err = oplogCollection.FindOne(ctx, bson.D{}, opts).Decode(&lastEntry)
	if err != nil {
		return fmt.Errorf("failed to get last oplog entry: %w", err)
	}
	noopEntry := bson.D{
		{Key: "ts", Value: models.BsonTimestampFromOplogTS(opTime.TS)},
		{Key: "t", Value: opTime.Term},
		{Key: "v", Value: 2},
		{Key: "op", Value: "n"},
		{Key: "ns", Value: ""},
		{Key: "wall", Value: bson.NewDateTimeFromTime(time.Now())},
		{Key: "o", Value: bson.D{
			{Key: "msg", Value: "manually inserted oplog position"},
		}},
	}

	_, err = oplogCollection.InsertOne(ctx, noopEntry)

	return err
}

func (mc *MongoClient) Fsync(ctx context.Context) error {
	res := mc.c.Database("admin").RunCommand(ctx, bson.D{
		{Key: "fsync", Value: 1},
		{Key: "lock", Value: false},
	})

	return res.Err()
}

func (mc *MongoClient) Shutdown(ctx context.Context) error {
	res := mc.c.Database("admin").RunCommand(ctx, bson.D{{Key: "shutdown", Value: 1}})

	if err := res.Err(); err != nil && !mongo.IsNetworkError(res.Err()) {
		return err
	}
	return nil
}
