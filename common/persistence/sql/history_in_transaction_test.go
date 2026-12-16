package sql

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/primitives"
)

const testRangeID = 7

var errDuplicateNode = errors.New("duplicate entry")

// fakeHistoryDB replaces the driver because the shard contract depends on an error at one exact
// statement, which a real database cannot give on demand. Calls to other methods panic.
type fakeHistoryDB struct {
	sqlplugin.DB
	insertErr  error
	commitErr  error
	autocommit int
	tx         *fakeHistoryTx
	// expireAt names the statement where the caller's deadline passes; cancel ends the context there.
	expireAt string
	cancel   context.CancelFunc
}

func (d *fakeHistoryDB) expire(ctx context.Context, statement string) error {
	if d.expireAt == statement {
		d.cancel()
	}
	return ctx.Err()
}

type fakeHistoryTx struct {
	sqlplugin.Tx
	db         *fakeHistoryDB
	calls      []string
	committed  bool
	rolledBack bool
}

func (d *fakeHistoryDB) InsertIntoHistoryNode(context.Context, *sqlplugin.HistoryNodeRow) (sql.Result, error) {
	d.autocommit++
	return nil, d.insertErr
}

func (d *fakeHistoryDB) IsDupEntryError(err error) bool { return errors.Is(err, errDuplicateNode) }

func (d *fakeHistoryDB) BeginTx(ctx context.Context) (sqlplugin.Tx, error) {
	if err := d.expire(ctx, "begin"); err != nil {
		return nil, err
	}
	d.tx = &fakeHistoryTx{db: d}
	return d.tx, nil
}

func (t *fakeHistoryTx) ReadLockShards(ctx context.Context, _ sqlplugin.ShardsFilter) (int64, error) {
	t.calls = append(t.calls, "lock shard")
	return testRangeID, t.db.expire(ctx, "lock")
}

func (t *fakeHistoryTx) InsertIntoHistoryNode(ctx context.Context, _ *sqlplugin.HistoryNodeRow) (sql.Result, error) {
	t.calls = append(t.calls, "insert node")
	if t.db.insertErr != nil {
		return nil, t.db.insertErr
	}
	return driverResult(1), t.db.expire(ctx, "insert")
}

func (t *fakeHistoryTx) InsertIntoHistoryTree(context.Context, *sqlplugin.HistoryTreeRow) (sql.Result, error) {
	t.calls = append(t.calls, "insert tree")
	return driverResult(1), nil
}

type driverResult int64

func (r driverResult) LastInsertId() (int64, error) { return 0, nil }
func (r driverResult) RowsAffected() (int64, error) { return int64(r), nil }

func (t *fakeHistoryTx) Commit() error {
	t.committed = true
	return t.db.commitErr
}

func (t *fakeHistoryTx) Rollback() error {
	t.rolledBack = true
	return nil
}

func newTestExecutionStore(db *fakeHistoryDB, appendInTransaction bool) *sqlExecutionStore {
	return &sqlExecutionStore{
		SqlStore:                   NewSQLStore(db, log.NewNoopLogger(), serialization.NewSerializer()),
		HistoryBranchUtil:          p.NewHistoryBranchUtil(serialization.NewSerializer()),
		appendHistoryInTransaction: appendInTransaction,
	}
}

func existingBranchAppend() *p.InternalAppendHistoryNodesRequest {
	return &p.InternalAppendHistoryNodesRequest{
		BranchInfo: &persistencespb.HistoryBranch{
			TreeId:   primitives.NewUUID().String(),
			BranchId: primitives.NewUUID().String(),
		},
		Node: p.InternalHistoryNode{
			NodeID:        5,
			TransactionID: 11,
			Events:        &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte("events")},
		},
		ShardID: 1,
	}
}

func updateWithAppend(store *sqlExecutionStore, rangeID int64) error {
	return store.UpdateWorkflowExecution(context.Background(), &p.InternalUpdateWorkflowExecutionRequest{
		ShardID:                 1,
		RangeID:                 rangeID,
		UpdateWorkflowNewEvents: []*p.InternalAppendHistoryNodesRequest{existingBranchAppend()},
	})
}

// The in-transaction append must return the same error, and so the same shard decision, as the
// separate autocommit append. Only the transaction differs.
func TestAppendHistoryInTransactionKeepsErrorContract(t *testing.T) {
	for _, tc := range []struct {
		name              string
		insertErr         error
		wantErr           any
		possiblySucceeded bool
	}{
		{"deadline", context.DeadlineExceeded, &p.AppendHistoryTimeoutError{}, false},
		{"canceled", context.Canceled, &p.AppendHistoryTimeoutError{}, false},
		{"duplicate", errDuplicateNode, &p.ConditionFailedError{}, false},
		{"other", errors.New("connection reset"), &serviceerror.Unavailable{}, true},
	} {
		t.Run(tc.name+"/separate append", func(t *testing.T) {
			db := &fakeHistoryDB{insertErr: tc.insertErr}
			err := updateWithAppend(newTestExecutionStore(db, false), testRangeID)
			require.IsType(t, tc.wantErr, err)
			require.Equal(t, tc.possiblySucceeded, p.OperationPossiblySucceeded(err))
			require.Equal(t, 1, db.autocommit)
			require.Nil(t, db.tx)
		})
		t.Run(tc.name+"/in transaction", func(t *testing.T) {
			db := &fakeHistoryDB{insertErr: tc.insertErr}
			err := updateWithAppend(newTestExecutionStore(db, true), testRangeID)
			require.IsType(t, tc.wantErr, err)
			require.Equal(t, tc.possiblySucceeded, p.OperationPossiblySucceeded(err))
			require.Zero(t, db.autocommit)
			require.Equal(t, []string{"insert node"}, db.tx.calls)
			require.True(t, db.tx.rolledBack)
			require.False(t, db.tx.committed)
		})
	}
}

// A slow node insert must not hold the shard read lock, which UpdateShard waits on. The separate
// append also runs before the shard check, and its transaction still takes the shard lock first.
func TestAppendHistoryInTransactionInsertsBeforeShardLock(t *testing.T) {
	for _, tc := range []struct {
		appendInTransaction bool
		wantAutocommit      int
		wantCalls           []string
	}{
		{true, 0, []string{"insert node", "lock shard", "mutable state"}},
		{false, 1, []string{"lock shard", "mutable state"}},
	} {
		db := &fakeHistoryDB{}
		store := newTestExecutionStore(db, tc.appendInTransaction)
		nodeRows, err := store.appendHistoryNodesBeforeTx(context.Background(),
			[]*p.InternalAppendHistoryNodesRequest{existingBranchAppend()})
		require.NoError(t, err)
		err = store.txExecuteShardLockedWithHistory(context.Background(), "Update", 1, testRangeID, nodeRows,
			func(tx sqlplugin.Tx) error {
				db.tx.calls = append(db.tx.calls, "mutable state")
				return nil
			})
		require.NoError(t, err)
		require.Equal(t, tc.wantAutocommit, db.autocommit)
		require.Equal(t, tc.wantCalls, db.tx.calls)
		require.True(t, db.tx.committed)
	}
}

func TestAppendHistoryInTransactionShardOwnershipLost(t *testing.T) {
	db := &fakeHistoryDB{}
	err := updateWithAppend(newTestExecutionStore(db, true), testRangeID+1)
	require.IsType(t, &p.ShardOwnershipLostError{}, err)
	require.Zero(t, db.autocommit)
	require.Equal(t, []string{"insert node", "lock shard"}, db.tx.calls)
	require.True(t, db.tx.rolledBack)
	require.False(t, db.tx.committed)
}

func TestAppendHistoryInTransactionCommitsWithMutableState(t *testing.T) {
	for _, tc := range []struct {
		name      string
		commitErr error
	}{
		{"commit", nil},
		{"commit fails", errors.New("commit lost")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &fakeHistoryDB{commitErr: tc.commitErr}
			store := newTestExecutionStore(db, true)
			nodeRows, err := store.appendHistoryNodesBeforeTx(context.Background(),
				[]*p.InternalAppendHistoryNodesRequest{existingBranchAppend()})
			require.NoError(t, err)
			err = store.txExecuteShardLockedWithHistory(context.Background(), "Update", 1, testRangeID, nodeRows,
				func(tx sqlplugin.Tx) error {
					db.tx.calls = append(db.tx.calls, "mutable state")
					return nil
				})
			require.Zero(t, db.autocommit)
			require.Equal(t, []string{"insert node", "lock shard", "mutable state"}, db.tx.calls)
			require.True(t, db.tx.committed)
			if tc.commitErr == nil {
				require.NoError(t, err)
				return
			}
			// An unknown commit outcome still makes the shard reload, as for the mutable state today.
			require.IsType(t, &serviceerror.Unavailable{}, err)
			require.True(t, p.OperationPossiblySucceeded(err))
		})
	}
}

func TestAppendHistoryInTransactionNewBranchKeepsOwnTransaction(t *testing.T) {
	db := &fakeHistoryDB{}
	req := existingBranchAppend()
	req.IsNewBranch = true
	req.TreeInfo = &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte("tree")}
	nodeRows, err := newTestExecutionStore(db, true).appendHistoryNodesBeforeTx(context.Background(),
		[]*p.InternalAppendHistoryNodesRequest{req})
	require.NoError(t, err)
	require.Empty(t, nodeRows)
	require.Equal(t, []string{"insert node", "insert tree"}, db.tx.calls)
	require.True(t, db.tx.committed)
}

// A deadline at or before the node insert hits the separate append, which retries without a
// shard reload. A deadline after the insert hits the mutable-state transaction, which reloads.
func TestAppendHistoryInTransactionDeadlineKeepsAppendPosition(t *testing.T) {
	mutableState := func(ctx context.Context, db *fakeHistoryDB) func(sqlplugin.Tx) error {
		return func(sqlplugin.Tx) error { return db.expire(ctx, "mutable state") }
	}
	for _, tc := range []struct {
		expireAt     string
		afterInserts bool
	}{
		{"begin", false},
		{"insert", false},
		{"lock", true},
		{"mutable state", true},
	} {
		t.Run(tc.expireAt, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			db := &fakeHistoryDB{expireAt: tc.expireAt, cancel: cancel}
			store := newTestExecutionStore(db, true)
			nodeRows, err := store.appendHistoryNodesBeforeTx(ctx,
				[]*p.InternalAppendHistoryNodesRequest{existingBranchAppend()})
			require.NoError(t, err)
			err = store.txExecuteShardLockedWithHistory(ctx, "Update", 1, testRangeID, nodeRows, mutableState(ctx, db))
			if tc.afterInserts {
				baseCtx, baseCancel := context.WithCancel(context.Background())
				defer baseCancel()
				baseDB := &fakeHistoryDB{expireAt: tc.expireAt, cancel: baseCancel}
				want := newTestExecutionStore(baseDB, false).txExecuteShardLocked(baseCtx, "Update", 1, testRangeID,
					mutableState(baseCtx, baseDB))
				require.Error(t, want)
				require.IsType(t, want, err)
				require.True(t, p.OperationPossiblySucceeded(err))
			} else {
				require.IsType(t, &p.AppendHistoryTimeoutError{}, err)
				require.False(t, p.OperationPossiblySucceeded(err))
			}
			require.Zero(t, db.autocommit)
			if db.tx != nil {
				require.False(t, db.tx.committed)
			}
		})
	}
}
