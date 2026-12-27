package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/history/tasks"
)

type currentExecutionsTx struct {
	sqlplugin.Tx
	current *sqlplugin.CurrentExecutionsRow
	updates int
}

func (t *currentExecutionsTx) LockCurrentExecutions(
	_ context.Context,
	_ sqlplugin.CurrentExecutionsFilter,
) (*sqlplugin.CurrentExecutionsRow, error) {
	return t.current, nil
}

func (t *currentExecutionsTx) UpdateCurrentExecutions(
	_ context.Context,
	_ *sqlplugin.CurrentExecutionsRow,
) (sql.Result, error) {
	t.updates++
	return driver.RowsAffected(1), nil
}

func TestCurrentExecutionsEqual(t *testing.T) {
	startTime := time.Unix(123, 456789123).UTC()
	row := sqlplugin.CurrentExecutionsRow{
		ShardID:          1,
		NamespaceID:      primitives.NewUUID(),
		WorkflowID:       "workflow-id",
		RunID:            primitives.NewUUID(),
		ArchetypeID:      chasm.WorkflowArchetypeID,
		CreateRequestID:  "request-id",
		StartTime:        &startTime,
		LastWriteVersion: 2,
		State:            enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		Data:             []byte("data"),
		DataEncoding:     "proto3",
	}
	// TestCurrentExecutionsEqualCoversEveryField already proves every field is observed by the
	// comparison; these cases cover what a generic per-field mutation can't: value equality
	// (not identity) for the byte-slice fields, and the microsecond-precision boundary and nil
	// transition specific to StartTime.
	t.Run("value equality, not identity", func(t *testing.T) {
		equal := row
		equal.NamespaceID = append(primitives.UUID(nil), row.NamespaceID...)
		equal.RunID = append(primitives.UUID(nil), row.RunID...)
		equal.Data = append([]byte(nil), row.Data...)
		equalStartTime := time.Unix(123, 456789999).UTC() // same microsecond, different nanos
		equal.StartTime = &equalStartTime

		require.True(t, currentExecutionsEqual(&row, &equal))
	})

	t.Run("start time change at microsecond precision is detected", func(t *testing.T) {
		changed := row
		value := row.StartTime.Add(time.Microsecond)
		changed.StartTime = &value
		require.False(t, currentExecutionsEqual(&row, &changed))
	})

	t.Run("missing start time", func(t *testing.T) {
		changed := row
		changed.StartTime = nil
		require.False(t, currentExecutionsEqual(&row, &changed))
	})
}

// mutateFieldForCoverage changes field to a different value based on its kind, generically enough
// to cover any field currentExecutionsEqual's field list might grow. Extend this switch, don't
// special-case the field, if a future field kind isn't handled.
func mutateFieldForCoverage(t *testing.T, field reflect.Value) {
	t.Helper()
	switch field.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		field.SetInt(field.Int() + 1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		field.SetUint(field.Uint() + 1)
	case reflect.String:
		field.SetString(field.String() + "-other")
	case reflect.Bool:
		field.SetBool(!field.Bool())
	case reflect.Slice:
		if field.Type().Elem().Kind() != reflect.Uint8 {
			t.Fatalf("mutateFieldForCoverage: add support for slice element kind %s", field.Type().Elem().Kind())
		}
		mutated := append(append([]byte(nil), field.Bytes()...), 0xFF)
		field.Set(reflect.ValueOf(mutated).Convert(field.Type()))
	case reflect.Pointer:
		if field.Type().Elem() != reflect.TypeFor[time.Time]() {
			t.Fatalf("mutateFieldForCoverage: add support for pointer element type %s", field.Type().Elem())
		}
		next := time.Now()
		if !field.IsNil() {
			// currentExecutionsEqual truncates start time to microseconds, so a smaller delta
			// would make this a false positive rather than a real coverage gap.
			next = field.Interface().(*time.Time).Add(time.Second)
		}
		field.Set(reflect.ValueOf(&next))
	default:
		t.Fatalf("mutateFieldForCoverage: add support for field kind %s", field.Kind())
	}
}

// TestCurrentExecutionsEqualCoversEveryField is a tripwire for CurrentExecutionsRow growing a
// field that currentExecutionsEqual forgets to compare: it mutates each field in turn via
// reflection and requires the comparison to notice, so a new field fails this test by default
// instead of silently making assertRunIDAndUpdateCurrentExecution skip a real change.
func TestCurrentExecutionsEqualCoversEveryField(t *testing.T) {
	startTime := time.Unix(123, 456789123).UTC()
	base := sqlplugin.CurrentExecutionsRow{
		ShardID:          1,
		NamespaceID:      primitives.NewUUID(),
		WorkflowID:       "workflow-id",
		RunID:            primitives.NewUUID(),
		ArchetypeID:      chasm.WorkflowArchetypeID,
		CreateRequestID:  "request-id",
		StartTime:        &startTime,
		LastWriteVersion: 2,
		State:            enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		Data:             []byte("data"),
		DataEncoding:     "proto3",
	}

	typ := reflect.TypeOf(base)
	for i := 0; i < typ.NumField(); i++ {
		fieldName := typ.Field(i).Name
		t.Run(fieldName, func(t *testing.T) {
			mutated := base
			mutateFieldForCoverage(t, reflect.ValueOf(&mutated).Elem().Field(i))
			require.False(t, currentExecutionsEqual(&base, &mutated),
				"currentExecutionsEqual did not notice a change to CurrentExecutionsRow.%s; add it to the comparison",
				fieldName)
		})
	}
}

func TestAssertRunIDAndUpdateCurrentExecutionSkipsUnchangedRow(t *testing.T) {
	startTime := time.Unix(123, 456789123).UTC()
	current := sqlplugin.CurrentExecutionsRow{
		ShardID:          1,
		NamespaceID:      primitives.NewUUID(),
		WorkflowID:       "workflow-id",
		RunID:            primitives.NewUUID(),
		ArchetypeID:      chasm.WorkflowArchetypeID,
		CreateRequestID:  "request-id",
		StartTime:        &startTime,
		LastWriteVersion: 2,
		State:            enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
		Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		Data:             []byte("data"),
		DataEncoding:     "proto3",
	}
	tx := &currentExecutionsTx{current: &current}
	serializer := serialization.NewSerializer()

	require.NoError(t, assertRunIDAndUpdateCurrentExecution(
		context.Background(),
		tx,
		current,
		current.RunID,
		serializer,
	))
	require.Zero(t, tx.updates)

	changed := current
	changed.LastWriteVersion++
	require.NoError(t, assertRunIDAndUpdateCurrentExecution(
		context.Background(),
		tx,
		changed,
		current.RunID,
		serializer,
	))
	require.Equal(t, 1, tx.updates)
}

type (
	// statementTx answers every statement with the same outcome.
	statementTx struct {
		sqlplugin.Tx
		statementOutcome
	}

	// statementOutcome is also the sql.Result of a statement.
	statementOutcome struct {
		rangeID      int64
		current      sqlplugin.CurrentExecutionsRow
		version      sqlplugin.ExecutionVersion
		rowsAffected int64
		err          error
	}

	// queuedStatementTx is a statementTx that has no outcome until Send.
	queuedStatementTx struct {
		statementTx
		outcome statementOutcome
		rangeID *int64
		current *sqlplugin.CurrentExecutionsRow
		version *sqlplugin.ExecutionVersion
		checks  []func(error) error
	}

	// duplicateEntryDB only recognizes errDuplicateEntry.
	duplicateEntryDB struct {
		sqlplugin.DB
	}
)

var errDuplicateEntry = errors.New("duplicate entry")

func (duplicateEntryDB) IsDupEntryError(err error) bool { return errors.Is(err, errDuplicateEntry) }

var _ sqlplugin.QueuedTx = (*queuedStatementTx)(nil)

func (o *statementOutcome) RowsAffected() (int64, error) { return o.rowsAffected, nil }
func (o *statementOutcome) LastInsertId() (int64, error) { return 0, errors.New("not supported") }

func (t *statementTx) result() (sql.Result, error) { return &t.statementOutcome, t.err }

func (t *statementTx) ReadLockShards(context.Context, sqlplugin.ShardsFilter) (int64, error) {
	return t.rangeID, t.err
}

func (t *statementTx) LockCurrentExecutions(context.Context, sqlplugin.CurrentExecutionsFilter) (*sqlplugin.CurrentExecutionsRow, error) {
	return &t.current, t.err
}

func (t *statementTx) UpdateCurrentExecutions(context.Context, *sqlplugin.CurrentExecutionsRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) UpdateExecutions(context.Context, *sqlplugin.ExecutionsRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) WriteLockExecutions(context.Context, sqlplugin.ExecutionsFilter) (dbRecordVersion int64, nextEventID int64, err error) {
	return t.version.DBRecordVersion, t.version.NextEventID, t.err
}

func (t *statementTx) InsertIntoHistoryNode(context.Context, *sqlplugin.HistoryNodeRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) InsertIntoHistoryImmediateTasks(context.Context, []sqlplugin.HistoryImmediateTasksRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) InsertIntoHistoryScheduledTasks(context.Context, []sqlplugin.HistoryScheduledTasksRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) InsertIntoTransferTasks(context.Context, []sqlplugin.TransferTasksRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) InsertIntoTimerTasks(context.Context, []sqlplugin.TimerTasksRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) InsertIntoReplicationTasks(context.Context, []sqlplugin.ReplicationTasksRow) (sql.Result, error) {
	return t.result()
}

func (t *statementTx) InsertIntoVisibilityTasks(context.Context, []sqlplugin.VisibilityTasksRow) (sql.Result, error) {
	return t.result()
}

func (t *queuedStatementTx) ReadLockShardsInto(_ context.Context, _ sqlplugin.ShardsFilter, rangeID *int64) error {
	t.rangeID = rangeID
	return nil
}

func (t *queuedStatementTx) LockCurrentExecutionsInto(_ context.Context, _ sqlplugin.CurrentExecutionsFilter, row *sqlplugin.CurrentExecutionsRow) error {
	t.current = row
	return nil
}

func (t *queuedStatementTx) WriteLockExecutionsInto(_ context.Context, _ sqlplugin.ExecutionsFilter, version *sqlplugin.ExecutionVersion) error {
	t.version = version
	return nil
}

func (t *queuedStatementTx) ReadLockShards(context.Context, sqlplugin.ShardsFilter) (int64, error) {
	return 0, errors.New("read before Send")
}

func (t *queuedStatementTx) LockCurrentExecutions(context.Context, sqlplugin.CurrentExecutionsFilter) (*sqlplugin.CurrentExecutionsRow, error) {
	return nil, errors.New("read before Send")
}

func (t *queuedStatementTx) WriteLockExecutions(context.Context, sqlplugin.ExecutionsFilter) (dbRecordVersion int64, nextEventID int64, err error) {
	return 0, 0, errors.New("read before Send")
}

func (t *queuedStatementTx) AddCheck(check func(error) error) {
	t.checks = append(t.checks, check)
}

func (t *queuedStatementTx) Send() error {
	if t.rangeID != nil {
		*t.rangeID = t.outcome.rangeID
	}
	if t.current != nil {
		*t.current = t.outcome.current
	}
	if t.version != nil {
		*t.version = t.outcome.version
	}
	t.statementOutcome = t.outcome
	t.err = nil // a check can only add statements to the queue
	for len(t.checks) > 0 {
		check := t.checks[0]
		t.checks = t.checks[1:]
		if err := check(t.outcome.err); err != nil {
			return err
		}
	}
	return nil
}

// TestStatementChecks runs every statement whose outcome the store looks at in an ordinary and
// in a queued transaction, and requires both to end with the same error.
func TestStatementChecks(t *testing.T) {
	const rangeID, dbRecordVersion, nextEventID = 5, 40, 7
	ctx := t.Context()
	serializer := serialization.NewSerializer()
	store := &sqlExecutionStore{SqlStore: NewSQLStore(duplicateEntryDB{}, nil, serializer)}
	namespaceID, runID := primitives.NewUUID(), primitives.NewUUID()
	current := sqlplugin.CurrentExecutionsRow{
		NamespaceID: namespaceID,
		WorkflowID:  "workflow-id",
		RunID:       runID,
		ArchetypeID: chasm.WorkflowArchetypeID,
	}
	blob := &commonpb.DataBlob{}
	insertTasks := func(category tasks.Category) func(sqlplugin.Tx) error {
		return func(tx sqlplugin.Tx) error {
			return applyTasks(ctx, tx, 1, map[tasks.Category][]p.InternalHistoryTask{category: {{Blob: blob}}})
		}
	}

	updateExecution := func(dbRecordVersion int64) func(sqlplugin.Tx) error {
		return func(tx sqlplugin.Tx) error {
			return store.applyWorkflowMutationTx(ctx, tx, 1, &p.InternalWorkflowMutation{
				NamespaceID:       namespaceID.String(),
				WorkflowID:        "workflow-id",
				ExecutionInfoBlob: blob,
				ExecutionState:    &persistencespb.WorkflowExecutionState{RunId: runID.String()},
				DBRecordVersion:   dbRecordVersion,
				Condition:         nextEventID,
			})
		}
	}

	outcomes := map[string]statementOutcome{}
	addOutcome := func(name string, change func(*statementOutcome)) {
		outcome := statementOutcome{
			rangeID:      rangeID,
			current:      current,
			version:      sqlplugin.ExecutionVersion{DBRecordVersion: dbRecordVersion, NextEventID: nextEventID},
			rowsAffected: 1,
		}
		change(&outcome)
		outcomes[name] = outcome
	}
	addOutcome("as expected", func(*statementOutcome) {})
	addOutcome("other range ID", func(o *statementOutcome) { o.rangeID++ })
	addOutcome("other run", func(o *statementOutcome) { o.current.RunID = primitives.NewUUID() })
	addOutcome("current row changed", func(o *statementOutcome) { o.current.LastWriteVersion++ })
	addOutcome("current row changed, update affects no row", func(o *statementOutcome) {
		o.current.LastWriteVersion++
		o.rowsAffected = 0
	})
	addOutcome("other record version", func(o *statementOutcome) { o.version.DBRecordVersion++ })
	addOutcome("other next event ID", func(o *statementOutcome) { o.version.NextEventID++ })
	addOutcome("no row affected", func(o *statementOutcome) { o.rowsAffected = 0 })
	addOutcome("no row found", func(o *statementOutcome) { o.err = sql.ErrNoRows })
	addOutcome("duplicate entry", func(o *statementOutcome) { o.err = errDuplicateEntry })
	addOutcome("statement failed", func(o *statementOutcome) { o.err = errors.New("statement failed") })

	type wantErrors map[string]any // targets for errors.As, or nil
	for name, tc := range map[string]struct {
		run  func(sqlplugin.Tx) error
		want wantErrors
	}{
		"history node": {
			run: func(tx sqlplugin.Tx) error { return store.appendHistoryNode(ctx, tx, &sqlplugin.HistoryNodeRow{}) },
			want: wantErrors{
				"duplicate entry":  new(*p.ConditionFailedError),
				"statement failed": new(*serviceerror.Unavailable),
			},
		},
		"shard": {
			run: func(tx sqlplugin.Tx) error { return readLockShard(ctx, tx, 1, rangeID) },
			want: wantErrors{
				"other range ID":   new(*p.ShardOwnershipLostError),
				"no row found":     new(*serviceerror.Unavailable),
				"statement failed": new(*serviceerror.Unavailable),
			},
		},
		"run is not current": {
			run: func(tx sqlplugin.Tx) error {
				return assertNotCurrentExecution(ctx, tx, 1, namespaceID, "workflow-id", runID, chasm.WorkflowArchetypeID, serializer)
			},
			want: wantErrors{
				"as expected":      new(*p.CurrentWorkflowConditionFailedError),
				"other run":        nil,
				"no row found":     nil,
				"statement failed": new(*serviceerror.Unavailable),
			},
		},
		"run is current": {
			run: func(tx sqlplugin.Tx) error {
				return assertRunIDAndUpdateCurrentExecution(ctx, tx, current, runID, serializer)
			},
			want: wantErrors{
				"other run": new(*p.CurrentWorkflowConditionFailedError),
				"current row changed, update affects no row": new(*serviceerror.Unavailable),
				"current row changed":                        nil,
				"no row found":                               new(*serviceerror.Unavailable),
				"statement failed":                           new(*serviceerror.Unavailable),
			},
		},
		"execution": {
			run: updateExecution(dbRecordVersion + 1),
			want: wantErrors{
				"other record version": new(*p.WorkflowConditionFailedError),
				"other next event ID":  nil,
				"no row affected":      new(*serviceerror.Unavailable),
				"no row found":         new(*p.ConditionFailedError),
				"statement failed":     new(*serviceerror.Unavailable),
			},
		},
		"execution without a record version": {
			run: updateExecution(0),
			want: wantErrors{
				"other record version": nil,
				"other next event ID":  new(*p.WorkflowConditionFailedError),
			},
		},
		"transfer tasks":    {run: insertTasks(tasks.CategoryTransfer)},
		"timer tasks":       {run: insertTasks(tasks.CategoryTimer)},
		"replication tasks": {run: insertTasks(tasks.CategoryReplication)},
		"visibility tasks":  {run: insertTasks(tasks.CategoryVisibility)},
		"immediate tasks":   {run: insertTasks(tasks.CategoryOutbound)},
		"scheduled tasks":   {run: insertTasks(tasks.CategoryArchival)},
	} {
		if tc.want == nil {
			tc.want = wantErrors{"no row affected": new(*serviceerror.Unavailable), "statement failed": new(*serviceerror.Unavailable)}
		}
		if _, ok := tc.want["as expected"]; !ok {
			tc.want["as expected"] = nil
		}
		for outcomeName, want := range tc.want {
			t.Run(name+"/"+outcomeName, func(t *testing.T) {
				outcome, ok := outcomes[outcomeName]
				require.True(t, ok)
				err := tc.run(&statementTx{statementOutcome: outcome})
				if want == nil {
					require.NoError(t, err)
				} else {
					require.ErrorAs(t, err, want)
				}

				queued := &queuedStatementTx{outcome: outcome}
				require.NoError(t, tc.run(queued), "no outcome is known before Send")
				require.Equal(t, err, queued.Send())
			})
		}
	}
}
