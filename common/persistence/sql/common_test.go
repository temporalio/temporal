package sql

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.uber.org/mock/gomock"
)

func TestConvertSQLError(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		err   error
		cause error
	}{
		{name: "canceled", err: fmt.Errorf("lock: %w", context.Canceled), cause: context.Canceled},
		{name: "deadline exceeded", err: fmt.Errorf("query: %w", context.DeadlineExceeded), cause: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := convertSQLError("lockTaskQueue", "", tc.err)
			require.ErrorIs(t, err, tc.cause)
			require.ErrorContains(t, err, "lockTaskQueue")
			var unavailable *serviceerror.Unavailable
			require.NotErrorAs(t, err, &unavailable)
		})
	}
}

func TestConvertSQLError_WrapsOtherErrorsAsUnavailable(t *testing.T) {
	t.Parallel()

	err := convertSQLError("lockTaskQueue", "failed to lock row", errors.New("connection reset"))
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(t, err, &unavailable)
	require.ErrorContains(t, err, "lockTaskQueue")
	require.ErrorContains(t, err, "failed to lock row")
	require.ErrorContains(t, err, "connection reset")
}

func TestAddHistoryTasksWriteOutcome(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                                      string
		beginErr, bodyErr, rollbackErr, commitErr error
		plugin, operation                         string
		possiblyCommitted                         bool
	}{
		{"begin_failed", errors.New("begin lost"), nil, nil, nil, sqlplugin.PluginNameMySQL, "AddHistoryTasks", false},
		{"rollback_confirmed", nil, errors.New("statement timeout"), nil, nil, sqlplugin.PluginNameMySQL, "AddHistoryTasks", false},
		{"rollback_failed", nil, errors.New("statement timeout"), errors.New("rollback reply unknown"), nil, sqlplugin.PluginNameMySQL, "AddHistoryTasks", true},
		{"commit_reply_lost", nil, nil, nil, errors.New("commit response lost"), sqlplugin.PluginNameMySQL, "AddHistoryTasks", true},
		{"other_sql_not_changed", nil, errors.New("statement timeout"), nil, nil, "postgres12", "AddHistoryTasks", true},
		{"other_operation_not_changed", nil, errors.New("statement timeout"), nil, nil, sqlplugin.PluginNameMySQL, "UpdateWorkflowExecution", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := gomock.NewController(t)
			db := sqlplugin.NewMockDB(c)
			tx := sqlplugin.NewMockTx(c)
			db.EXPECT().PluginName().Return(tc.plugin).AnyTimes()
			db.EXPECT().BeginTx(gomock.Any()).Return(tx, tc.beginErr)
			if tc.beginErr == nil {
				tx.EXPECT().ReadLockShards(gomock.Any(), gomock.Any()).Return(int64(1), nil)
				if tc.bodyErr != nil {
					tx.EXPECT().Rollback().Return(tc.rollbackErr)
				} else {
					tx.EXPECT().Commit().Return(tc.commitErr)
				}
			}
			store := &sqlExecutionStore{SqlStore: NewSQLStore(db, log.NewNoopLogger(), nil)}
			err := store.txExecuteShardLocked(t.Context(), tc.operation, 1, 1, func(sqlplugin.Tx) error { return tc.bodyErr })
			require.Error(t, err)
			require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			require.Equal(t, tc.possiblyCommitted, persistence.OperationPossiblySucceeded(err))
		})
	}
}
