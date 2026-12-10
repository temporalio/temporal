package sql

import (
	"context"
	"database/sql"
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

func TestTxExecute_CanceledContext(t *testing.T) {
	t.Parallel()

	// What lib/pq returns when the context is canceled during a statement.
	pqCanceled := errors.New("pq: canceling statement due to user request")

	for _, tc := range []struct {
		name   string
		f      func(sqlplugin.Tx) error
		commit bool
	}{
		{
			name: "statement fails with a driver cancel error",
			f: func(sqlplugin.Tx) error {
				return convertSQLError("lockTaskQueue", "", pqCanceled)
			},
		},
		{
			name:   "commit fails after database/sql rolled back the tx",
			f:      func(sqlplugin.Tx) error { return nil },
			commit: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			db := sqlplugin.NewMockDB(controller)
			tx := sqlplugin.NewMockTx(controller)
			store := NewSQLStore(db, log.NewNoopLogger(), nil)
			ctx, cancel := context.WithCancel(t.Context())
			db.EXPECT().BeginTx(ctx).Return(tx, nil)
			if tc.commit {
				tx.EXPECT().Commit().DoAndReturn(func() error {
					cancel()
					return sql.ErrTxDone
				})
			} else {
				tx.EXPECT().Rollback().Return(sql.ErrTxDone)
				cancel()
			}

			err := store.txExecute(ctx, "UpdateTaskQueue", tc.f)

			require.ErrorIs(t, err, context.Canceled)
			require.ErrorContains(t, err, "UpdateTaskQueue")
			var unavailable *serviceerror.Unavailable
			require.NotErrorAs(t, err, &unavailable)
		})
	}
}

func TestTxExecute_LiveContextKeepsErrors(t *testing.T) {
	t.Parallel()

	controller := gomock.NewController(t)
	db := sqlplugin.NewMockDB(controller)
	tx := sqlplugin.NewMockTx(controller)
	store := NewSQLStore(db, log.NewNoopLogger(), nil)
	ctx := t.Context()

	db.EXPECT().BeginTx(ctx).Return(tx, nil)
	tx.EXPECT().Commit().Return(sql.ErrTxDone)
	err := store.txExecute(ctx, "UpdateTaskQueue", func(sqlplugin.Tx) error { return nil })
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(t, err, &unavailable)

	// A real outcome stays as it is even when the context ends afterwards.
	canceledCtx, cancel := context.WithCancel(ctx)
	db.EXPECT().BeginTx(canceledCtx).Return(tx, nil)
	tx.EXPECT().Rollback().Return(nil)
	err = store.txExecute(canceledCtx, "UpdateTaskQueue", func(sqlplugin.Tx) error {
		cancel()
		return &persistence.ConditionFailedError{Msg: "range ID changed"}
	})
	var conditionFailed *persistence.ConditionFailedError
	require.ErrorAs(t, err, &conditionFailed)
}
