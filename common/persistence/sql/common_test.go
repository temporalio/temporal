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

func TestTxExecuteCommitAfterContextDone(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		cancel     bool
		commitErr  error
		wantCancel bool
	}{
		{name: "tx done after cancel", cancel: true, commitErr: sql.ErrTxDone, wantCancel: true},
		{name: "tx done without cancel", commitErr: sql.ErrTxDone},
		{name: "other commit error after cancel", cancel: true, commitErr: errors.New("boom")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			controller := gomock.NewController(t)
			db := sqlplugin.NewMockDB(controller)
			tx := sqlplugin.NewMockTx(controller)
			store := NewSQLStore(db, log.NewNoopLogger(), nil)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			db.EXPECT().BeginTx(ctx).Return(tx, nil)
			tx.EXPECT().Commit().Return(tc.commitErr)

			err := store.txExecute(ctx, "op", func(sqlplugin.Tx) error { return nil })

			require.Error(t, err)
			var unavailable *serviceerror.Unavailable
			if tc.wantCancel {
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorAs(t, err, &unavailable)
			} else {
				require.ErrorAs(t, err, &unavailable)
			}
		})
	}
}
