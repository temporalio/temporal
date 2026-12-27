package postgresql

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"testing"

	"github.com/iancoleman/strcase"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql/driver"
)

// newTestDB returns a db whose pool cannot connect to anything.
func newTestDB(t *testing.T, pool *sql.DB) *db {
	sqlxPool := sqlx.NewDb(pool, "pgx")
	sqlxPool.MapperFunc(strcase.ToSnake)
	handle := sqlplugin.NewDatabaseHandle(
		sqlplugin.DbKindMain,
		func() (*sqlx.DB, error) { return sqlxPool, nil },
		func(error) bool { return false },
		log.NewTestLogger(),
		metrics.NoopMetricsHandler,
		clock.NewRealTimeSource(),
	)
	t.Cleanup(handle.Close)
	return newDB(sqlplugin.DbKindMain, "test", &driver.PGXDriver{}, handle, nil, log.NewTestLogger())
}

func newUnreachablePGXPool(t *testing.T) *sql.DB {
	cfg, err := pgx.ParseConfig("postgres://test@127.0.0.1:1/test")
	require.NoError(t, err)
	return sql.OpenDB(stdlib.GetConnector(*cfg))
}

func TestBeginQueuedTxNeedsPGXConnections(t *testing.T) {
	_, err := newTestDB(t, newUnreachablePGXPool(t)).BeginQueuedTx(t.Context())
	require.Error(t, err)
	require.NotErrorIs(t, err, errors.ErrUnsupported)

	connector, err := pq.NewConnector("postgres://test@127.0.0.1:1/test")
	require.NoError(t, err)
	_, err = newTestDB(t, sql.OpenDB(connector)).BeginQueuedTx(t.Context())
	require.ErrorIs(t, err, errors.ErrUnsupported)

	pool := sql.OpenDB(wrappingConnector{})
	_, err = newTestDB(t, pool).BeginQueuedTx(t.Context())
	require.ErrorIs(t, err, errors.ErrUnsupported)
	require.Zero(t, pool.Stats().InUse)
}

// wrappingConnector has the driver of pgx but wraps its connections, as tracing does.
type wrappingConnector struct{}

func (wrappingConnector) Driver() sqldriver.Driver { return stdlib.GetDefaultDriver() }

func (wrappingConnector) Connect(context.Context) (sqldriver.Conn, error) {
	return wrappedConn{&stdlib.Conn{}}, nil
}

type wrappedConn struct{ sqldriver.Conn }

func (wrappedConn) Close() error { return nil }

// A statement must not look as if it had an outcome while it is only queued.
func TestQueuedTxHasNoOutcomeBeforeSend(t *testing.T) {
	ctx := t.Context()
	pool := sqlx.NewDb(newUnreachablePGXPool(t), "pgx")
	pool.MapperFunc(strcase.ToSnake)
	tx := newQueuedTx(ctx, newTestDB(t, pool.DB), pool, nil)

	result, err := tx.InsertIntoTransferTasks(ctx, []sqlplugin.TransferTasksRow{{ShardID: 1, TaskID: 2}})
	require.NoError(t, err)
	_, err = result.RowsAffected()
	require.ErrorIs(t, err, errNotSent)

	_, err = tx.ReadLockShards(ctx, sqlplugin.ShardsFilter{ShardID: 1})
	require.ErrorIs(t, err, errNoRead)
	_, err = tx.SelectAllFromTimerInfoMaps(ctx, sqlplugin.TimerInfoMapsAllFilter{ShardID: 1})
	require.ErrorIs(t, err, errNoRead)

	require.ErrorIs(t, tx.Commit(), errNotSent)
}
