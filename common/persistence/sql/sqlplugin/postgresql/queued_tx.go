package postgresql

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
)

type (
	// queuedTx implements sqlplugin.QueuedTx. The statements of db go to its queue.
	queuedTx struct {
		*db
	}

	// statementQueue is the sqlplugin.Conn of a queuedTx.
	statementQueue struct {
		ctx    context.Context
		pool   *sqlx.DB
		handle *sqlplugin.DatabaseHandle
		conn   *sqlx.Conn // given back when the transaction ends

		batch      *pgx.Batch
		statements []*queuedStatement // one for each query of batch
		sent       bool               // whether Send was called
		ended      bool
	}

	queuedStatement struct {
		read  func(results pgx.BatchResults) error
		err   error
		check func(err error) error
	}

	// queuedResult is the sql.Result of a queued statement.
	queuedResult struct {
		rowsAffected int64
		err          error
	}
)

var (
	_ sqlplugin.TxQueuer = (*db)(nil)

	errNotSent = errors.New("statement of a queued transaction has not been sent")
	errNoRead  = errors.New("a queued transaction cannot return rows")
)

func newQueuedTx(ctx context.Context, pdb *db, pool *sqlx.DB, conn *sqlx.Conn) *queuedTx {
	tx := newDB(pdb.dbKind, pdb.dbName, pdb.dbDriver, pdb.handle, nil, pdb.logger)
	tx.queue = &statementQueue{ctx: ctx, pool: pool, handle: pdb.handle, conn: conn, batch: &pgx.Batch{}}
	tx.queue.addExec("BEGIN")
	return &queuedTx{db: tx}
}

// withPGXConn calls f with the pgx connection of conn. It returns errors.ErrUnsupported if conn has
// another driver, or if config.SQL.Connect wraps the connections of pgx.
func withPGXConn(conn *sqlx.Conn, f func(conn *pgx.Conn) error) error {
	return conn.Raw(func(driverConn any) error {
		pgxConn, ok := driverConn.(*stdlib.Conn)
		if !ok {
			return errors.ErrUnsupported
		}
		return f(pgxConn.Conn())
	})
}

func (tx *queuedTx) ReadLockShardsInto(
	_ context.Context,
	filter sqlplugin.ShardsFilter,
	rangeID *int64,
) error {
	tx.queue.addGet(readLockShardQry, []any{filter.ShardID}, rangeID)
	return nil
}

func (tx *queuedTx) LockCurrentExecutionsInto(
	_ context.Context,
	filter sqlplugin.CurrentExecutionsFilter,
	row *sqlplugin.CurrentExecutionsRow,
) error {
	if err := tx.assertArchetypeIDSpecified(filter.ArchetypeID); err != nil {
		return err
	}
	query, args := lockCurrentExecutionsQuery(filter)
	row.ArchetypeID = filter.ArchetypeID
	tx.queue.addGet(query, args,
		&row.ShardID,
		&row.NamespaceID,
		&row.WorkflowID,
		&row.RunID,
		&row.CreateRequestID,
		&row.State,
		&row.Status,
		&row.StartTime,
		&row.LastWriteVersion,
		&row.Data,
		&row.DataEncoding,
	)
	return nil
}

func (tx *queuedTx) WriteLockExecutionsInto(
	_ context.Context,
	filter sqlplugin.ExecutionsFilter,
	version *sqlplugin.ExecutionVersion,
) error {
	tx.queue.addGet(
		writeLockExecutionQuery,
		[]any{filter.ShardID, filter.NamespaceID, filter.WorkflowID, filter.RunID},
		&version.DBRecordVersion,
		&version.NextEventID,
	)
	return nil
}

func (tx *queuedTx) AddCheck(check func(err error) error) {
	tx.queue.statements[len(tx.queue.statements)-1].check = check
}

func (tx *queuedTx) Send() error {
	q := tx.queue
	if q.ended {
		return sql.ErrTxDone
	}
	q.sent = true
	return q.flush()
}

func (tx *queuedTx) Commit() error {
	q := tx.queue
	if q.ended {
		return sql.ErrTxDone
	}
	if !q.sent {
		return errNotSent
	}
	q.add("COMMIT", nil, func(results pgx.BatchResults) error {
		tag, err := results.Exec()
		if err == nil && tag.String() == "ROLLBACK" {
			return pgx.ErrTxCommitRollback // PostgreSQL does not report this as an error
		}
		return err
	})
	err := q.flush()
	q.end()
	return err
}

// Rollback does nothing if the transaction has ended.
func (tx *queuedTx) Rollback() error {
	tx.queue.end()
	return nil
}

func (q *statementQueue) add(query string, args []any, read func(pgx.BatchResults) error) {
	q.batch.Queue(query, args...)
	q.statements = append(q.statements, &queuedStatement{
		read: read,
		check: func(err error) error {
			if err != nil {
				return fmt.Errorf("%s: %w", statementName(query), err)
			}
			return nil
		},
	})
}

// statementName returns the start of query, which includes the table of a write.
func statementName(query string) string {
	beforeColumns, _, _ := strings.Cut(query, "(")
	words := strings.Fields(beforeColumns)
	return strings.Join(words[:min(len(words), 3)], " ")
}

func (q *statementQueue) addExec(query string, args ...any) *queuedResult {
	result := &queuedResult{err: errNotSent}
	q.add(query, args, func(results pgx.BatchResults) error {
		tag, err := results.Exec()
		result.rowsAffected, result.err = tag.RowsAffected(), err
		return err
	})
	return result
}

// addGet queues a query for one row, whose columns are scanned into targets.
func (q *statementQueue) addGet(query string, args []any, targets ...any) {
	q.add(query, args, func(results pgx.BatchResults) error {
		err := results.QueryRow().Scan(targets...)
		if errors.Is(err, pgx.ErrNoRows) {
			return sql.ErrNoRows
		}
		return err
	})
}

// flush sends the queued statements in one round trip and then runs their checks. If either
// fails, it ends the transaction and returns the first error.
func (q *statementQueue) flush() error {
	batch, statements := q.batch, q.statements
	q.batch, q.statements = &pgx.Batch{}, nil // for the statements that the checks queue

	done, err := q.roundTrip(batch, statements)
	for _, statement := range statements[:done] {
		if checkErr := statement.check(statement.err); checkErr != nil {
			err = checkErr
			break
		}
	}
	if err != nil {
		q.end()
	}
	return err
}

// roundTrip runs the statements and returns how many of them have an outcome. An error means that
// the transaction has failed. If PostgreSQL rejected a statement, that is its outcome and it is
// the last one. Any other error, such as a lost connection, is not the outcome of a statement.
func (q *statementQueue) roundTrip(batch *pgx.Batch, statements []*queuedStatement) (done int, err error) {
	err = withPGXConn(q.conn, func(conn *pgx.Conn) error {
		results := conn.SendBatch(q.ctx, batch)
		for _, statement := range statements {
			statement.err = statement.read(results)
			if statement.err != nil && !errors.Is(statement.err, sql.ErrNoRows) {
				_ = results.Close()
				return statement.err
			}
			done++
		}
		return results.Close()
	})
	err = q.handle.ConvertError(err)
	if notPrepared, ok := errors.AsType[pgx.ErrPreprocessingBatch](err); ok {
		return 0, fmt.Errorf("%s: %w", statementName(notPrepared.SQL()), err) // nothing was sent
	}
	if _, ok := errors.AsType[*pgconn.PgError](err); ok && done < len(statements) {
		done++
	}
	return done, err
}

// end rolls back if the transaction is open, and gives the connection back.
func (q *statementQueue) end() {
	if q.ended {
		return
	}
	q.ended = true
	_ = withPGXConn(q.conn, func(conn *pgx.Conn) error {
		if conn.PgConn().TxStatus() == 'I' {
			return nil // idle
		}
		if _, err := conn.Exec(q.ctx, "ROLLBACK"); err != nil {
			// This makes database/sql close the connection, which rolls back too.
			return sqldriver.ErrBadConn
		}
		return nil
	})
	_ = q.conn.Close()
}

func (q *statementQueue) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	return q.addExec(query, args...), nil
}

func (q *statementQueue) NamedExecContext(_ context.Context, query string, arg any) (sql.Result, error) {
	query, args, err := q.pool.BindNamed(query, arg)
	if err != nil {
		return nil, err
	}
	return q.addExec(query, args...), nil
}

func (q *statementQueue) GetContext(context.Context, any, string, ...any) error {
	return errNoRead
}

func (q *statementQueue) SelectContext(context.Context, any, string, ...any) error {
	return errNoRead
}

func (q *statementQueue) PrepareNamedContext(context.Context, string) (*sqlx.NamedStmt, error) {
	return nil, errors.New("a queued transaction does not support prepared statements")
}

func (q *statementQueue) Rebind(query string) string {
	return q.pool.Rebind(query)
}

func (r *queuedResult) RowsAffected() (int64, error) {
	return r.rowsAffected, r.err
}

func (r *queuedResult) LastInsertId() (int64, error) {
	return 0, errors.New("PostgreSQL does not support LastInsertId")
}
