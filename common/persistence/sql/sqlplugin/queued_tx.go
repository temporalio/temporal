package sqlplugin

import (
	"context"
)

type (
	// TxQueuer is implemented by plugins that can send several statements in one round trip.
	TxQueuer interface {
		// BeginQueuedTx returns errors.ErrUnsupported if the plugin's connections do not support a
		// QueuedTx. Like that of a sql.Tx, ctx is used until the transaction ends.
		BeginQueuedTx(ctx context.Context) (QueuedTx, error)
	}

	// QueuedTx is a Tx that takes two round trips: Send sends the statements queued so far,
	// and Commit sends the ones queued since then together with the commit.
	//
	// All statements run, and take their locks, before the first check. So the ones that lock
	// rows of an execution must do that in the same order as every other transaction, even if a
	// check then fails.
	//
	// A queued statement has no outcome until it has been sent. Before that, its row count is an
	// error. The only reads are the ones below, which fill in their row later. Code that depends
	// on an outcome belongs in a check.
	QueuedTx interface {
		Tx

		// ReadLockShardsInto queues ReadLockShards. Send sets rangeID.
		ReadLockShardsInto(ctx context.Context, filter ShardsFilter, rangeID *int64) error
		// LockCurrentExecutionsInto queues LockCurrentExecutions. Send sets row.
		LockCurrentExecutionsInto(ctx context.Context, filter CurrentExecutionsFilter, row *CurrentExecutionsRow) error
		// WriteLockExecutionsInto queues WriteLockExecutions. Send sets version.
		WriteLockExecutionsInto(ctx context.Context, filter ExecutionsFilter, version *ExecutionVersion) error

		// AddCheck sets the check of the statement queued last. Once that statement has run,
		// check is called with its error, and returns the one to fail with. A check can queue
		// more statements for Commit.
		//
		// The check of a statement sent by Commit is called after the commit. An error that it
		// returns is reported, but no longer rolls back.
		AddCheck(check func(err error) error)

		// Send sends the queued statements and then runs their checks in the same order. If a
		// statement or a check fails, it rolls back and returns the first error.
		Send() error
	}
)
