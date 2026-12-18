package api

import (
	"context"

	historyi "go.temporal.io/server/service/history/interfaces"
)

// TransactionHook lets a caller observe and extend the single transaction an API performs through
// UpdateWorkflowWithNew, without the API itself knowing about it. Sync replication uses it to tag
// the transition a replicated client write commits (and to resolve a deduplicated retry), for every
// API built on GetAndUpdateWorkflowWithNew.
type TransactionHook interface {
	// BeforeCommit runs inside the transaction (workflow lock held), after the API's action and
	// before the mutable state is persisted. It may add state to the transaction.
	BeforeCommit(ms historyi.MutableState)
	// OnNoop runs when the API's action decided there is nothing to write (idempotent retry).
	OnNoop(ms historyi.MutableState)
}

type transactionHookKey struct{}

// WithTransactionHook attaches h to ctx (nil: ctx unchanged).
func WithTransactionHook(ctx context.Context, h TransactionHook) context.Context {
	if h == nil {
		return ctx
	}
	return context.WithValue(ctx, transactionHookKey{}, h)
}

// TransactionHookFrom returns the hook carried by ctx, or nil.
func TransactionHookFrom(ctx context.Context) TransactionHook {
	h, _ := ctx.Value(transactionHookKey{}).(TransactionHook)
	return h
}
