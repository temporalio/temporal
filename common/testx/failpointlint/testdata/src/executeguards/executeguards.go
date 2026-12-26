package executeguards

import (
	"context"

	"go.temporal.io/testx/failpoint"
)

var (
	fault  failpoint.FaultKey
	value  failpoint.ValueKey[int]
	tenant = failpoint.NewDimension("tenant")
)

func unguarded(ctx context.Context, r *failpoint.Registry, name string) {
	fault.Execute(ctx, r, tenant.Is(name))          // want "must be guarded by .r != nil."
	fault.ExecuteWith(ctx, r, nil, tenant.Is(name)) // want "must be guarded by .r != nil."
	value.Execute(ctx, r, tenant.Is(name))          // want "must be guarded by .r != nil."
	value.ExecuteWith(ctx, r, nil, tenant.Is(name)) // want "must be guarded by .r != nil."
}

func guarded(ctx context.Context, r *failpoint.Registry, name string) {
	if r != nil {
		fault.Execute(ctx, r, tenant.Is(name))
		value.Execute(ctx, r, tenant.Is(name))
	}
	if r == nil {
		return
	}
	fault.ExecuteWith(ctx, r, nil, tenant.Is(name))
	failpoint.ValueKey[int].ExecuteWith(value, ctx, r, nil, tenant.Is(name))
}
