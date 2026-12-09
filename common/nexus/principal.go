package nexus

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/common/headers"
)

// ContextWithSchedulerPrincipal returns a context with the principal that scheduled a Nexus operation, for its outbound
// start and cancel requests. Any principal already in ctx is replaced.
//
// System endpoint operations carry no principal. Otherwise, the internal History RPC would record
// it on history events for executions it starts or signals.
func ContextWithSchedulerPrincipal(
	ctx context.Context,
	endpointName string,
	principal *commonpb.Principal,
) context.Context {
	if endpointName == SystemEndpoint {
		principal = nil
	}
	return headers.SetPrincipal(ctx, principal)
}
