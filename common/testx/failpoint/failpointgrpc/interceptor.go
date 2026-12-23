package failpointgrpc

import (
	"context"

	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
)

// UnaryCall is the wrapper of a unary gRPC handler: grpc.unary.before fires before the handler runs and
// grpc.unary.after fires after it returned.
var UnaryCall = failpoint.NewWrapper("grpc.unary", "a unary gRPC handler")

// Result is the argument supplied to callbacks on the after key.
type Result = failpoint.Result[any]

// UnaryServerInterceptor fires failpoints around a unary handler and passes the call scope to the
// handler when the registry is configured. It returns nil for a nil registry or failpoint.FromCtx.
// failpointlint reports FromCtx passed as the registry argument.
func UnaryServerInterceptor(
	registry *failpoint.Registry,
	scope func(method string, request any) failpoint.Scope,
) grpc.UnaryServerInterceptor {
	if registry == nil || registry == failpoint.FromCtx {
		return nil
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if !registry.Configured() {
			return handler(ctx, req)
		}
		var callScope failpoint.Scope
		if scope != nil {
			callScope = scope(info.FullMethod, req)
		}
		return UnaryCall.Wrap(ctx, registry, req, func() (any, error) {
			return handler(failpoint.WithScope(ctx, callScope...), req)
		}, callScope...)
	}
}
