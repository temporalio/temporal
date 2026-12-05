package failpointgrpc

import (
	"context"

	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
)

var (
	Request = failpoint.NewFaultKey("grpc.request",
		"Returns an error before a unary gRPC handler runs, skipping the handler.")
	Response = failpoint.NewFaultKey("grpc.response",
		"Returns an error in place of a unary gRPC handler's result after it ran.")
)

// Result is the argument supplied to callbacks on Response.
type Result struct {
	Request  any
	Response any
	Err      error
}

// UnaryServerInterceptor returns a unary server interceptor that checks for
// failpoints before and after the handler. A nil registry needs no interceptor.
// Both stages share the scope computed once per call. A nil scope function supplies an empty scope.
func UnaryServerInterceptor(
	registry *failpoint.Registry,
	scope func(method string, request any) failpoint.Scope,
) grpc.UnaryServerInterceptor {
	if registry == nil {
		return nil
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		var callScope failpoint.Scope
		if scope != nil {
			callScope = scope(info.FullMethod, req)
		}
		if fault := Request.FailWith(ctx, registry, req, callScope...); fault != nil {
			return nil, fault
		}

		resp, err := handler(ctx, req)

		result := Result{Request: req, Response: resp, Err: err}
		if fault := Response.FailWith(ctx, registry, result, callScope...); fault != nil {
			return nil, fault
		}
		return resp, err
	}
}
