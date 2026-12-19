package failpointgrpc

import (
	"context"
	"strings"

	"go.temporal.io/testx/failpoint"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"google.golang.org/grpc"
)

// UnaryCall is the wrapper of a unary gRPC handler: grpc.unary.before fires before the handler runs and
// grpc.unary.after fires after it returned.
var UnaryCall = failpoint.NewWrapper("grpc.unary", "a unary gRPC handler")

// Result is the argument supplied to callbacks on the after key.
type Result = failpoint.Result[any]

// AttachRegistryUnary attaches registry to the context of each unary call. It ignores a nil registry.
func AttachRegistryUnary(registry *failpoint.Registry) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(failpoint.WithRegistry(ctx, registry), req)
	}
}

// UnaryServerInterceptor fires failpoints around a unary handler and passes the call scope to the
// handler when the registry is configured. Use AttachRegistryUnary to attach a registry to the
// handler context.
//
// A nil registry or failpoint.FromCtx yields a nil interceptor. failpointlint reports FromCtx
// passed as the registry argument.
func UnaryServerInterceptor(
	registry *failpoint.Registry,
	scope func(method string, request any) failpoint.Scope,
) grpc.UnaryServerInterceptor {
	if registry == nil || registry == failpoint.FromCtx {
		return nil
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		// The control service stays out of reach of the faults, so that a test can always clear them.
		if !registry.Configured() || isControlService(info.FullMethod) {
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

// isControlService reports whether method belongs to the failpoint service, which controls the faults.
func isControlService(method string) bool {
	return strings.HasPrefix(method, "/"+failpointservicev1.FailpointService_ServiceDesc.ServiceName+"/")
}
