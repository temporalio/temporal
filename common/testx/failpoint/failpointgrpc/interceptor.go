package failpointgrpc

import (
	"context"
	"sync/atomic"

	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
)

// Call is the wrapper of a unary gRPC handler: grpc.unary.before fires before the handler runs and
// grpc.unary.after fires after it returned.
var Call = failpoint.NewWrapper("grpc.unary", "a unary gRPC handler")

// Result is the argument supplied to callbacks on the after key.
type Result = failpoint.Result[any]

func UnaryServerInterceptor(
	registry *failpoint.Registry,
	scope func(method string, request any) failpoint.Scope,
) grpc.UnaryServerInterceptor {
	if registry == nil {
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
		return Call.Wrap(ctx, registry, req, func() (any, error) {
			return handler(failpoint.WithScope(ctx, callScope...), req)
		}, callScope...)
	}
}

// newScopedServerStream stamps the scope of a received message on the stream context after each
// successful receive. A scope function is not called without a message here: only the stream's own
// failpoints ask for the scope of no message.
func newScopedServerStream(stream grpc.ServerStream, method string, scope func(string, any) failpoint.Scope) grpc.ServerStream {
	scoped := &scopedServerStream{
		ServerStream: stream,
		method:       method,
		scope:        scope,
	}
	ctx := stream.Context()
	scoped.ctx.Store(&ctx)
	return scoped
}

type scopedServerStream struct {
	grpc.ServerStream
	method string
	scope  func(string, any) failpoint.Scope

	// ctx is the stream context with the scope of the last message received.
	ctx atomic.Pointer[context.Context]
}

func (s *scopedServerStream) Context() context.Context {
	return *s.ctx.Load()
}

func (s *scopedServerStream) RecvMsg(message any) error {
	if err := s.ServerStream.RecvMsg(message); err != nil {
		return err
	}
	ctx := failpoint.WithScope(s.ServerStream.Context(), s.scope(s.method, message)...)
	s.ctx.Store(&ctx)
	return nil
}
