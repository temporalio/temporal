package failpointgrpc

import (
	"context"
	"errors"
	"io"

	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
)

// The wrappers of the messages of a gRPC server stream. stream.send.before fires before a message is
// sent and an error drops it, and stream.send.after fires after it was sent. stream.recv.before fires
// before the stream waits for a message and stream.recv.after fires after one arrived, where an error
// replaces what the handler sees; a clean end of the stream is not a message and is never replaced.
// Both get the message as their request. The scope of a send is that of the message. The scope of a
// receive before the message arrived is that of no message, and after it is that of the message.
var (
	StreamSend = failpoint.NewWrapper("grpc.stream.send", "a message sent on a gRPC server stream")
	StreamRecv = failpoint.NewWrapper("grpc.stream.recv", "a message received on a gRPC server stream")
)

// StreamServerInterceptor fires the failpoints of the messages that a handler sends and receives on a
// server stream. scope returns the scope of one message of the method, or nil. It is nil-safe: a nil
// registry has no failpoints, so the interceptor is nil and the stream is untouched.
func StreamServerInterceptor(
	registry *failpoint.Registry,
	scope func(method string, message any) failpoint.Scope,
) grpc.StreamServerInterceptor {
	if registry == nil {
		return nil
	}
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if !registry.Configured() {
			return handler(srv, stream)
		}
		scoped := stream
		if scope != nil {
			scoped = newScopedServerStream(stream, info.FullMethod, scope)
		}
		return handler(srv, &faultStream{
			ServerStream: scoped,
			ctx:          stream.Context(),
			registry:     registry,
			method:       info.FullMethod,
			scope:        scope,
		})
	}
}

type faultStream struct {
	grpc.ServerStream
	ctx      context.Context
	registry *failpoint.Registry
	method   string
	scope    func(method string, message any) failpoint.Scope
}

func (s *faultStream) scopeOf(message any) failpoint.Scope {
	if s.scope == nil {
		return nil
	}
	return s.scope(s.method, message)
}

func (s *faultStream) SendMsg(message any) error {
	return StreamSend.Do(s.ctx, s.registry, message, func() error {
		return s.ServerStream.SendMsg(message)
	}, s.scopeOf(message)...)
}

func (s *faultStream) RecvMsg(message any) error {
	// The message is empty until the receive fills it in, so the key before the receive has no message
	// to scope by.
	if fault := StreamRecv.Before().FailWith(s.ctx, s.registry, message, s.scopeOf(nil)...); fault != nil {
		return fault
	}
	err := s.ServerStream.RecvMsg(message)
	if errors.Is(err, io.EOF) {
		return err
	}
	result := failpoint.Result[struct{}]{Request: message, Err: err}
	if fault := StreamRecv.After().FailWith(s.ctx, s.registry, result, s.scopeOf(message)...); fault != nil {
		return fault
	}
	return err
}
