// Package failpointgrpc injects faults into gRPC servers.
// A server stream checks the registry on each message, so registrations and rules installed
// after the stream opens can affect subsequent messages.
package failpointgrpc

import (
	"context"
	"sync/atomic"

	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
)

// The wrappers of the messages of a gRPC server stream. stream.send.before fires before a message is
// sent and an error drops it, and stream.send.after fires after it was sent. stream.recv.before fires
// before the stream waits for a message and stream.recv.after fires after one arrived, where an error
// replaces what the handler sees. A failed receive or a clean end of the stream skips the after key.
// Both get the message as their request. The scope of a send is that of the message. The scope of a
// receive before the message arrived is that of no message, and after it is that of the message.
// A Panic action propagates like it does for unary calls, so nothing here recovers it.
var (
	StreamSend = failpoint.NewWrapper("grpc.stream.send", "a message sent on a gRPC server stream")
	StreamRecv = failpoint.NewWrapper("grpc.stream.recv", "a message received on a gRPC server stream")
)

// StreamServerInterceptor fires the failpoints of the messages that a handler sends and receives on a
// server stream. scope returns the scope of one message of the method, or nil. It is nil-safe: a nil
// registry has no failpoints, so the interceptor is nil and the stream is untouched.
// failpoint.FromCtx also returns a nil interceptor. Wrappers need a concrete registry, and
// failpointlint reports FromCtx.
func StreamServerInterceptor(
	registry *failpoint.Registry,
	scope func(method string, message any) failpoint.Scope,
) grpc.StreamServerInterceptor {
	if registry == nil || registry == failpoint.FromCtx {
		return nil
	}
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if isControlService(info.FullMethod) {
			return handler(srv, stream)
		}
		return handler(srv, &faultStream{
			ServerStream: stream,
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

	// messageContext holds the scope of the last message received with a configured registry.
	messageContext atomic.Pointer[context.Context]
}

func (s *faultStream) Context() context.Context {
	if s.scope == nil {
		return s.ServerStream.Context()
	}
	if ctx := s.messageContext.Load(); ctx != nil {
		return *ctx
	}
	return s.ctx
}

func (s *faultStream) scopeOf(message any) failpoint.Scope {
	if s.scope == nil {
		return nil
	}
	return s.scope(s.method, message)
}

func (s *faultStream) SendMsg(message any) error {
	if !s.registry.Configured() {
		return s.ServerStream.SendMsg(message)
	}
	scope := s.scopeOf(message)
	if fault := StreamSend.Before().FailWith(s.ctx, s.registry, message, scope...); fault != nil {
		return fault
	}
	err := s.ServerStream.SendMsg(message)
	// The after key uses the failpoints and rules installed when the send returns.
	if !StreamSend.After().HasCandidates(s.registry) {
		return err
	}
	// The message is the caller's own, and gRPC may still read it, so a callback must not change it.
	if fault := StreamSend.After().FailWith(s.ctx, s.registry, failpoint.Result[struct{}]{Request: message, Err: err}, scope...); fault != nil {
		return fault
	}
	return err
}

func (s *faultStream) RecvMsg(message any) error {
	if !s.registry.Configured() {
		err := s.ServerStream.RecvMsg(message)
		if err == nil {
			// The message arrived without a configured registry, so it has no scope. It must not keep
			// that of the previous message for the failpoints that the handler runs into.
			s.messageContext.Store(nil)
		}
		return err
	}
	afterAddressed := StreamRecv.After().HasCandidates(s.registry)
	// The receive has yet to fill the destination, so the before key has no message to scope by.
	if fault := StreamRecv.Before().FailWith(s.ctx, s.registry, message, s.scopeOf(nil)...); fault != nil {
		return fault
	}
	if err := s.ServerStream.RecvMsg(message); err != nil {
		return err
	}
	messageScope := s.scopeOf(message)
	var fault error
	if afterAddressed {
		fault = StreamRecv.After().FailWith(s.ctx, s.registry, failpoint.Result[struct{}]{Request: message}, messageScope...)
	}
	// Stamp the scope on the stream context only for a message that the handler gets.
	if s.scope != nil {
		if fault != nil {
			s.messageContext.Store(nil)
		} else {
			ctx := failpoint.WithScope(s.ServerStream.Context(), messageScope...)
			s.messageContext.Store(&ctx)
		}
	}
	return fault
}
