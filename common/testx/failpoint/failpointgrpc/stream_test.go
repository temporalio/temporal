package failpointgrpc_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
)

const streamMethod = "/test.Service/Watch"

type streamSuite struct {
	parallelsuite.Suite[*streamSuite]
}

func TestStreamSuite(t *testing.T) {
	parallelsuite.Run(t, &streamSuite{})
}

// fakeStream records the messages that reach the stream under the interceptor.
type fakeStream struct {
	grpc.ServerStream
	ctx              context.Context
	sent, received   []any
	sendErr, recvErr error
	// recv, when set, plays the receive of a message into the destination.
	recv func(message any) error
	// onSend, when set, runs while a message is sent.
	onSend func()
}

func (f *fakeStream) Context() context.Context { return f.ctx }

func (f *fakeStream) SendMsg(message any) error {
	if f.onSend != nil {
		f.onSend()
	}
	f.sent = append(f.sent, message)
	return f.sendErr
}

func (f *fakeStream) RecvMsg(message any) error {
	f.received = append(f.received, message)
	if f.recv != nil {
		return f.recv(message)
	}
	return f.recvErr
}

// onStream runs f on the stream that the interceptor hands to its handler.
func onStream(registry *failpoint.Registry, scope func(string, any) failpoint.Scope, stream *fakeStream, f func(grpc.ServerStream) error) error {
	intercept := failpointgrpc.StreamServerInterceptor(registry, scope)
	return intercept(nil, stream, &grpc.StreamServerInfo{FullMethod: streamMethod},
		func(_ any, handled grpc.ServerStream) error { return f(handled) })
}

func (s *streamSuite) TestNilRegistry() {
	s.Nil(failpointgrpc.StreamServerInterceptor(nil, nil))
}

func (s *streamSuite) TestFromCtxReturnsNilInterceptor() {
	marker := failpoint.FromCtx
	s.Nil(failpointgrpc.StreamServerInterceptor(marker, nil))
}

func (s *streamSuite) TestNoFailpointPassesMessagesAndErrorsThrough() {
	sendErr, recvErr := errors.New("send"), errors.New("recv")
	stream := &fakeStream{ctx: s.Context(), sendErr: sendErr, recvErr: recvErr}
	message := new("message")
	err := onStream(failpoint.NewRegistry(), nil, stream, func(ss grpc.ServerStream) error {
		s.Same(sendErr, ss.SendMsg(message))
		s.Same(recvErr, ss.RecvMsg(message))
		return nil
	})
	s.NoError(err)
	s.Equal([]any{message}, stream.sent)
	s.Equal([]any{message}, stream.received)
}

func (s *streamSuite) TestFailpointInstalledAfterStreamOpens() {
	for _, tc := range []struct {
		key     failpoint.FaultKey
		message func(grpc.ServerStream, any) error
	}{
		{failpointgrpc.StreamSend.Before(), grpc.ServerStream.SendMsg},
		{failpointgrpc.StreamRecv.After(), grpc.ServerStream.RecvMsg},
	} {
		s.Run(tc.key.Name(), func(s *streamSuite) {
			registry := failpoint.NewRegistry()
			stream := &fakeStream{ctx: s.Context()}
			injected := errors.New("injected")
			scope := func(string, any) failpoint.Scope {
				s.True(registry.Configured(), "scope computed for an unconfigured registry")
				return nil
			}
			s.NoError(onStream(registry, scope, stream, func(ss grpc.ServerStream) error {
				s.NoError(tc.message(ss, "first"))
				failpointtest.Inject(s.T(), registry, tc.key).Return(injected)
				s.ErrorIs(tc.message(ss, "second"), injected)
				return nil
			}))
		})
	}
}

func (s *streamSuite) TestAfterKeyOfFailpointsAddressedAtTheStartOfTheSend() {
	registry := failpoint.NewRegistry()
	// An unrelated failpoint makes the registry configured, which must not change what the send sees.
	failpointtest.Inject(s.T(), registry, failpointgrpc.StreamRecv.Before(), failpointtest.MayNotFire())
	after := failpoint.New(failpointgrpc.StreamSend.After())
	after.Return(errors.New("injected"))
	stream := &fakeStream{ctx: s.Context(), onSend: func() { registry.Set(after, failpoint.AnyScope) }}
	s.NoError(onStream(registry, nil, stream, func(ss grpc.ServerStream) error {
		s.NoError(ss.SendMsg("registered during the send"))
		s.Zero(after.TotalFires())
		s.Error(ss.SendMsg("registered before the send"))
		return nil
	}))
}

func (s *streamSuite) TestRecvScopeDoesNotOutliveTheRegistrations() {
	tenant := failpoint.NewDimension("tenant")
	scope := func(_ string, message any) failpoint.Scope {
		if message == nil || *message.(*string) == "" {
			return nil
		}
		return failpoint.Scope{tenant.Is(*message.(*string))}
	}
	registry := failpoint.NewRegistry()
	remove := registry.Set(failpoint.New(failpointgrpc.StreamSend.Before()), failpoint.AnyScope)
	messages := []string{"first", "second"}
	stream := &fakeStream{ctx: s.Context(), recv: func(message any) error {
		*message.(*string) = messages[0]
		messages = messages[1:]
		return nil
	}}
	s.NoError(onStream(registry, scope, stream, func(ss grpc.ServerStream) error {
		destination := new("")
		s.NoError(ss.RecvMsg(destination))
		s.Equal(failpoint.Scope{tenant.Is("first")}, failpoint.ScopeFrom(ss.Context()))
		// A message that arrives without a registration has no scope, and does not keep the last one.
		remove()
		s.NoError(ss.RecvMsg(destination))
		s.Empty(failpoint.ScopeFrom(ss.Context()))
		return nil
	}))
}

func (s *streamSuite) TestSendFaults() {
	injected := errors.New("injected")
	message := new("message")

	s.Run("before drops the message", func(s *streamSuite) {
		registry := failpoint.NewRegistry()
		failpointtest.Inject(s.T(), registry, failpointgrpc.StreamSend.Before()).CallWith(func(_ context.Context, got *string) error {
			s.Same(message, got)
			return injected
		})
		stream := &fakeStream{ctx: s.Context()}
		s.NoError(onStream(registry, nil, stream, func(ss grpc.ServerStream) error {
			s.ErrorIs(ss.SendMsg(message), injected)
			return nil
		}))
		s.Empty(stream.sent)
	})

	s.Run("after replaces the result of a message that went out", func(s *streamSuite) {
		registry := failpoint.NewRegistry()
		sendErr := errors.New("send")
		failpointtest.Inject(s.T(), registry, failpointgrpc.StreamSend.After()).CallWith(func(_ context.Context, result failpoint.Result[struct{}]) error {
			s.Equal(failpoint.Result[struct{}]{Request: message, Err: sendErr}, result)
			return injected
		})
		stream := &fakeStream{ctx: s.Context(), sendErr: sendErr}
		s.NoError(onStream(registry, nil, stream, func(ss grpc.ServerStream) error {
			s.ErrorIs(ss.SendMsg(message), injected)
			return nil
		}))
		s.Equal([]any{message}, stream.sent)
	})
}

func (s *streamSuite) TestRecvFaults() {
	injected := errors.New("injected")
	message := new("message")

	s.Run("before does not wait for a message", func(s *streamSuite) {
		registry := failpoint.NewRegistry()
		failpointtest.Inject(s.T(), registry, failpointgrpc.StreamRecv.Before()).Return(injected)
		stream := &fakeStream{ctx: s.Context()}
		s.NoError(onStream(registry, nil, stream, func(ss grpc.ServerStream) error {
			s.ErrorIs(ss.RecvMsg(message), injected)
			return nil
		}))
		s.Empty(stream.received)
	})

	s.Run("after replaces the result of a message that arrived", func(s *streamSuite) {
		registry := failpoint.NewRegistry()
		failpointtest.Inject(s.T(), registry, failpointgrpc.StreamRecv.After()).Return(injected)
		stream := &fakeStream{ctx: s.Context()}
		s.NoError(onStream(registry, nil, stream, func(ss grpc.ServerStream) error {
			s.ErrorIs(ss.RecvMsg(message), injected)
			return nil
		}))
		s.Equal([]any{message}, stream.received)
	})
}

func (s *streamSuite) TestDeadlineInterruptsFault() {
	for _, key := range []failpoint.FaultKey{failpointgrpc.StreamSend.Before(), failpointgrpc.StreamRecv.After()} {
		s.Run(key.Name(), func(s *streamSuite) {
			s.Synctest(func(s *streamSuite) {
				registry := failpoint.NewRegistry()
				failpointtest.Inject(s.T(), registry, key).Pause(time.Minute)
				ctx, cancel := context.WithTimeout(s.Context(), time.Second)
				defer cancel()
				s.NoError(onStream(registry, nil, &fakeStream{ctx: ctx}, func(ss grpc.ServerStream) error {
					if key == failpointgrpc.StreamSend.Before() {
						s.ErrorIs(ss.SendMsg("message"), context.DeadlineExceeded)
					} else {
						s.ErrorIs(ss.RecvMsg("message"), context.DeadlineExceeded)
					}
					return nil
				}))
			})
		})
	}
}

func (s *streamSuite) TestScopeIsPerMessageAndMethod() {
	registry := failpoint.NewRegistry()
	tenant := failpoint.NewDimension("tenant")
	failpointtest.Inject(s.T(), registry, failpointgrpc.StreamSend.Before(), failpointtest.Scoped(tenant.Matches("target"))).Return(errors.New("injected"))

	scope := func(method string, message any) failpoint.Scope {
		s.Equal(streamMethod, method)
		return failpoint.Scope{tenant.Is(*message.(*string))}
	}
	stream := &fakeStream{ctx: s.Context()}
	s.NoError(onStream(registry, scope, stream, func(ss grpc.ServerStream) error {
		s.Error(ss.SendMsg(new("target")))
		s.NoError(ss.SendMsg(new("other")))
		return nil
	}))
	s.Len(stream.sent, 1)
}

func (s *streamSuite) TestRecvScopeAndTheEndOfTheStream() {
	injected := errors.New("injected")
	tenant := failpoint.NewDimension("tenant")
	// The destination is empty until a receive fills it in.
	scope := func(_ string, message any) failpoint.Scope {
		if message == nil || *message.(*string) == "" {
			return nil
		}
		return failpoint.Scope{tenant.Is(*message.(*string))}
	}
	playback := func(messages ...string) func(any) error {
		return func(message any) error {
			if len(messages) == 0 {
				return io.EOF
			}
			*message.(*string) = messages[0]
			messages = messages[1:]
			return nil
		}
	}

	s.Run("after has the scope of the message that arrived", func(s *streamSuite) {
		registry := failpoint.NewRegistry()
		failpointtest.Inject(s.T(), registry, failpointgrpc.StreamRecv.After(), failpointtest.Scoped(tenant.Matches("target"))).Return(injected)
		stream := &fakeStream{ctx: s.Context(), recv: playback("other", "target", "other")}
		destination := new("")
		var scopedMessages []string
		countedScope := func(method string, message any) failpoint.Scope {
			if message != nil {
				scopedMessages = append(scopedMessages, *message.(*string))
			}
			return scope(method, message)
		}
		s.NoError(onStream(registry, countedScope, stream, func(ss grpc.ServerStream) error {
			s.NoError(ss.RecvMsg(destination))
			s.Equal(failpoint.Scope{tenant.Is("other")}, failpoint.ScopeFrom(ss.Context()))
			s.ErrorIs(ss.RecvMsg(destination), injected)
			// The destination still holds the previous message, which does not decide the scope of the next.
			s.NoError(ss.RecvMsg(destination))
			return nil
		}))
		s.Equal([]string{"other", "target", "other"}, scopedMessages)
	})

	s.Run("a failed receive leaves the previous message in the destination", func(s *streamSuite) {
		registry := failpoint.NewRegistry()
		after := failpointtest.Inject(s.T(), registry, failpointgrpc.StreamRecv.After(),
			failpointtest.Scoped(tenant.Matches("target")), failpointtest.MayNotFire())
		after.Return(injected)
		recvErr := errors.New("recv")
		stream := &fakeStream{ctx: s.Context(), recvErr: recvErr}
		s.NoError(onStream(registry, scope, stream, func(ss grpc.ServerStream) error {
			s.ErrorIs(ss.RecvMsg(new("target")), recvErr)
			return nil
		}))
		s.Zero(after.TotalFires())
	})

	s.Run("a clean end of the stream is not replaced", func(s *streamSuite) {
		registry := failpoint.NewRegistry()
		// The key after the receive must not fire for the end of the stream, so the test allows that.
		failpointtest.Inject(s.T(), registry, failpointgrpc.StreamRecv.After(), failpointtest.MayNotFire()).Return(injected)
		stream := &fakeStream{ctx: s.Context(), recv: playback()}
		s.NoError(onStream(registry, scope, stream, func(ss grpc.ServerStream) error {
			s.Equal(io.EOF, ss.RecvMsg(new("")))
			return nil
		}))
	})
}
