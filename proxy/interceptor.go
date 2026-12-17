package proxy

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// statusDetailTypes are the error status details that can hold payloads or failures. It mirrors
// the payloadTypes and failureTypes lists of api-go's proxy package, which are identical.
var statusDetailTypes = []string{
	"temporal.api.errordetails.v1.QueryFailedFailure",
	"temporal.api.errordetails.v1.MultiOperationExecutionFailure",
}

// VisitorInterceptorOptions configures the visitor interceptors. A nil field disables visiting
// in that direction.
type VisitorInterceptorOptions struct {
	// Outbound visits requests before they are sent.
	Outbound *VisitOptions
	// Inbound visits responses, and the details of error statuses, after they are received.
	Inbound *VisitOptions
}

func (o VisitorInterceptorOptions) validate() error {
	if o.Outbound != nil {
		if err := o.Outbound.validate(); err != nil {
			return fmt.Errorf("outbound: %w", err)
		}
	}
	if o.Inbound != nil {
		if err := o.Inbound.validate(); err != nil {
			return fmt.Errorf("inbound: %w", err)
		}
	}
	return nil
}

// NewVisitorInterceptor returns a unary client interceptor that visits AdminService requests
// with opts.Outbound and responses, including the details of error statuses, with opts.Inbound.
// The response is visited with the namespace ID and archetype of its request.
//
// It fails closed: with a direction enabled, a call fails if Visit rejects its messages, which it
// does for everything but AdminService and public API messages. That includes gRPC health checks
// and other server services, so use a connection that only carries AdminService calls. Requests are changed in place, so a retry that reuses the same
// request object visits it twice.
func NewVisitorInterceptor(opts VisitorInterceptorOptions) (grpc.UnaryClientInterceptor, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		callOpts ...grpc.CallOption,
	) error {
		// The response is visited with the request's namespace and archetype, since a response
		// such as DescribeMutableStateResponse can't always be typed on its own.
		replyCtx := ctx
		if reqMsg, ok := req.(proto.Message); ok {
			if opts.Outbound != nil {
				if err := Visit(ctx, reqMsg, *opts.Outbound); err != nil {
					return err
				}
			}
			namespaceID, hasNamespace, archetypeID := requestHints(reqMsg)
			if hasNamespace {
				replyCtx = WithNamespaceID(replyCtx, namespaceID)
			}
			// withArchetypeID leaves the context unchanged for a zero ID.
			replyCtx = withArchetypeID(replyCtx, archetypeID)
		}

		err := invoker(ctx, method, req, reply, cc, callOpts...)
		if opts.Inbound == nil {
			return err
		}
		if s, ok := status.FromError(err); ok && err != nil {
			// Payloads can end up in the details of an error status, so visit those too.
			err = visitStatusDetails(replyCtx, s, *opts.Inbound)
		}
		if replyMsg, ok := reply.(proto.Message); ok {
			if visitErr := Visit(replyCtx, replyMsg, *opts.Inbound); visitErr != nil {
				// As in api-go, a visit error wins over the RPC error.
				err = visitErr
			}
		}
		return err
	}, nil
}

// visitStatusDetails visits the details of s that can hold payloads or failures, and returns the
// status as an error with the visited details. A visit error is returned instead.
func visitStatusDetails(ctx context.Context, s *status.Status, opts VisitOptions) error {
	sp := s.Proto()
	w := newWalker(opts)
	for _, detail := range sp.GetDetails() {
		if !slices.Contains(statusDetailTypes, string(detail.MessageName())) {
			continue
		}
		if err := w.visitAny(ctx, nil, detail); err != nil {
			return err
		}
	}
	return status.ErrorProto(sp)
}

// NewVisitorStreamInterceptor returns a stream client interceptor that visits sent messages with
// opts.Outbound and received messages with opts.Inbound. A visit error ends the stream.
//
// Like NewVisitorInterceptor it fails closed: with a direction enabled, a stream fails if Visit
// rejects its messages, so use a connection that only carries AdminService calls. Sent
// messages are changed in place.
func NewVisitorStreamInterceptor(opts VisitorInterceptorOptions) (grpc.StreamClientInterceptor, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	return func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		callOpts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		// The stream gets its own context so a visit error can end it. A caller that sees an
		// error from SendMsg or RecvMsg treats the stream as done and won't cancel it itself.
		ctx, cancel := context.WithCancel(ctx)
		cs, err := streamer(ctx, desc, cc, method, callOpts...)
		if err != nil {
			cancel()
			return nil, err
		}
		return &visitingClientStream{ClientStream: cs, ctx: ctx, cancel: cancel, opts: opts}, nil
	}, nil
}

// visitingClientStream visits each message sent or received on a client stream. Stream messages
// carry their own namespace and archetype fields, so no request hints are seeded.
type visitingClientStream struct {
	grpc.ClientStream
	ctx context.Context
	// cancel ends the underlying stream. It's called on a visit error, and when RecvMsg fails,
	// which means the stream is over, so the derived context is released.
	cancel context.CancelFunc
	opts   VisitorInterceptorOptions
}

// SendMsg visits m with the outbound options before sending it. A visit error cancels the
// stream, so a following RecvMsg returns its status as the gRPC contract expects.
func (s *visitingClientStream) SendMsg(m any) error {
	if msg, ok := m.(proto.Message); ok && s.opts.Outbound != nil {
		if err := Visit(s.ctx, msg, *s.opts.Outbound); err != nil {
			s.cancel()
			return err
		}
	}
	return s.ClientStream.SendMsg(m)
}

// RecvMsg receives m and visits it with the inbound options. Any error, from the stream or the
// visit, cancels the stream.
func (s *visitingClientStream) RecvMsg(m any) error {
	if err := s.ClientStream.RecvMsg(m); err != nil {
		s.cancel()
		return err
	}
	if msg, ok := m.(proto.Message); ok && s.opts.Inbound != nil {
		if err := Visit(s.ctx, msg, *s.opts.Inbound); err != nil {
			s.cancel()
			return err
		}
	}
	return nil
}
