package failpointservice

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var testFault = failpoint.NewFaultKey("remote.fault", "A remote fault.", failpoint.ExactOnly)

type handlerSuite struct {
	parallelsuite.Suite[*handlerSuite]
}

func TestHandlerSuite(t *testing.T) {
	parallelsuite.Run(t, &handlerSuite{})
}

func (s *handlerSuite) TestWireValidation() {
	fault := &failpointservicev1.Target{Key: testFault.Name()}
	for _, tc := range []struct {
		name                    string
		target                  *failpointservicev1.Target
		recurrence              failpointservicev1.FailpointRecurrence
		errorName, errorMessage *wrapperspb.StringValue
		code                    codes.Code
		message                 string
	}{
		{name: "unspecified recurrence", target: fault, errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "unknown recurrence", target: fault, recurrence: failpointservicev1.FailpointRecurrence(42), errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "no error", target: fault, recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, code: codes.InvalidArgument, message: "exactly one"},
		{name: "both errors", target: fault, recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, errorName: wrapperspb.String("remote.error"), errorMessage: wrapperspb.String(""), code: codes.InvalidArgument, message: "exactly one"},
	} {
		s.Run(tc.name, func(s *handlerSuite) {
			registry := failpoint.NewRegistry()
			_, err := New(registry).InjectReturn(s.Context(), &failpointservicev1.InjectReturnRequest{
				Target: tc.target, Recurrence: tc.recurrence, ErrorName: tc.errorName, ErrorMessage: tc.errorMessage,
			})
			s.Equal(tc.code, status.Code(err))
			s.ErrorContains(err, tc.message)
			s.False(registry.Configured())
		})
	}

	for _, tc := range []struct {
		name     string
		duration *durationpb.Duration
	}{
		{name: "missing"},
		{name: "negative", duration: durationpb.New(-time.Second)},
		{name: "invalid nanos", duration: &durationpb.Duration{Nanos: 1_000_000_000}},
		{name: "overflow", duration: &durationpb.Duration{Seconds: 10_000_000_000}},
	} {
		s.Run(tc.name, func(s *handlerSuite) {
			_, err := New(failpoint.NewRegistry()).InjectPause(s.Context(), &failpointservicev1.InjectPauseRequest{
				Target: fault, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, Duration: tc.duration,
			})
			s.Equal(codes.InvalidArgument, status.Code(err))
		})
	}
}

func (s *handlerSuite) TestRulesSeedPrecision() {
	set, err := parseRules(`{"seed":18446744073709551615,"rules":[]}`)
	s.NoError(err)
	s.Equal(uint64(math.MaxUint64), *set.Seed)
}

func (s *handlerSuite) TestMessageSizeLimits() {
	registry := failpoint.NewRegistry()
	controller := New(registry)
	ctx := s.Context()
	target := &failpointservicev1.Target{Key: testFault.Name()}
	long := strings.Repeat("a", maxMessageBytes+1)

	_, err := controller.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, ErrorMessage: wrapperspb.String(long),
	})
	s.Equal(codes.InvalidArgument, status.Code(err))
	_, err = controller.InjectPanic(ctx, &failpointservicev1.InjectPanicRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, Message: long,
	})
	s.Equal(codes.InvalidArgument, status.Code(err))
	s.False(registry.Configured())

	_, err = controller.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{RulesJson: `{"rules":[],"padding":"` + strings.Repeat("a", maxRulesBytes) + `"}`})
	s.Equal(codes.InvalidArgument, status.Code(err))
}

func (s *handlerSuite) TestAwaitBlockIsBounded() {
	controller := New(failpoint.NewRegistry())
	target := &failpointservicev1.Target{Key: testFault.Name()}
	_, err := controller.InjectBlock(s.Context(), &failpointservicev1.InjectBlockRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.NoError(err)

	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	var waiting sync.WaitGroup
	errs := make(chan error, maxAwaiting)
	for range maxAwaiting {
		waiting.Go(func() {
			_, err := controller.AwaitBlock(ctx, &failpointservicev1.AwaitBlockRequest{Target: target})
			errs <- err
		})
	}
	s.AwaitTrue(func() bool { return len(controller.awaiting) == maxAwaiting })
	_, err = controller.AwaitBlock(s.Context(), &failpointservicev1.AwaitBlockRequest{Target: target})
	s.Equal(codes.ResourceExhausted, status.Code(err))

	cancel()
	s.Join(&waiting)
	for range maxAwaiting {
		s.Equal(codes.Canceled, status.Code(s.Rcv(errs)))
	}
	s.AwaitTrue(func() bool { return len(controller.awaiting) == 0 })
}

func (s *handlerSuite) TestRetryOfARequestDoesNotArmTwice() {
	registry := failpoint.NewRegistry()
	controller := New(registry)
	ctx := s.Context()
	request := &failpointservicev1.InjectReturnRequest{
		Target:       &failpointservicev1.Target{Key: testFault.Name()},
		Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
		ErrorMessage: wrapperspb.String("injected"),
		RequestId:    "request-1",
	}
	_, err := controller.InjectReturn(ctx, request)
	s.NoError(err)
	s.EqualError(testFault.Fail(ctx, registry), "injected")
	s.False(registry.Configured())

	// The response of the first request was lost, so the client sends it again. The one-shot is spent.
	_, err = controller.InjectReturn(ctx, request)
	s.NoError(err)
	s.NoError(testFault.Fail(ctx, registry), "the retry armed the failpoint again")

	// Another ID is another injection, and so is a request without one.
	request.RequestId = "request-2"
	_, err = controller.InjectReturn(ctx, request)
	s.NoError(err)
	s.EqualError(testFault.Fail(ctx, registry), "injected")
	request.RequestId = ""
	for range 2 {
		_, err = controller.InjectReturn(ctx, request)
		s.NoError(err)
		s.EqualError(testFault.Fail(ctx, registry), "injected")
	}

	// A request that failed is not remembered, so its retry can succeed.
	bad := &failpointservicev1.InjectReturnRequest{Target: request.Target, RequestId: "request-3"}
	_, err = controller.InjectReturn(ctx, bad)
	s.Equal(codes.InvalidArgument, status.Code(err))
	bad.Recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE
	bad.ErrorMessage = wrapperspb.String("now valid")
	_, err = controller.InjectReturn(ctx, bad)
	s.NoError(err)
}

func (s *handlerSuite) TestRequestLogForgetsTheOldestIDs() {
	var log requestLog
	runs := 0
	for i := range maxRequestIDs + 1 {
		s.NoError(log.once("m", fmt.Sprint(i), func() error { runs++; return nil }))
	}
	s.NoError(log.once("m", "1", func() error { runs++; return nil }))
	s.Equal(maxRequestIDs+1, runs, "a recent ID is remembered")
	s.NoError(log.once("m", "0", func() error { runs++; return nil }))
	s.Equal(maxRequestIDs+2, runs, "the oldest ID is forgotten")
}

func (s *handlerSuite) TestControlStatus() {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"unknown key", failpointcontrol.ErrNotFound, codes.NotFound},
		{"invalid argument", failpointcontrol.ErrInvalidArgument, codes.InvalidArgument},
		{"process owned", failpointcontrol.ErrProcessOwned, codes.FailedPrecondition},
		{"limit", failpointcontrol.ErrLimit, codes.ResourceExhausted},
		{"closing", failpointcontrol.ErrClosed, codes.Unavailable},
		{"no block", failpoint.ErrNotBlocked, codes.FailedPrecondition},
		{"owned", failpoint.ErrRulesOwned, codes.FailedPrecondition},
		{"closed", failpoint.ErrRulesClosed, codes.Unavailable},
		{"invalid", fmt.Errorf("%w: bad", failpoint.ErrInvalidRules), codes.InvalidArgument},
		{"status", status.Error(codes.Unavailable, "backing store"), codes.Unavailable},
		{"canceled", context.Canceled, codes.Canceled},
		{"deadline", context.DeadlineExceeded, codes.DeadlineExceeded},
		{"unknown", errors.New("disk full"), codes.Internal},
	} {
		s.Run(tc.name, func(s *handlerSuite) {
			err := controlStatus(tc.err)
			s.Equal(tc.code, status.Code(err))
			message := tc.err.Error()
			if original, ok := status.FromError(tc.err); ok {
				message = original.Message()
			}
			s.Equal(message, status.Convert(err).Message())
		})
	}
}

func (s *handlerSuite) TestTargetValidationPrecedesWireErrors() {
	handler := New(failpoint.NewRegistry())
	_, err := handler.InjectReturn(s.Context(), &failpointservicev1.InjectReturnRequest{
		Target: &failpointservicev1.Target{Key: "unknown"},
	})
	s.Equal(codes.NotFound, status.Code(err))
	s.ErrorContains(err, `unknown failpoint "unknown"`)

	_, err = handler.InjectReturn(s.Context(), &failpointservicev1.InjectReturnRequest{
		Target:       &failpointservicev1.Target{Key: testFault.Name()},
		Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
		ErrorMessage: wrapperspb.String(strings.Repeat("a", maxMessageBytes+1)),
	})
	s.Equal(codes.InvalidArgument, status.Code(err))
	s.ErrorContains(err, "an error name or message exceeds")
}
