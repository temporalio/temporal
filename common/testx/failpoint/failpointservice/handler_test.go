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
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var (
	testFault  = failpoint.NewFaultKey("remote.fault", "A remote fault.", failpoint.ExactOnly)
	testSwitch = failpoint.NewSwitch("remote.switch", "A remote switch.")
	testError  = failpoint.DeclareError("remote.error", errors.New("a declared error"))

	namespaceID = failpoint.NewDimension("namespaceID")
	shardID     = failpoint.NewDimension("shardID")
	endpoint    = failpoint.NewDimension("endpoint")

	testDimensions = map[string]failpoint.Dimension{"namespaceID": namespaceID, "shardID": shardID, "endpoint": endpoint}
)

type controllerSuite struct {
	parallelsuite.Suite[*controllerSuite]
}

func TestControllerSuite(t *testing.T) {
	parallelsuite.Run(t, &controllerSuite{})
}

func (s *controllerSuite) TestValidation() {
	fault := &failpointservicev1.Target{Key: testFault.Name()}
	for _, tc := range []struct {
		name                    string
		target                  *failpointservicev1.Target
		recurrence              failpointservicev1.FailpointRecurrence
		errorName, errorMessage *wrapperspb.StringValue
		code                    codes.Code
		message                 string
	}{
		{name: "unknown key", target: &failpointservicev1.Target{Key: "remote.unknown"}, code: codes.NotFound, message: testFault.Name()},
		{name: "missing key", code: codes.InvalidArgument, message: "key is required"},
		{name: "wrong kind", target: &failpointservicev1.Target{Key: testSwitch.Name()}, code: codes.InvalidArgument, message: "requires a fault key"},
		{name: "unknown scope", target: &failpointservicev1.Target{Key: testFault.Name(), Scope: map[string]string{"cluster": "a"}}, code: codes.InvalidArgument, message: "known dimensions: endpoint, namespaceID, shardID"},
		{name: "oversize scope", target: &failpointservicev1.Target{Key: testFault.Name(), Scope: map[string]string{"namespaceID": strings.Repeat("a", maxScopeBytes)}}, code: codes.InvalidArgument, message: "scope exceeds"},
		{name: "empty scope value", target: &failpointservicev1.Target{Key: testFault.Name(), Scope: map[string]string{"namespaceID": ""}}, code: codes.InvalidArgument, message: "empty value"},
		{name: "unspecified recurrence", target: fault, errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "unknown recurrence", target: fault, recurrence: failpointservicev1.FailpointRecurrence(42), errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "no error", target: fault, recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, code: codes.InvalidArgument, message: "exactly one"},
		{name: "both errors", target: fault, recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, errorName: wrapperspb.String("remote.error"), errorMessage: wrapperspb.String(""), code: codes.InvalidArgument, message: "exactly one"},
		{name: "unknown error", target: fault, recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, errorName: wrapperspb.String("remote.unknown"), code: codes.InvalidArgument, message: "known errors: remote.error"},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			registry := failpoint.NewRegistry()
			_, err := New(registry, WithDimensions(testDimensions)).InjectReturn(s.Context(), &failpointservicev1.InjectReturnRequest{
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
		s.Run(tc.name, func(s *controllerSuite) {
			_, err := New(failpoint.NewRegistry(), WithDimensions(testDimensions)).InjectPause(s.Context(), &failpointservicev1.InjectPauseRequest{
				Target: fault, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, Duration: tc.duration,
			})
			s.Equal(codes.InvalidArgument, status.Code(err))
		})
	}
}

func (s *controllerSuite) TestRulesSeedPrecision() {
	set, err := parseRules(testDimensions, `{"seed":18446744073709551615,"rules":[]}`)
	s.NoError(err)
	s.Equal(uint64(math.MaxUint64), set.Seed)
}

func (s *controllerSuite) TestAwaitBlockCanceled() {
	handler := New(failpoint.NewRegistry(), WithDimensions(testDimensions))
	target := &failpointservicev1.Target{Key: testFault.Name()}
	_, err := handler.InjectBlock(s.Context(), &failpointservicev1.InjectBlockRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.NoError(err)

	ctx, cancel := context.WithCancel(s.Context())
	cancel()
	_, err = handler.AwaitBlock(ctx, &failpointservicev1.AwaitBlockRequest{Target: target})
	s.Equal(codes.Canceled, status.Code(err))
}

func (s *controllerSuite) TestRegistrationLimitAndRetirement() {
	registry := failpoint.NewRegistry()
	controller := New(registry, WithDimensions(testDimensions))
	ctx := s.Context()
	request := &failpointservicev1.InjectReturnRequest{
		Target:       &failpointservicev1.Target{Key: testFault.Name()},
		Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
		ErrorMessage: wrapperspb.String("injected"),
	}
	for i := range maxRegistrations {
		request.Target.Scope = map[string]string{"shardID": fmt.Sprint(i)}
		_, err := controller.InjectReturn(ctx, request)
		s.NoError(err)
	}
	// Replacing an existing registration uses the same slot.
	_, err := controller.InjectReturn(ctx, request)
	s.NoError(err)
	request.Target.Scope = nil
	_, err = controller.InjectReturn(ctx, request)
	s.Equal(codes.ResourceExhausted, status.Code(err))

	for i := range maxRegistrations {
		s.EqualError(testFault.Fail(ctx, registry, shardID.Is(fmt.Sprint(i))), "injected")
	}
	s.False(registry.Configured())
	_, err = controller.InjectReturn(ctx, request)
	s.NoError(err)
}

func (s *controllerSuite) TestOnceBlockRetiredAfterCancellation() {
	registry := failpoint.NewRegistry()
	controller := New(registry, WithDimensions(testDimensions))
	target := &failpointservicev1.Target{Key: testFault.Name()}
	_, err := controller.InjectBlock(s.Context(), &failpointservicev1.InjectBlockRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
	})
	s.NoError(err)
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- testFault.Fail(ctx, registry) }()
	_, err = controller.AwaitBlock(s.Context(), &failpointservicev1.AwaitBlockRequest{Target: target})
	s.NoError(err)
	s.True(registry.Configured())
	s.NoError(testFault.Fail(s.Context(), registry))

	cancel()
	s.ErrorIs(s.Rcv(done), context.Canceled)
	s.False(registry.Configured())
}

func (s *controllerSuite) TestAnotherSourceOwnsNonemptyRules() {
	registry := failpoint.NewRegistry()
	rules := failpoint.NewRuleController(registry, testDimensions)
	_, err := rules.ApplyConfig(map[string]any{
		"rules": []any{map[string]any{"key": testSwitch.Name(), "activationProbability": 1, "fireProbability": 1}},
	})
	s.NoError(err)
	controller := New(registry, WithDimensions(testDimensions), WithRules(rules))
	ctx := s.Context()
	_, err = controller.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{})
	s.Equal(codes.FailedPrecondition, status.Code(err))
	s.True(testSwitch.Trip(s.Context(), registry))

	_, err = rules.ApplyConfig(nil)
	s.NoError(err)
	s.False(registry.Configured())
	request := &failpointservicev1.ApplyRulesRequest{
		RulesJson: `{"rules":[{"key":"remote.switch","activationProbability":1,"fireProbability":1}]}`,
	}
	_, err = controller.ApplyRules(ctx, request)
	s.NoError(err)
	s.True(testSwitch.Trip(s.Context(), registry))

	controller.Close()
	_, err = controller.ApplyRules(ctx, request)
	s.Equal(codes.Unavailable, status.Code(err))
}

func (s *controllerSuite) TestLimits() {
	registry := failpoint.NewRegistry()
	controller := New(registry, WithDimensions(testDimensions))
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
	rules := strings.Repeat(`{"key":"remote.switch","activationProbability":1,"fireProbability":1},`, maxRules+1)
	_, err = controller.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{RulesJson: `{"rules":[` + strings.TrimSuffix(rules, ",") + `]}`})
	s.Equal(codes.InvalidArgument, status.Code(err))
	s.ErrorContains(err, "at most")
}

func (s *controllerSuite) TestAwaitBlockIsBounded() {
	controller := New(failpoint.NewRegistry(), WithDimensions(testDimensions))
	target := &failpointservicev1.Target{Key: testFault.Name()}
	_, err := controller.InjectBlock(s.Context(), &failpointservicev1.InjectBlockRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.NoError(err)

	ctx, cancel := context.WithCancel(s.Context())
	var waiting sync.WaitGroup
	for range maxAwaiting {
		waiting.Go(func() { _, _ = controller.AwaitBlock(ctx, &failpointservicev1.AwaitBlockRequest{Target: target}) })
	}
	s.AwaitTrue(func() bool { return len(controller.awaiting) == maxAwaiting })
	_, err = controller.AwaitBlock(s.Context(), &failpointservicev1.AwaitBlockRequest{Target: target})
	s.Equal(codes.ResourceExhausted, status.Code(err))

	cancel()
	s.Join(&waiting)
	s.AwaitTrue(func() bool { return len(controller.awaiting) == 0 })
}

func (s *controllerSuite) TestRetryOfARequestDoesNotArmTwice() {
	registry := failpoint.NewRegistry()
	controller := New(registry, WithDimensions(testDimensions))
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

func (s *controllerSuite) TestRequestLogForgetsTheOldestIDs() {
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

func (s *controllerSuite) TestListReportsTheRecurrenceOfLocalRegistrations() {
	for _, tc := range []struct {
		name       string
		option     failpoint.Option
		recurrence failpointservicev1.FailpointRecurrence
		remaining  int32
	}{
		{"once", failpoint.Once, failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE, 1},
		{"times", failpoint.Times(3), failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_TIMES, 3},
		{"always", nil, failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, 0},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			registry := failpoint.NewRegistry()
			controller := New(registry, WithDimensions(testDimensions))
			fp := failpoint.New(testFault)
			if tc.option == nil {
				fp.Return(errors.New("local"))
			} else {
				fp.Return(errors.New("local"), tc.option)
			}
			registry.Set(fp, failpoint.AnyScope)
			defer fp.Disable()

			var info *failpointservicev1.FailpointInfo
			token := ""
			for info == nil {
				page, err := controller.ListFailpoints(s.Context(), &failpointservicev1.ListFailpointsRequest{PageSize: 100, PageToken: token})
				s.NoError(err)
				for _, candidate := range page.GetFailpoints() {
					if candidate.GetKey() == testFault.Name() {
						info = candidate
					}
				}
				if token = page.GetNextPageToken(); token == "" {
					break
				}
			}
			s.NotNil(info)
			s.Len(info.GetRegistrations(), 1)
			s.Equal(tc.recurrence, info.GetRegistrations()[0].GetRecurrence())
			s.Equal(tc.remaining, info.GetRegistrations()[0].GetRemainingFires())
		})
	}
}

func (s *controllerSuite) TestDimensionsAreNotAliased() {
	s.Panics(func() {
		WithDimensions(map[string]failpoint.Dimension{"tenant": failpoint.NewDimension("customer")})
	})
	s.NotPanics(func() { WithDimensions(testDimensions) })
}

type stubRules struct{ err error }

func (r stubRules) ApplyRemote(failpoint.RuleSet) error { return r.err }
func (stubRules) CloseRemote()                          {}

func (s *controllerSuite) TestApplyRulesKeepsTheStatusOfTheWriter() {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"owned", failpoint.ErrRulesOwned, codes.FailedPrecondition},
		{"closed", failpoint.ErrRulesClosed, codes.Unavailable},
		{"invalid", fmt.Errorf("%w: bad", failpoint.ErrInvalidRules), codes.InvalidArgument},
		{"status", status.Error(codes.Unavailable, "backing store"), codes.Unavailable},
		{"canceled", context.Canceled, codes.Canceled},
		{"unknown", errors.New("disk full"), codes.Internal},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			controller := New(failpoint.NewRegistry(), WithDimensions(testDimensions), WithRules(stubRules{err: tc.err}))
			_, err := controller.ApplyRules(s.Context(), &failpointservicev1.ApplyRulesRequest{})
			s.Equal(tc.code, status.Code(err))
		})
	}
}
