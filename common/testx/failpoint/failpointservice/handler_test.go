package failpointservice

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/failpoint/failpointtest"
	controlstatus "go.temporal.io/testx/failpoint/internal/status"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var (
	testFault        = failpoint.NewFaultKey("remote.fault", "A remote fault.", failpoint.ExactOnly)
	configuredSwitch = failpoint.NewSwitch("remote.configured", "A switch controlled by configured rules.")
)

type handlerSuite struct {
	parallelsuite.Suite[*handlerSuite]
}

func TestHandlerSuite(t *testing.T) {
	parallelsuite.Run(t, &handlerSuite{})
}

func (s *handlerSuite) TestWireValidation() {
	fault := &failpointservicev1.Target{Key: testFault.Name()}
	namedError := &failpointservicev1.InjectReturnRequest_ErrorName{ErrorName: "remote.error"}
	for _, tc := range []struct {
		name    string
		request *failpointservicev1.InjectReturnRequest
		code    codes.Code
		message string
	}{
		{
			name:    "unknown key before recurrence",
			request: &failpointservicev1.InjectReturnRequest{Target: &failpointservicev1.Target{Key: "unknown"}},
			code:    codes.NotFound,
			message: "unknown failpoint",
		},
		{
			name:    "unspecified recurrence",
			request: &failpointservicev1.InjectReturnRequest{Target: fault, Error: namedError},
			code:    codes.InvalidArgument,
			message: "ONCE or ALWAYS",
		},
		{
			name: "unknown recurrence",
			request: &failpointservicev1.InjectReturnRequest{
				Target: fault, Error: namedError, Recurrence: failpointservicev1.FailpointRecurrence(42),
			},
			code:    codes.InvalidArgument,
			message: "ONCE or ALWAYS",
		},
		{
			name: "missing error",
			request: &failpointservicev1.InjectReturnRequest{
				Target: fault, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
			},
			code:    codes.InvalidArgument,
			message: "set exactly one of error_name and error_message",
		},
	} {
		s.Run(tc.name, func(s *handlerSuite) {
			registry := failpointtest.NewRegistry(s.T())
			_, err := New(registry).InjectReturn(s.Context(), tc.request)
			s.Equal(tc.code, status.Code(err))
			cause := failpointcontrol.ErrInvalidArgument
			if tc.code == codes.NotFound {
				cause = failpointcontrol.ErrNotFound
			}
			s.ErrorIs(controlstatus.Decode(err), cause)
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
			_, err := New(failpointtest.NewRegistry(s.T())).InjectPause(s.Context(), &failpointservicev1.InjectPauseRequest{
				Target: fault, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, Duration: tc.duration,
			})
			s.Equal(codes.InvalidArgument, status.Code(err))
		})
	}

	s.Run("maximum duration", func(s *handlerSuite) {
		maximum := time.Duration(math.MaxInt64)
		duration, err := parseDuration(durationpb.New(maximum))
		s.NoError(err)
		s.Equal(maximum, duration)
		_, err = New(failpointtest.NewRegistry(s.T())).InjectPause(s.Context(), &failpointservicev1.InjectPauseRequest{
			Target: fault, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, Duration: durationpb.New(maximum),
		})
		s.NoError(err)
	})
}

func (s *handlerSuite) TestRulesSeedPrecision() {
	set, err := parseRules(`{"seed":18446744073709551615,"rules":[]}`)
	s.NoError(err)
	s.Equal(uint64(math.MaxUint64), *set.Seed)
}

func (s *handlerSuite) TestMessageSizeLimits() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry)
	ctx := s.Context()
	target := &failpointservicev1.Target{Key: testFault.Name()}
	exact := strings.Repeat("é", maxMessageBytes/2)
	long := exact + "a"

	_, err := controller.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
		Target:     target,
		Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
		Error:      &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: long},
	})
	s.Equal(codes.InvalidArgument, status.Code(err))
	_, err = controller.InjectPanic(ctx, &failpointservicev1.InjectPanicRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, Message: long,
	})
	s.Equal(codes.InvalidArgument, status.Code(err))

	s.False(registry.Configured())

	_, err = controller.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{RulesJson: `{"rules":[]}` + strings.Repeat(" ", maxRulesBytes)})
	s.Equal(codes.InvalidArgument, status.Code(err))

	_, err = controller.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
		Target:     target,
		Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
		Error:      &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: exact},
	})
	s.NoError(err)
	s.EqualError(testFault.Fail(ctx, registry), exact)
	_, err = controller.InjectPanic(ctx, &failpointservicev1.InjectPanicRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS, Message: exact,
	})
	s.NoError(err)
	s.PanicsWithError(exact, func() { _ = testFault.Fail(ctx, registry) })

}

func (s *handlerSuite) TestAwaitBlockIsBounded() {
	controller := New(failpointtest.NewRegistry(s.T()))
	s.T().Cleanup(controller.Close)
	target := &failpointservicev1.Target{Key: testFault.Name()}
	_, err := controller.InjectBlock(s.Context(), &failpointservicev1.InjectBlockRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.NoError(err)

	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	var waiting sync.WaitGroup
	admitted := make(chan struct{}, maxAwaiting)
	wait := func(ctx context.Context, result chan<- error) {
		ctx = &admissionContext{Context: ctx, admitted: admitted}
		waiting.Go(func() {
			_, err := controller.AwaitBlock(ctx, &failpointservicev1.AwaitBlockRequest{Target: target})
			result <- err
		})
	}
	first := make(chan error, 1)
	errs := make(chan error, maxAwaiting)
	wait(firstCtx, first)
	for range maxAwaiting - 1 {
		wait(ctx, errs)
	}
	for range maxAwaiting {
		s.Rcv(admitted)
	}
	_, err = controller.AwaitBlock(s.Context(), &failpointservicev1.AwaitBlockRequest{Target: target})
	s.ErrorIs(controlstatus.Decode(err), failpointcontrol.ErrLimit)
	_, err = controller.AwaitBlock(s.Context(), &failpointservicev1.AwaitBlockRequest{
		Target: &failpointservicev1.Target{Key: "unknown"},
	})
	s.Equal(codes.NotFound, status.Code(err))

	cancelFirst()
	s.Equal(codes.Canceled, status.Code(s.Rcv(first)))
	wait(ctx, errs)
	s.Rcv(admitted)
	cancel()
	s.Join(&waiting)
	for range maxAwaiting {
		s.Equal(codes.Canceled, status.Code(s.Rcv(errs)))
	}
}

type admissionContext struct {
	context.Context
	admitted chan<- struct{}
	once     sync.Once
}

func (c *admissionContext) Done() <-chan struct{} {
	c.once.Do(func() { c.admitted <- struct{}{} })
	return c.Context.Done()
}

func (s *handlerSuite) TestRetryAfterLostResponseDoesNotRearmSpentOnce() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry)
	ctx := s.Context()
	request := &failpointservicev1.InjectReturnRequest{
		Target:     &failpointservicev1.Target{Key: testFault.Name()},
		Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
		Error:      &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: "injected"},
		RequestId:  "request-1",
	}
	_, err := controller.InjectReturn(ctx, request)
	s.NoError(err)
	s.EqualError(testFault.Fail(ctx, registry), "injected")
	s.False(registry.Configured())

	// The response of the first request was lost, so the client sends it again. The one-shot is spent.
	retry := proto.CloneOf(request)
	retry.Target.Scope = map[string]string{}
	_, err = controller.InjectReturn(ctx, retry)
	s.NoError(err)
	s.NoError(testFault.Fail(ctx, registry), "the retry armed the failpoint again")

	retry.Target = &failpointservicev1.Target{Key: "different-key"}
	_, err = controller.InjectReturn(ctx, retry)
	s.Equal(codes.InvalidArgument, status.Code(err))
	s.ErrorContains(err, "different operation")

	retry.Target = request.GetTarget()
	retry.Error = &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: "different error"}
	_, err = controller.InjectReturn(ctx, retry)
	s.Equal(codes.InvalidArgument, status.Code(err))

	_, err = controller.InjectBlock(ctx, &failpointservicev1.InjectBlockRequest{
		Target: request.GetTarget(), Recurrence: request.GetRecurrence(), RequestId: request.GetRequestId(),
	})
	s.Equal(codes.InvalidArgument, status.Code(err))
	s.False(registry.Configured())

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
	bad := &failpointservicev1.InjectReturnRequest{Target: request.GetTarget(), RequestId: "request-3"}
	_, err = controller.InjectReturn(ctx, bad)
	s.Equal(codes.InvalidArgument, status.Code(err))
	bad.Recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE
	bad.Error = &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: "now valid"}
	_, err = controller.InjectReturn(ctx, bad)
	s.NoError(err)
}

func (s *handlerSuite) TestRequestIDLength() {
	registry := failpointtest.NewRegistry(s.T())
	service := New(registry)
	s.T().Cleanup(service.Close)
	request := &failpointservicev1.InjectReturnRequest{
		Target:     &failpointservicev1.Target{Key: testFault.Name()},
		Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
		Error:      &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: "injected"},
		RequestId:  strings.Repeat("é", 64),
	}
	_, err := service.InjectReturn(s.Context(), request)
	s.NoError(err)
	s.EqualError(testFault.Fail(s.Context(), registry), "injected")
	request.RequestId += "a"
	_, err = service.InjectReturn(s.Context(), request)
	s.Equal(codes.InvalidArgument, status.Code(err))
	s.ErrorContains(err, "request_id exceeds 128 bytes")
	s.NoError(testFault.Fail(s.Context(), registry))
}

func (s *handlerSuite) TestControlStatus() {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"unknown key", failpointcontrol.ErrNotFound, codes.NotFound},
		{"invalid argument", failpointcontrol.ErrInvalidArgument, codes.InvalidArgument},
		{"limit", failpointcontrol.ErrLimit, codes.ResourceExhausted},
		{"closing", failpointcontrol.ErrClosed, codes.Unavailable},
		{"no block", failpointcontrol.ErrNotBlocked, codes.FailedPrecondition},
		{"process owned", failpointcontrol.ErrProcessOwned, codes.FailedPrecondition},
		{"owned", failpointcontrol.ErrRulesOwned, codes.FailedPrecondition},
		{"closed", failpointcontrol.ErrRulesClosed, codes.Unavailable},
		{"conflict", failpointcontrol.ErrConflict, codes.InvalidArgument},
		{"status", status.Error(codes.Unavailable, "backing store"), codes.Unavailable},
		{"canceled", context.Canceled, codes.Canceled},
		{"deadline", context.DeadlineExceeded, codes.DeadlineExceeded},
		{"unknown", errors.New("disk full"), codes.Internal},
	} {
		s.Run(tc.name, func(s *handlerSuite) {
			err := controlstatus.Encode(tc.err)
			s.Equal(tc.code, status.Code(err))
			message := tc.err.Error()
			if original, ok := status.FromError(tc.err); ok {
				message = original.Message()
			}
			s.Equal(message, status.Convert(err).Message())
			if tc.code != codes.Internal {
				s.ErrorIs(controlstatus.Decode(err), tc.err)
			}
		})
	}
}

func (s *handlerSuite) TestDimensionsAreNotAliased() {
	s.Panics(func() {
		WithDimensions(map[string]failpoint.Dimension{"tenant": failpoint.NewDimension("customer")})
	})
	s.NotPanics(func() { WithDimensions(map[string]failpoint.Dimension{"tenant": failpoint.NewDimension("tenant")}) })
}

func (s *handlerSuite) TestSharedRuleController() {
	registry := failpointtest.NewRegistry(s.T())
	rules := failpoint.NewRuleController(registry, nil)
	service := New(registry, WithRuleController(rules))
	s.T().Cleanup(service.Close)
	ctx := s.Context()
	spec := failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key: configuredSwitch.Name(), ActivationProbability: new(1.0), FireProbability: new(1.0),
	}}}

	_, err := rules.ApplyConfig(spec)
	s.NoError(err)
	s.ErrorIs(service.Control().ApplyRules(ctx, spec), failpointcontrol.ErrRulesOwned)
	request := &failpointservicev1.ApplyRulesRequest{}
	_, err = service.ApplyRules(ctx, request)
	s.Equal(codes.FailedPrecondition, status.Code(err))

	service.Close()
	service.Close()
	s.True(configuredSwitch.Trip(ctx, registry), "closing the service leaves configured rules in place")
	s.NoError(rules.ReleaseConfig())
	_, err = service.ApplyRules(ctx, request)
	s.Equal(codes.Unavailable, status.Code(err))
}

func (s *handlerSuite) TestRuleControllerMustUseSameRegistry() {
	registry := failpointtest.NewRegistry(s.T())
	other := failpointtest.NewRegistry(s.T())
	rules := failpoint.NewRuleController(other, nil)
	s.PanicsWithValue("failpoint control: rule controller and control must use the same registry", func() {
		New(registry, WithRuleController(rules))
	})
}

func (s *handlerSuite) TestUnmarkedStatusesStayUnwrapped() {
	for _, code := range []codes.Code{codes.NotFound, codes.InvalidArgument, codes.ResourceExhausted, codes.FailedPrecondition, codes.Canceled} {
		err := status.Error(code, "upstream")
		s.Same(err, controlstatus.Decode(err))
	}
}

func (s *handlerSuite) TestNewRejectsFromCtx() {
	s.Nil(New(nil))
	s.PanicsWithValue("failpointservice: a service needs a concrete registry, not FromCtx", func() {
		New(failpoint.FromCtx)
	})
}

func (s *handlerSuite) TestPaginationTokens() {
	service := New(failpointtest.NewRegistry(s.T()))
	ctx := s.Context()
	keys := failpoint.Keys()
	s.GreaterOrEqual(len(keys), 2)
	first, err := service.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{PageSize: 1})
	s.NoError(err)
	s.Len(first.GetFailpoints(), 1)
	s.Equal(keys[0].Name, first.GetNextPageToken())
	next, err := service.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{PageToken: first.GetNextPageToken()})
	s.NoError(err)
	s.Equal(keys[1].Name, next.GetFailpoints()[0].GetKey())
	last, err := service.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{PageToken: keys[len(keys)-1].Name})
	s.NoError(err)
	s.Empty(last.GetFailpoints())
	s.Empty(last.GetNextPageToken())
	_, err = service.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{PageToken: "invalid token"})
	s.ErrorIs(controlstatus.Decode(err), failpointcontrol.ErrInvalidArgument)
}

var (
	listingFault     = failpoint.NewFaultKey("remote."+strings.Repeat("z", 140), "A fault for checking the listing limit.")
	nextListingFault = failpoint.NewFaultKey(listingFault.Name()+".next", "A second fault for checking the listing limit.")
)

func (s *handlerSuite) TestListingSizeLimit() {
	registry := failpointtest.NewRegistry(s.T())
	service := New(registry)
	keys := failpoint.Keys()
	i := slices.IndexFunc(keys, func(key failpoint.KeyInfo) bool { return key.Name == listingFault.Name() })
	s.Positive(i)
	ctx := s.Context()
	dimension := failpoint.NewDimension("label")
	request := &failpointservicev1.ListFailpointsRequest{PageToken: keys[i-1].Name, PageSize: 1}
	small := failpoint.New(listingFault)
	registry.Set(small, dimension.Matches(strings.Repeat("é", maxListPageBytes/4)))
	page, err := service.ListFailpoints(ctx, request)
	s.NoError(err)
	s.LessOrEqual(proto.Size(page), maxListPageBytes)
	s.Len(page.GetFailpoints(), 1)

	large := failpoint.New(listingFault)
	registry.Set(large, dimension.Matches(strings.Repeat("é", maxListPageBytes/4)+"x"))
	_, err = service.ListFailpoints(ctx, request)
	s.ErrorIs(controlstatus.Decode(err), failpointcontrol.ErrLimit)
	s.ErrorContains(err, listingFault.Name()[:128]+"…")
	s.NotContains(err.Error(), listingFault.Name())
	s.Contains(status.Convert(err).Details()[0].(*wrapperspb.StringValue).GetValue(), "/LISTING_LIMIT")
}

func (s *handlerSuite) TestListingPageSplitsAtSizeLimit() {
	registry := failpointtest.NewRegistry(s.T())
	service := New(registry)
	ctx := s.Context()
	dimension := failpoint.NewDimension("label")
	scope := dimension.Matches(strings.Repeat("x", maxListPageBytes*3/4))
	registry.Set(failpoint.New(listingFault), scope)
	registry.Set(failpoint.New(nextListingFault), scope)
	keys := failpoint.Keys()
	i := slices.IndexFunc(keys, func(key failpoint.KeyInfo) bool { return key.Name == listingFault.Name() })
	s.Positive(i)

	first, err := service.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{PageToken: keys[i-1].Name, PageSize: 2})
	s.NoError(err)
	s.LessOrEqual(proto.Size(first), maxListPageBytes)
	s.Len(first.GetFailpoints(), 1)
	s.Equal(listingFault.Name(), first.GetNextPageToken())

	second, err := service.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{PageToken: first.GetNextPageToken(), PageSize: 1})
	s.NoError(err)
	s.LessOrEqual(proto.Size(second), maxListPageBytes)
	s.Len(second.GetFailpoints(), 1)
	s.Equal(nextListingFault.Name(), second.GetFailpoints()[0].GetKey())
}
