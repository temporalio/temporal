//go:build test_dep

package failpointservice

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/failpointrules"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var (
	testFault  = failpoint.NewFaultKey("remote.fault", "A remote fault.", failpoint.ExactOnly)
	testSwitch = failpoint.NewSwitch("remote.switch", "A remote switch.")
	testError  = failpoint.DeclareError("remote.error", errors.New("a declared error"))
)

func TestValidation(t *testing.T) {
	t.Parallel()

	fault := &failpointservice.Target{Key: testFault.Name()}
	for _, tc := range []struct {
		name                    string
		target                  *failpointservice.Target
		recurrence              enumsspb.FailpointRecurrence
		errorName, errorMessage *wrapperspb.StringValue
		code                    codes.Code
		message                 string
	}{
		{name: "unknown key", target: &failpointservice.Target{Key: "remote.unknown"}, code: codes.NotFound, message: testFault.Name()},
		{name: "missing key", code: codes.InvalidArgument, message: "key is required"},
		{name: "wrong kind", target: &failpointservice.Target{Key: testSwitch.Name()}, code: codes.InvalidArgument, message: "requires a fault key"},
		{name: "unknown scope", target: &failpointservice.Target{Key: testFault.Name(), Scope: map[string]string{"cluster": "a"}}, code: codes.InvalidArgument, message: "known dimensions: endpoint, namespaceID, shardID"},
		{name: "oversize scope", target: &failpointservice.Target{Key: testFault.Name(), Scope: map[string]string{"namespaceID": strings.Repeat("a", maxScopeBytes)}}, code: codes.InvalidArgument, message: "scope exceeds"},
		{name: "empty scope value", target: &failpointservice.Target{Key: testFault.Name(), Scope: map[string]string{"namespaceID": ""}}, code: codes.InvalidArgument, message: "empty value"},
		{name: "unspecified recurrence", target: fault, errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "unknown recurrence", target: fault, recurrence: enumsspb.FailpointRecurrence(42), errorName: wrapperspb.String("remote.error"), code: codes.InvalidArgument, message: "ONCE or ALWAYS"},
		{name: "no error", target: fault, recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, code: codes.InvalidArgument, message: "exactly one"},
		{name: "both errors", target: fault, recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, errorName: wrapperspb.String("remote.error"), errorMessage: wrapperspb.String(""), code: codes.InvalidArgument, message: "exactly one"},
		{name: "unknown error", target: fault, recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, errorName: wrapperspb.String("remote.unknown"), code: codes.InvalidArgument, message: "known errors: remote.error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			registry := failpoint.NewRegistry()
			_, err := newController(registry, nil).InjectReturn(t.Context(), &failpointservice.InjectReturnRequest{
				Target: tc.target, Recurrence: tc.recurrence, ErrorName: tc.errorName, ErrorMessage: tc.errorMessage,
			})
			require.Equal(t, tc.code, status.Code(err))
			require.ErrorContains(t, err, tc.message)
			require.False(t, registry.Configured())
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
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := newController(failpoint.NewRegistry(), nil).InjectPause(t.Context(), &failpointservice.InjectPauseRequest{
				Target: fault, Recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS, Duration: tc.duration,
			})
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

func TestRulesSeedPrecision(t *testing.T) {
	t.Parallel()
	set, err := parseRules(`{"seed":18446744073709551615,"rules":[]}`)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), set.Seed)
}

func TestAwaitBlockCanceled(t *testing.T) {
	t.Parallel()
	handler := newController(failpoint.NewRegistry(), nil)
	target := &failpointservice.Target{Key: testFault.Name()}
	_, err := handler.InjectBlock(t.Context(), &failpointservice.InjectBlockRequest{
		Target: target, Recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = handler.AwaitBlock(ctx, &failpointservice.AwaitBlockRequest{Target: target})
	require.Equal(t, codes.Canceled, status.Code(err))
}

type controllerSuite struct {
	parallelsuite.Suite[*controllerSuite]
}

func TestControllerSuite(t *testing.T) {
	parallelsuite.Run(t, &controllerSuite{})
}

func (s *controllerSuite) TestRegistrationLimitAndRetirement() {
	registry := failpoint.NewRegistry()
	controller := newController(registry, nil)
	ctx := s.Context()
	request := &failpointservice.InjectReturnRequest{
		Target:       &failpointservice.Target{Key: testFault.Name()},
		Recurrence:   enumsspb.FAILPOINT_RECURRENCE_ONCE,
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
		s.EqualError(testFault.Fail(ctx, registry, failpointscope.ShardID.Is(fmt.Sprint(i))), "injected")
	}
	s.False(registry.Configured())
	_, err = controller.InjectReturn(ctx, request)
	s.NoError(err)
}

func (s *controllerSuite) TestOnceBlockRetiredAfterCancellation() {
	registry := failpoint.NewRegistry()
	controller := newController(registry, nil)
	target := &failpointservice.Target{Key: testFault.Name()}
	_, err := controller.InjectBlock(s.Context(), &failpointservice.InjectBlockRequest{
		Target: target, Recurrence: enumsspb.FAILPOINT_RECURRENCE_ONCE,
	})
	s.NoError(err)
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- testFault.Fail(ctx, registry) }()
	_, err = controller.AwaitBlock(s.Context(), &failpointservice.AwaitBlockRequest{Target: target})
	s.NoError(err)
	s.True(registry.Configured())
	s.NoError(testFault.Fail(s.Context(), registry))

	cancel()
	s.ErrorIs(s.Rcv(done), context.Canceled)
	s.False(registry.Configured())
}

func (s *controllerSuite) TestDynamicConfigOwnsNonemptyRules() {
	registry := failpoint.NewRegistry()
	client := dynamicconfig.NewMemoryClient()
	remove := client.OverrideSetting(dynamicconfig.TestingFailpointRules, map[string]any{
		"rules": []any{map[string]any{"key": testSwitch.Name(), "activationProbability": 1, "fireProbability": 1}},
	})
	var rules *failpointrules.Controller
	app := fxtest.New(s.T(),
		fx.Supply(registry),
		fx.Provide(func() dynamicconfig.Client { return client }, func() log.Logger { return log.NewNoopLogger() }),
		failpointrules.Module,
		fx.Populate(&rules),
	)
	app.RequireStart()
	defer app.RequireStop()
	controller := newController(registry, rules)
	ctx := s.Context()
	_, err := controller.ApplyRules(ctx, &failpointservice.ApplyRulesRequest{})
	s.Equal(codes.FailedPrecondition, status.Code(err))
	s.True(testSwitch.Trip(registry))

	remove()
	s.AwaitTrue(func() bool { return !registry.Configured() })
	request := &failpointservice.ApplyRulesRequest{
		RulesJson: `{"rules":[{"key":"remote.switch","activationProbability":1,"fireProbability":1}]}`,
	}
	_, err = controller.ApplyRules(ctx, request)
	s.NoError(err)
	s.True(testSwitch.Trip(registry))
}
