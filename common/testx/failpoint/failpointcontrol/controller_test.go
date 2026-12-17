package failpointcontrol

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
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
	for _, tc := range []struct {
		name    string
		key     string
		scope   map[string]string
		err     error
		cause   error
		message string
	}{
		{name: "unknown key", key: "remote.unknown", cause: ErrNotFound, message: testFault.Name()},
		{name: "missing key", cause: ErrInvalidArgument, message: "key is required"},
		{name: "wrong kind", key: testSwitch.Name(), cause: ErrInvalidArgument, message: "requires a fault key"},
		{name: "unknown scope", key: testFault.Name(), scope: map[string]string{"cluster": "a"}, cause: ErrInvalidArgument, message: "known dimensions: endpoint, namespaceID, shardID"},
		{name: "oversize scope", key: testFault.Name(), scope: map[string]string{"namespaceID": strings.Repeat("a", maxScopeBytes)}, cause: ErrInvalidArgument, message: "scope exceeds"},
		{name: "empty scope value", key: testFault.Name(), scope: map[string]string{"namespaceID": ""}, cause: ErrInvalidArgument, message: "empty value"},
		{name: "no error", key: testFault.Name(), cause: ErrInvalidArgument, message: "an error or declared error name is required"},
		{name: "unknown error", key: testFault.Name(), err: ErrorName("remote.unknown"), cause: ErrInvalidArgument, message: "known errors: remote.error"},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			registry := failpoint.NewRegistry()
			controller := NewController(registry, WithDimensions(testDimensions))
			err := controller.Return(s.Context(), tc.key, tc.err, WithScope(tc.scope))
			s.ErrorIs(err, tc.cause)
			s.ErrorContains(err, tc.message)
			s.False(registry.Configured())
		})
	}

	s.Run("negative pause", func(s *controllerSuite) {
		controller := NewController(failpoint.NewRegistry())
		s.ErrorIs(controller.Pause(s.Context(), testFault.Name(), -time.Second), ErrInvalidArgument)
	})
}

func (s *controllerSuite) TestAwaitBlockCanceled() {
	controller := NewController(failpoint.NewRegistry(), WithDimensions(testDimensions))
	s.NoError(controller.Block(s.Context(), testFault.Name()))

	ctx, cancel := context.WithCancel(s.Context())
	cancel()
	s.ErrorIs(controller.WaitForBlock(ctx, testFault.Name()), context.Canceled)
}

func (s *controllerSuite) TestRegistrationLimitAndRetirement() {
	registry := failpoint.NewRegistry()
	controller := NewController(registry, WithDimensions(testDimensions))
	ctx := s.Context()
	injected := errors.New("injected")
	var scope Option
	for i := range maxRegistrations {
		scope = WithScope(map[string]string{"shardID": fmt.Sprint(i)})
		s.NoError(controller.Return(ctx, testFault.Name(), injected, scope, Once()))
	}
	// Replacing an existing registration uses the same slot.
	s.NoError(controller.Return(ctx, testFault.Name(), injected, scope, Once()))
	s.ErrorIs(controller.Return(ctx, testFault.Name(), injected, Once()), ErrLimit)

	for i := range maxRegistrations {
		s.ErrorIs(testFault.Fail(ctx, registry, shardID.Is(fmt.Sprint(i))), injected)
	}
	s.False(registry.Configured())
	s.NoError(controller.Return(ctx, testFault.Name(), injected, Once()))
}

func (s *controllerSuite) TestOnceBlockRetiredAfterCancellation() {
	registry := failpoint.NewRegistry()
	controller := NewController(registry)
	s.NoError(controller.Block(s.Context(), testFault.Name(), Once()))
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- testFault.Fail(ctx, registry) }()
	s.NoError(controller.WaitForBlock(s.Context(), testFault.Name()))
	s.True(registry.Configured())
	s.NoError(testFault.Fail(s.Context(), registry))

	cancel()
	s.ErrorIs(s.Rcv(done), context.Canceled)
	s.False(registry.Configured())
	s.ErrorIs(controller.WaitForBlock(s.Context(), testFault.Name()), failpoint.ErrNotBlocked)
}

func (s *controllerSuite) TestAnotherSourceOwnsNonemptyRules() {
	registry := failpoint.NewRegistry()
	controller := NewController(registry, WithDimensions(testDimensions))
	ctx := s.Context()
	spec := RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key: testSwitch.Name(), Scope: map[string]string{"namespaceID": "tenant"},
		ActivationProbability: new(1.0), FireProbability: new(1.0),
	}}}
	trip := func() bool { return testSwitch.Trip(ctx, registry, namespaceID.Is("tenant")) }
	_, err := controller.ApplyConfig(spec)
	s.NoError(err)
	s.ErrorIs(controller.ApplyRules(ctx, RuleSetSpec{}), failpoint.ErrRulesOwned)
	s.True(trip())

	_, err = controller.ApplyConfig(nil)
	s.NoError(err)
	s.False(registry.Configured())
	s.NoError(controller.ApplyRules(ctx, spec))
	s.True(trip())
	s.False(testSwitch.Trip(ctx, registry))

	_, err = controller.ApplyConfig(spec)
	s.NoError(err)
	s.NoError(controller.ReleaseConfig())
	s.False(registry.Configured())
	s.NoError(controller.ApplyRules(ctx, spec))
	controller.Close()
	s.False(registry.Configured())
	s.ErrorIs(controller.ApplyRules(ctx, spec), failpoint.ErrRulesClosed)
}

func (s *controllerSuite) TestRuleLimit() {
	registry := failpoint.NewRegistry()
	controller := NewController(registry)
	spec := RuleSetSpec{Rules: make([]failpoint.RuleSpec, maxRules+1)}
	err := controller.ApplyRules(s.Context(), spec)
	s.ErrorIs(err, failpoint.ErrInvalidRules)
	s.ErrorContains(err, "at most")
	s.False(registry.Configured())
}

func (s *controllerSuite) TestListReportsTheRecurrenceOfLocalRegistrations() {
	for _, tc := range []struct {
		name       string
		option     failpoint.Option
		recurrence Recurrence
		remaining  int32
	}{
		{"once", failpoint.Once, RecurrenceOnce, 1},
		{"times", failpoint.Times(3), RecurrenceTimes, 3},
		{"always", nil, RecurrenceAlways, 0},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			registry := failpoint.NewRegistry()
			controller := NewController(registry, WithDimensions(testDimensions))
			fp := failpoint.New(testFault)
			if tc.option == nil {
				fp.Return(errors.New("local"))
			} else {
				fp.Return(errors.New("local"), tc.option)
			}
			registry.Set(fp, failpoint.AnyScope)
			defer fp.Disable()

			keys, err := controller.List(s.Context())
			s.NoError(err)
			index := slices.IndexFunc(keys, func(key KeyState) bool { return key.Key == testFault.Name() })
			s.GreaterOrEqual(index, 0)
			s.Equal([]RegistrationState{{
				Enabled: true, Action: ActionReturn, Recurrence: tc.recurrence, RemainingFires: tc.remaining,
			}}, keys[index].Registrations)
		})
	}
}

func (s *controllerSuite) TestDimensionsAreNotAliased() {
	s.Panics(func() {
		WithDimensions(map[string]failpoint.Dimension{"tenant": failpoint.NewDimension("customer")})
	})
	s.NotPanics(func() { WithDimensions(testDimensions) })
}

func (s *controllerSuite) TestDoesNotReplaceARegistrationOfTheProcess() {
	registry := failpoint.NewRegistry()
	controller := NewController(registry)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	local := failpoint.New(testFault)
	waitBlocked := local.Block().WaitBlocked
	registry.Set(local, failpoint.AnyScope)
	held := make(chan error, 1)
	go func() { held <- testFault.Fail(ctx, registry) }()
	s.NoError(waitBlocked(ctx))

	err := controller.Return(ctx, testFault.Name(), errors.New("remote"))
	s.ErrorIs(err, ErrProcessOwned)
	s.Same(local, registry.Get(testFault, failpoint.AnyScope), "the local registration is still there")
	s.ErrorIs(controller.WaitForBlock(ctx, testFault.Name()), failpoint.ErrNotBlocked)
	s.NoError(controller.Disable(ctx, testFault.Name()))
	s.NoError(controller.DisableAll(ctx))
	s.Empty(held, "the local block was released")

	// Once the process drops its registration, a remote one can take the place, and replaces its own.
	local.Disable()
	s.NoError(s.Rcv(held))
	registry.Delete(testFault, failpoint.AnyScope)
	s.NoError(controller.Return(ctx, testFault.Name(), errors.New("first")))
	s.NoError(controller.Return(ctx, testFault.Name(), errors.New("second")))
	s.ErrorContains(testFault.Fail(ctx, registry), "second")
}

func (s *controllerSuite) TestCloseReleasesInstalledBlock() {
	registry := failpoint.NewRegistry()
	controller := NewController(registry)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	s.NoError(controller.Return(ctx, testFault.Name(), ErrorName("remote.error"), Once()))
	s.ErrorIs(testFault.Fail(ctx, registry), testError)
	s.NoError(testFault.Fail(ctx, registry), "the injection fires once")

	s.NoError(controller.Block(ctx, testFault.Name()))
	held := make(chan error, 1)
	go func() { held <- testFault.Fail(ctx, registry) }()
	s.NoError(controller.WaitForBlock(ctx, testFault.Name()))
	s.Empty(held)

	local := failpoint.New(testSwitch)
	local.On()
	registry.Set(local, failpoint.AnyScope)
	// Closing releases what the controller installed.
	controller.Close()
	s.NoError(s.Rcv(held))
	s.NoError(testFault.Fail(ctx, registry))
	s.True(testSwitch.Trip(ctx, registry))
	s.ErrorIs(controller.Block(ctx, testFault.Name()), ErrClosed)
}
