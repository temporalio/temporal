package control

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/parallelsuite"
)

var (
	testFault  = failpoint.NewFaultKey("remote.fault", "A remote fault.", failpoint.ExactOnly)
	testSwitch = failpoint.NewSwitch("remote.switch", "A remote switch.")
	testError  = failpoint.DeclareError("remote.error", errors.New("a declared error"))

	tenant    = failpoint.NewDimension("tenant")
	partition = failpoint.NewDimension("partition")
	endpoint  = failpoint.NewDimension("endpoint")

	testDimensions = map[string]failpoint.Dimension{"tenant": tenant, "partition": partition, "endpoint": endpoint}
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
		{name: "unknown key", key: "remote.unknown", cause: failpointcontrol.ErrNotFound, message: testFault.Name()},
		{name: "missing key", cause: failpointcontrol.ErrInvalidArgument, message: "key is required"},
		{name: "wrong kind", key: testSwitch.Name(), cause: failpointcontrol.ErrInvalidArgument, message: "requires a fault key"},
		{name: "unknown scope", key: testFault.Name(), scope: map[string]string{"cluster": "a"}, cause: failpointcontrol.ErrInvalidArgument, message: "known dimensions: endpoint, partition, tenant"},
		{name: "oversize scope", key: testFault.Name(), scope: map[string]string{"tenant": strings.Repeat("a", maxScopeBytes)}, cause: failpointcontrol.ErrInvalidArgument, message: "scope exceeds"},
		{name: "empty scope value", key: testFault.Name(), scope: map[string]string{"tenant": ""}, cause: failpointcontrol.ErrInvalidArgument, message: "empty value"},
		{name: "no error", key: testFault.Name(), cause: failpointcontrol.ErrInvalidArgument, message: "an error or declared error name is required"},
		{name: "unknown error", key: testFault.Name(), err: failpointcontrol.ErrorName("remote.unknown"), cause: failpointcontrol.ErrInvalidArgument, message: "known errors: remote.error"},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			registry := failpoint.NewRegistry()
			controller := New(registry, testDimensions, nil)
			err := controller.Return(s.Context(), tc.key, tc.err, failpointcontrol.WithScope(tc.scope))
			s.ErrorIs(err, tc.cause)
			s.ErrorContains(err, tc.message)
			s.False(registry.Configured())
		})
	}

	s.Run("negative pause", func(s *controllerSuite) {
		controller := New(failpoint.NewRegistry(), nil, nil)
		s.ErrorIs(controller.Pause(s.Context(), testFault.Name(), -time.Second), failpointcontrol.ErrInvalidArgument)
	})
}

func (s *controllerSuite) TestAwaitBlockCanceled() {
	controller := New(failpoint.NewRegistry(), testDimensions, nil)
	s.NoError(controller.Block(s.Context(), testFault.Name()))

	ctx, cancel := context.WithCancel(s.Context())
	cancel()
	s.ErrorIs(controller.WaitForBlock(ctx, testFault.Name()), context.Canceled)
}

func (s *controllerSuite) TestRegistrationLimitAndRetirement() {
	registry := failpoint.NewRegistry()
	controller := New(registry, testDimensions, nil)
	ctx := s.Context()
	injected := errors.New("injected")
	var scope failpointcontrol.Option
	for i := range maxRegistrations {
		scope = failpointcontrol.WithScope(map[string]string{"partition": fmt.Sprint(i)})
		s.NoError(controller.Return(ctx, testFault.Name(), injected, scope, failpointcontrol.Once()))
	}
	// Replacing an existing registration uses the same slot.
	s.NoError(controller.Return(ctx, testFault.Name(), injected, scope, failpointcontrol.Once()))
	s.ErrorIs(controller.Return(ctx, testFault.Name(), injected, failpointcontrol.Once()), failpointcontrol.ErrLimit)

	for i := range maxRegistrations {
		s.ErrorIs(testFault.Fail(ctx, registry, partition.Is(fmt.Sprint(i))), injected)
	}
	s.False(registry.Configured())
	s.NoError(controller.Return(ctx, testFault.Name(), injected, failpointcontrol.Once()))
}

func (s *controllerSuite) TestOnceBlockRetiredAfterCancellation() {
	registry := failpoint.NewRegistry()
	controller := New(registry, nil, nil)
	s.NoError(controller.Block(s.Context(), testFault.Name(), failpointcontrol.Once()))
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
	rules := failpoint.NewRuleController(registry, testDimensions)
	controller := New(registry, testDimensions, rules)
	ctx := s.Context()
	spec := failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key: testSwitch.Name(), Scope: map[string]string{"tenant": "tenant"},
		ActivationProbability: new(1.0), FireProbability: new(1.0),
	}}}
	trip := func() bool { return testSwitch.Trip(ctx, registry, tenant.Is("tenant")) }
	_, err := rules.ApplyConfig(spec)
	s.NoError(err)
	s.ErrorIs(controller.ApplyRules(ctx, failpointcontrol.RuleSetSpec{}), failpoint.ErrRulesOwned)
	s.True(trip())

	_, err = rules.ApplyConfig(nil)
	s.NoError(err)
	s.False(registry.Configured())
	s.NoError(controller.ApplyRules(ctx, spec))
	s.True(trip())
	s.False(testSwitch.Trip(ctx, registry))

	_, err = rules.ApplyConfig(spec)
	s.NoError(err)
	s.NoError(rules.ReleaseConfig())
	s.False(registry.Configured())
	s.NoError(controller.ApplyRules(ctx, spec))
	controller.Close()
	s.False(registry.Configured())
	s.ErrorIs(controller.ApplyRules(ctx, spec), failpoint.ErrRulesClosed)
}

func (s *controllerSuite) TestRuleLimit() {
	registry := failpoint.NewRegistry()
	controller := New(registry, nil, nil)
	spec := failpointcontrol.RuleSetSpec{Rules: make([]failpoint.RuleSpec, maxRules+1)}
	err := controller.ApplyRules(s.Context(), spec)
	s.ErrorIs(err, failpoint.ErrInvalidRules)
	s.ErrorContains(err, "at most")
	s.False(registry.Configured())
}

func (s *controllerSuite) TestListReportsTheRecurrenceOfLocalRegistrations() {
	for _, tc := range []struct {
		name       string
		option     failpoint.Option
		fires      int
		recurrence failpointcontrol.Recurrence
		remaining  int32
	}{
		{"once", failpoint.Once, 0, failpointcontrol.RecurrenceOnce, 1},
		{"times", failpoint.Times(3), 0, failpointcontrol.RecurrenceTimes, 3},
		{"times with one fire left", failpoint.Times(3), 2, failpointcontrol.RecurrenceTimes, 1},
		{"always", nil, 0, failpointcontrol.RecurrenceAlways, 0},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			registry := failpoint.NewRegistry()
			controller := New(registry, testDimensions, nil)
			fp := failpoint.New(testFault)
			if tc.option == nil {
				fp.Return(errors.New("local"))
			} else {
				fp.Return(errors.New("local"), tc.option)
			}
			registry.Set(fp, failpoint.AnyScope)
			defer fp.Disable()
			for range tc.fires {
				s.EqualError(testFault.Fail(s.Context(), registry), "local")
			}

			keys, err := controller.List(s.Context())
			s.NoError(err)
			index := slices.IndexFunc(keys, func(key failpointcontrol.KeyState) bool { return key.Key == testFault.Name() })
			s.GreaterOrEqual(index, 0)
			s.Equal([]failpointcontrol.RegistrationState{{
				Enabled: true, Action: failpointcontrol.ActionReturn, Recurrence: tc.recurrence, RemainingFires: tc.remaining,
			}}, keys[index].Registrations)
		})
	}
}

func (s *controllerSuite) TestDoesNotReplaceARegistrationOfTheProcess() {
	registry := failpoint.NewRegistry()
	controller := New(registry, nil, nil)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	local := failpoint.New(testFault)
	waitBlocked := local.Block().WaitBlocked
	registry.Set(local, failpoint.AnyScope)
	held := make(chan error, 1)
	go func() { held <- testFault.Fail(ctx, registry) }()
	s.NoError(waitBlocked(ctx))

	err := controller.Return(ctx, testFault.Name(), errors.New("remote"))
	s.ErrorIs(err, failpointcontrol.ErrProcessOwned)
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
	controller := New(registry, nil, nil)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	s.NoError(controller.Return(ctx, testFault.Name(), failpointcontrol.ErrorName("remote.error"), failpointcontrol.Once()))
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
	s.ErrorIs(controller.Block(ctx, testFault.Name()), failpointcontrol.ErrClosed)
}
