package control

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/failpoint/internal/options"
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
			registry := failpointtest.NewRegistry(s.T())
			controller := New(registry, testDimensions, nil)
			err := controller.Return(s.Context(), tc.key, tc.err, failpointcontrol.WithScope(tc.scope))
			s.ErrorIs(err, tc.cause)
			s.ErrorContains(err, tc.message)
			s.False(registry.Configured())
		})
	}

	s.Run("negative pause", func(s *controllerSuite) {
		controller := New(failpointtest.NewRegistry(s.T()), nil, nil)
		s.ErrorIs(controller.Pause(s.Context(), testFault.Name(), -time.Second), failpointcontrol.ErrInvalidArgument)
	})
}

func (s *controllerSuite) TestWaitBlockedCanceled() {
	controller := New(failpointtest.NewRegistry(s.T()), testDimensions, nil)
	s.T().Cleanup(controller.Close)
	s.NoError(controller.Block(s.Context(), testFault.Name()))

	ctx, cancel := context.WithCancel(s.Context())
	cancel()
	s.ErrorIs(controller.WaitBlocked(ctx, testFault.Name()), context.Canceled)
}

func (s *controllerSuite) TestUnblockOne() {
	for _, tc := range []struct {
		name     string
		injected error
		want     error
	}{
		{name: "no error"},
		{name: "literal error", injected: testError, want: testError},
		{name: "declared error", injected: failpointcontrol.ErrorName("remote.error"), want: testError},
	} {
		s.Run(tc.name, func(s *controllerSuite) {
			registry := failpointtest.NewRegistry(s.T())
			controller := New(registry, testDimensions, nil)
			s.T().Cleanup(controller.Close)
			ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
			defer cancel()
			key := testFault.Name()
			scope := failpointcontrol.WithScope(map[string]string{"tenant": "acme"})
			opts := []failpointcontrol.Option{scope, failpointcontrol.WithRequestID("release")}
			s.NoError(controller.Block(ctx, key, scope))
			s.ErrorIs(controller.UnblockOne(ctx, key, tc.injected, opts...), failpointcontrol.ErrNotBlocked)

			first, second := make(chan error, 1), make(chan error, 1)
			go func() { first <- testFault.Fail(ctx, registry, tenant.Is("acme")) }()
			s.NoError(controller.WaitBlocked(ctx, key, scope))
			waiting := &blockWaitContext{Context: ctx, started: make(chan struct{})}
			go func() { second <- testFault.Fail(waiting, registry, tenant.Is("acme")) }()
			s.Rcv(waiting.started)

			canceled, stop := context.WithCancel(ctx)
			stop()
			s.ErrorIs(controller.UnblockOne(canceled, key, tc.injected, opts...), context.Canceled)
			s.ErrorIs(controller.UnblockOne(ctx, key, nil), failpointcontrol.ErrNotBlocked)
			s.NoError(controller.UnblockOne(ctx, key, tc.injected, opts...))
			s.ErrorIs(s.Rcv(first), tc.want)
			s.NoError(controller.UnblockOne(ctx, key, tc.injected, opts...))
			s.ErrorIs(controller.UnblockOne(ctx, key, errors.New("different"), opts...), failpointcontrol.ErrConflict)
			s.NoError(controller.WaitBlocked(ctx, key, scope))
			s.NoError(controller.Remove(ctx, key, scope))
			s.NoError(s.Rcv(second))
		})
	}
}

func (s *controllerSuite) TestRegistrationLimitAndRetirement() {
	registry := failpointtest.NewRegistry(s.T())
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
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	s.T().Cleanup(controller.Close)
	s.NoError(controller.Block(s.Context(), testFault.Name(), failpointcontrol.Once()))
	ctx, cancel := context.WithCancel(s.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- testFault.Fail(ctx, registry) }()
	s.NoError(controller.WaitBlocked(s.Context(), testFault.Name()))
	s.True(registry.Configured())
	s.NoError(testFault.Fail(s.Context(), registry))

	cancel()
	s.ErrorIs(s.Rcv(done), context.Canceled)
	s.False(registry.Configured())
	s.ErrorIs(controller.WaitBlocked(s.Context(), testFault.Name()), failpointcontrol.ErrNotBlocked)
}

func (s *controllerSuite) TestAnotherSourceOwnsNonemptyRules() {
	registry := failpointtest.NewRegistry(s.T())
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
	s.ErrorIs(controller.ApplyRules(ctx, failpointcontrol.RuleSetSpec{}), failpointcontrol.ErrRulesOwned)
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
	s.ErrorIs(controller.ApplyRules(ctx, spec), failpointcontrol.ErrRulesClosed)
}

func (s *controllerSuite) TestRuleLimit() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	spec := failpointcontrol.RuleSetSpec{Rules: make([]failpoint.RuleSpec, maxRules+1)}
	err := controller.ApplyRules(s.Context(), spec)
	s.ErrorIs(err, failpointcontrol.ErrInvalidArgument)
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
			registry := failpointtest.NewRegistry(s.T())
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
				Owner: failpointcontrol.OwnerProcess,
			}}, keys[index].Registrations)
		})
	}
}

func (s *controllerSuite) TestDoesNotReplaceARegistrationOfTheProcess() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	s.T().Cleanup(controller.Close)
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
	s.ErrorIs(controller.WaitBlocked(ctx, testFault.Name()), failpointcontrol.ErrNotBlocked)
	s.NoError(controller.Remove(ctx, testFault.Name()))
	s.NoError(controller.RemoveAll(ctx))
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
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	s.T().Cleanup(controller.Close)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	s.NoError(controller.Return(ctx, testFault.Name(), failpointcontrol.ErrorName("remote.error"), failpointcontrol.Once()))
	s.ErrorIs(testFault.Fail(ctx, registry), testError)
	s.NoError(testFault.Fail(ctx, registry), "the injection fires once")

	s.NoError(controller.Block(ctx, testFault.Name()))
	held := make(chan error, 1)
	go func() { held <- testFault.Fail(ctx, registry) }()
	s.NoError(controller.WaitBlocked(ctx, testFault.Name()))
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

func (s *controllerSuite) TestCanceledMutationsLeaveStateIntact() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	s.T().Cleanup(controller.Close)
	ctx := s.Context()
	injected := errors.New("existing")
	s.NoError(controller.Return(ctx, testFault.Name(), injected))
	s.NoError(controller.ApplyRules(ctx, failpointcontrol.RuleSetSpec{Rules: []failpoint.RuleSpec{{
		Key: testSwitch.Name(), ActivationProbability: new(1.0), FireProbability: new(1.0),
	}}}))

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	s.ErrorIs(controller.Return(canceled, testFault.Name(), errors.New("replacement")), context.Canceled)
	s.ErrorIs(controller.Block(canceled, testFault.Name()), context.Canceled)
	s.ErrorIs(controller.Panic(canceled, testFault.Name(), "replacement"), context.Canceled)
	s.ErrorIs(controller.Pause(canceled, testFault.Name(), time.Hour), context.Canceled)
	s.ErrorIs(controller.EnableSwitch(canceled, testSwitch.Name()), context.Canceled)
	s.ErrorIs(controller.Remove(canceled, testFault.Name()), context.Canceled)
	s.ErrorIs(controller.RemoveAll(canceled), context.Canceled)
	s.ErrorIs(controller.ApplyRules(canceled, failpointcontrol.RuleSetSpec{}), context.Canceled)

	s.ErrorIs(testFault.Fail(ctx, registry), injected)
	s.True(testSwitch.Trip(ctx, registry))
	s.Nil(registry.Get(testSwitch, failpoint.AnyScope))
}

func (s *controllerSuite) TestRegistrationLimitPrunesStaleEntries() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, testDimensions, nil)
	ctx := s.Context()
	injected := errors.New("injected")
	for i := range maxRegistrations {
		scope := failpointcontrol.WithScope(map[string]string{"partition": fmt.Sprint(i)})
		s.NoError(controller.Return(ctx, testFault.Name(), injected, scope))
	}

	registry.Delete(testFault, partition.Matches("0"))
	s.NoError(controller.Return(ctx, testFault.Name(), injected))
	s.ErrorIs(testFault.Fail(ctx, registry), injected)

	// Replacing an owned fault in the registry should free a slot without losing the new handle.
	local := failpoint.New(testFault)
	local.Return(errors.New("local"))
	registry.Set(local, partition.Matches("1"))
	s.NoError(controller.EnableSwitch(ctx, testSwitch.Name()))
	s.NoError(controller.Remove(ctx, testFault.Name(), failpointcontrol.WithScope(map[string]string{"partition": "1"})))
	s.Same(local, registry.Get(testFault, partition.Matches("1")))
	s.ErrorIs(controller.Return(ctx, testFault.Name(), injected, failpointcontrol.WithScope(map[string]string{"partition": "fresh"})), failpointcontrol.ErrLimit)
	registry.DisableAll()
	s.NoError(controller.EnableSwitch(ctx, testSwitch.Name(), failpointcontrol.WithScope(map[string]string{"partition": "fresh"})))
	s.True(testSwitch.Trip(ctx, registry, partition.Is("fresh")))
}

func (s *controllerSuite) TestRequestIDReplayAndConflict() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, testDimensions, nil)
	ctx := s.Context()
	opts := []failpointcontrol.Option{failpointcontrol.Once(), failpointcontrol.WithRequestID("once")}
	s.NoError(controller.Return(ctx, testFault.Name(), testError, opts...))
	s.ErrorIs(testFault.Fail(ctx, registry), testError)
	s.NoError(controller.Return(ctx, testFault.Name(), errors.New(testError.Error()), opts...))
	s.ErrorIs(controller.Return(ctx, testFault.Name(), errors.New("different"), opts...), failpointcontrol.ErrConflict)
	s.NoError(testFault.Fail(ctx, registry))
}

func (s *controllerSuite) TestRequestLogForgetsTheOldestIDs() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	ctx := s.Context()
	injected := errors.New("injected")
	install := func(id int) {
		s.NoError(controller.Return(ctx, testFault.Name(), injected, failpointcontrol.Once(), failpointcontrol.WithRequestID(fmt.Sprint(id))))
	}
	for i := range maxRequestIDs + 1 {
		install(i)
		s.ErrorIs(testFault.Fail(ctx, registry), injected)
	}
	install(1)
	s.NoError(testFault.Fail(ctx, registry), "a recent ID is remembered")
	install(0)
	s.ErrorIs(testFault.Fail(ctx, registry), injected, "the oldest ID is forgotten")
}

func (s *controllerSuite) TestCloseWhileWaitingForBlock() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	s.T().Cleanup(controller.Close)
	ctx := s.Context()
	s.NoError(controller.Block(ctx, testFault.Name()))
	waiting := &blockWaitContext{Context: ctx, started: make(chan struct{})}
	result := make(chan error, 1)
	go func() { result <- controller.WaitBlocked(waiting, testFault.Name()) }()
	s.Rcv(waiting.started)
	controller.Close()
	s.ErrorIs(s.Rcv(result), failpointcontrol.ErrNotBlocked)
	s.NoError(controller.Remove(ctx, testFault.Name()))
	s.NoError(controller.RemoveAll(ctx))
	_, err := controller.List(ctx)
	s.NoError(err)
	s.ErrorIs(controller.WaitBlocked(ctx, testFault.Name()), failpointcontrol.ErrNotBlocked)
}

// blockWaitContext signals when a caller reaches the gate's waiting select.
type blockWaitContext struct {
	context.Context
	started chan struct{}
	once    sync.Once
}

func (ctx *blockWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.started) })
	return ctx.Context.Done()
}

func (s *controllerSuite) TestReplacingHeldOnceRetiresOnlyOldHandle() {
	registry := failpointtest.NewRegistry(s.T())
	controller := New(registry, nil, nil)
	s.T().Cleanup(controller.Close)
	ctx := s.Context()
	s.NoError(controller.Block(ctx, testFault.Name(), failpointcontrol.Once()))
	held := make(chan error, 1)
	go func() { held <- testFault.Fail(ctx, registry) }()
	s.NoError(controller.WaitBlocked(ctx, testFault.Name()))

	injected := errors.New("replacement")
	s.NoError(controller.Return(ctx, testFault.Name(), injected, failpointcontrol.Once()))
	s.NoError(s.Rcv(held))
	s.ErrorIs(testFault.Fail(ctx, registry), injected)
	s.NoError(testFault.Fail(ctx, registry))
}

func (s *controllerSuite) TestRequestLogConcurrentDuplicates() {
	ctx := s.Context()
	var log requestLog
	started, fingerprinted, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	errs := make(chan error, 2)
	request := injection{action: failpointcontrol.ActionReturn, returned: errors.New("injected")}
	settings := options.Settings{RequestID: "shared", Scope: map[string]string{"tenant": "acme", "partition": "1"}}
	go func() {
		errs <- log.once(ctx, testFault.Name(), request, settings, func() error {
			close(started)
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	s.Rcv(started)

	// Signal from Error so the retry has started computing its fingerprint before the first mutation finishes.
	retry := injection{action: failpointcontrol.ActionReturn, returned: fingerprintError{fingerprinted}}
	retrySettings := options.Settings{RequestID: "shared", Scope: map[string]string{"partition": "1", "tenant": "acme"}}
	go func() {
		errs <- log.once(ctx, testFault.Name(), retry, retrySettings, func() error {
			return errors.New("duplicate ran")
		})
	}()
	s.Rcv(fingerprinted)
	close(finish)
	s.NoError(s.Rcv(errs))
	s.NoError(s.Rcv(errs))
}

type fingerprintError struct{ called chan struct{} }

func (e fingerprintError) Error() string {
	close(e.called)
	return "injected"
}

func (s *controllerSuite) TestBoundedKeyDiagnostics() {
	controller := New(failpointtest.NewRegistry(s.T()), nil, nil)
	key := strings.Repeat("a", maxKeyBytes+1)
	err := controller.Block(s.Context(), key)
	s.ErrorContains(err, strings.Repeat("a", 128)+"…")
	s.NotContains(err.Error(), key)
}
