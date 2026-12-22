package failpoint_test

import (
	"context"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type eventSuite struct {
	parallelsuite.Suite[*eventSuite]
}

func TestEventSuite(t *testing.T) {
	parallelsuite.Run(t, &eventSuite{})
}

type recorder struct {
	events []failpoint.Event
}

func (r *recorder) record(_ context.Context, e failpoint.Event) {
	r.events = append(r.events, e)
}

func (r *recorder) take() []failpoint.Event {
	events := r.events
	r.events = nil
	return events
}

func (s *eventSuite) TestRuleEvents() {
	registry := failpoint.NewRegistry()
	rec := &recorder{}
	remove := registry.OnEvent(rec.record)
	s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{
		{Key: "test.switch", Scope: tenant.Matches("other"), FireProbability: 1, Faults: []failpoint.Fault{{}}},
		{Key: "test.switch", Scope: tenant.Matches("acme"), ActivationProbability: 1, FireProbability: 1, Faults: []failpoint.Fault{{}}},
	}}))

	s.False(testSwitch.Trip(s.Context(), registry))
	s.Empty(rec.take(), "a key without a scope match emits no activation")
	s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("acme")))
	rule := failpoint.Decision{KeyName: "test.switch", RulePattern: "test.switch"}
	s.Equal([]failpoint.Event{
		failpoint.Activation{Decision: rule, Active: true},
		failpoint.Fire{Decision: rule, ExecutionNumber: 1, Action: failpoint.ActionReturn},
	}, rec.take())
	s.False(testSwitch.Trip(s.Context(), registry, tenant.Is("other")))
	s.False(testSwitch.Trip(s.Context(), registry, tenant.Is("other")))
	s.Equal([]failpoint.Event{failpoint.Activation{Decision: rule, Active: false}}, rec.take())

	remove()
	s.True(testSwitch.Trip(s.Context(), registry, tenant.Is("acme")))
	s.Empty(rec.take(), "a removed handler gets no events")
}

func (s *eventSuite) TestRegisteredFailpointEvents() {
	registry := failpoint.NewRegistry()
	rec := &recorder{}
	registry.OnEvent(rec.record)
	registry.OnEvent(func(context.Context, failpoint.Event) {})
	registry.Set(failpoint.New(testSwitch).On(failpoint.Once), failpoint.AnyScope)

	s.True(testSwitch.Trip(s.Context(), registry))
	s.Equal([]failpoint.Event{failpoint.Fire{KeyName: "test.switch", Action: failpoint.ActionReturn}}, rec.take())
	s.False(testSwitch.Trip(s.Context(), registry))
	s.Empty(rec.take(), "a spent action emits no fire")
}

func (s *eventSuite) TestRegisteredCallbackEvents() {
	registry, fp := registryWithFailpoint(s.T(), testFault)
	rec := &recorder{}
	registry.OnEvent(rec.record)
	fp.Call(func(context.Context) error { return errBoom })
	s.ErrorIs(testFault.Fail(s.Context(), registry), errBoom)
	s.Equal([]failpoint.Event{failpoint.Fire{KeyName: testFault.Name(), Action: failpoint.ActionCall, Err: errBoom}}, rec.take())

	fp.Call(func(context.Context) error { panic("callback") }) //nolint:forbidigo // exercises reporting during panic unwinding
	s.PanicsWithValue("callback", func() { _ = testFault.Fail(s.Context(), registry) })
	s.Equal([]failpoint.Event{failpoint.Fire{KeyName: testFault.Name(), Action: failpoint.ActionCall}}, rec.take())
}

func (s *eventSuite) TestRegisteredPanicEvent() {
	registry, fp := registryWithFailpoint(s.T(), testFault)
	rec := &recorder{}
	registry.OnEvent(func(ctx context.Context, event failpoint.Event) {
		rec.record(s.Context(), event)
		// The handler can take the failpoint lock before the captured action panics.
		fp.Disable()
	})
	fp.Panic(errBoom)

	s.PanicsWithValue(errBoom, func() { _ = testFault.Fail(s.Context(), registry) })
	s.Equal([]failpoint.Event{failpoint.Fire{KeyName: testFault.Name(), Action: failpoint.ActionPanic}}, rec.take())
	s.NoError(testFault.Fail(s.Context(), registry))
}

func (s *eventSuite) TestNilHandlerPanics() {
	s.Panics(func() { failpoint.NewRegistry().OnEvent(nil) })
}
