package failpoint_test

import (
	"context"
	"sync"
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
	mu     sync.Mutex
	events []failpoint.Event
}

func (r *recorder) record(_ context.Context, e failpoint.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *recorder) take() []failpoint.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	events := r.events
	r.events = nil
	return events
}

func (s *eventSuite) TestRuleEvents() {
	registry := failpoint.NewRegistry()
	rec := &recorder{}
	remove := registry.OnEvent(rec.record)
	s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
		Key: "test.switch", ActivationProbability: 1, FireProbability: 1, Faults: []failpoint.Fault{{}},
	}}}))

	s.True(testSwitch.Trip(registry, tenant.Is("acme")))
	rule := failpoint.Decision{Name: "test.switch", Rule: true, Pattern: "test.switch"}
	s.Equal([]failpoint.Event{
		failpoint.Activation{Decision: rule, Active: true},
		failpoint.Fire{Decision: rule, Scope: tenant.Is("acme").String(), Execution: 1, Action: failpoint.ActionReturn},
	}, rec.take())

	remove()
	s.True(testSwitch.Trip(registry, tenant.Is("acme")))
	s.Empty(rec.take(), "a removed handler gets no events")
}

func (s *eventSuite) TestRegisteredFailpointEvents() {
	registry := failpoint.NewRegistry()
	rec := &recorder{}
	registry.OnEvent(rec.record)
	registry.OnEvent(func(context.Context, failpoint.Event) {})
	failpoint.New(testSwitch).On()
	registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)

	s.True(testSwitch.Trip(registry))
	s.Equal([]failpoint.Event{failpoint.Fire{Decision: failpoint.Decision{Name: "test.switch"}, Action: failpoint.ActionReturn}}, rec.take())
}

func (s *eventSuite) TestNilHandlerPanics() {
	s.Panics(func() { failpoint.NewRegistry().OnEvent(nil) })
}
