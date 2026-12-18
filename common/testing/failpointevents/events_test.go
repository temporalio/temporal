package failpointevents

import (
	"errors"
	"slices"
	"testing"
	"time"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

type eventsSuite struct {
	parallelsuite.Suite[*eventsSuite]
}

func TestEventsSuite(t *testing.T) {
	parallelsuite.Run(t, &eventsSuite{})
}

var (
	testFault    = failpoint.NewFaultKey("failpointevents.fault", "A fault key of the tests of failpointevents.")
	testDelayKey = failpoint.NewFaultKey("failpointevents.delay", "A fault key of the tests of failpointevents.")
	errTest      = errors.New("failpointevents: test error")
)

func (s *eventsSuite) TestLogEvents() {
	s.Synctest(func(s *eventsSuite) {
		logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
		logs := logger.StartCapture()
		ctx := s.Context()
		registry := failpointtest.NewRegistry(s.T())
		fp := failpoint.New(testFault)
		fp.Return(errTest)
		registry.Set(fp, failpoint.AnyScope)
		s.NoError(registry.SetRules(failpoint.RuleSet{
			Rules: []failpoint.Rule{{
				Key:                   "failpointevents.delay",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults: []failpoint.Fault{{
					Delay: failpoint.Delay{Min: time.Second, Max: time.Second},
				}},
			}},
		}))
		defer registry.OnEvent(logEvents(logger))()

		s.ErrorIs(testFault.Fail(ctx, registry), errTest)
		s.NoError(testDelayKey.Fail(ctx, registry))

		logs.RequireContains(s.T(), testlogger.CapturedLogPattern{
			Level:   testlogger.Info,
			Message: "Failpoint fired",
			Tags: map[string]any{
				"failpoint-key":       "failpointevents.fault",
				"failpoint-action":    "Return",
				"failpoint-error":     "failpointevents: test error",
				"failpoint-execution": 0,
				"failpoint-rule":      "",
			},
		})
		logs.RequireContains(s.T(), testlogger.CapturedLogPattern{
			Level:   testlogger.Info,
			Message: "Failpoint rule activation",
			Tags: map[string]any{
				"failpoint-key":  "failpointevents.delay",
				"failpoint-rule": "failpointevents.delay",
				"active":         true,
			},
		})
		logs.RequireContains(s.T(), testlogger.CapturedLogPattern{
			Level:   testlogger.Info,
			Message: "Failpoint fired",
			Tags: map[string]any{
				"failpoint-key":       "failpointevents.delay",
				"failpoint-action":    "Pause",
				"failpoint-delay":     time.Second,
				"failpoint-execution": 1,
				"failpoint-rule":      "failpointevents.delay",
			},
		})
	})
}

func (s *eventsSuite) TestMetricEvents() {
	s.Synctest(func(s *eventsSuite) {
		handler := metricstest.NewCaptureHandler()
		capture := handler.StartCapture()
		bindings := &counterBindings{Handler: handler}
		registry := failpointtest.NewRegistry(s.T())
		fp := failpoint.New(testFault)
		fp.Return(errTest)
		registry.Set(fp, failpoint.AnyScope)
		s.NoError(registry.SetRules(failpoint.RuleSet{
			Rules: []failpoint.Rule{{
				Key:                   "failpointevents.delay",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{Delay: failpoint.Delay{Min: time.Second, Max: time.Second}}},
			}},
		}))
		stop := ObserveEvents(registry, testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError), bindings)

		s.ErrorIs(testFault.Fail(s.Context(), registry), errTest)
		s.NoError(testDelayKey.Fail(s.Context(), registry))
		s.ElementsMatch([]string{metrics.FailpointActivations.Name(), metrics.FailpointFires.Name()}, bindings.names)

		snapshot := capture.Snapshot()
		fires := snapshot[metrics.FailpointFires.Name()]
		s.Len(fires, 2)
		s.Equal(map[string]string{"failpoint_action": "Return"}, fires[0].Tags)
		s.Equal(map[string]string{"failpoint_action": "Pause"}, fires[1].Tags)
		activations := snapshot[metrics.FailpointActivations.Name()]
		s.Len(activations, 1)
		s.Equal(map[string]string{}, activations[0].Tags)

		// A stopped observer counts nothing.
		stop()
		s.ErrorIs(testFault.Fail(s.Context(), registry), errTest)
		s.Len(capture.Snapshot()[metrics.FailpointFires.Name()], 2)
	})
}

type counterBindings struct {
	metrics.Handler
	names []string
}

func (b *counterBindings) Counter(name string) metrics.CounterIface {
	b.names = append(b.names, name)
	return b.Handler.Counter(name)
}

func (s *eventsSuite) TestModuleWithoutMetrics() {
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
	logs := logger.StartCapture()
	registry := failpointtest.NewRegistry(s.T())
	fp := failpoint.New(testFault)
	fp.Return(errTest)
	registry.Set(fp, failpoint.AnyScope)
	fires := func() int {
		return len(slices.DeleteFunc(logs.Snapshot(), func(l testlogger.CapturedLog) bool { return l.Message != "Failpoint fired" }))
	}

	// The fire during the construction of the graph is observed.
	app := fxtest.New(s.T(),
		fx.Supply(registry),
		fx.Provide(func() log.Logger { return logger }),
		Module,
		fx.Invoke(func(r *failpoint.Registry) {
			s.ErrorIs(testFault.Fail(s.Context(), r), errTest)
		}),
	)
	s.Equal(1, fires())

	// Stopping the app stops the observer.
	app.RequireStart().RequireStop()
	s.ErrorIs(testFault.Fail(s.Context(), registry), errTest)
	s.Equal(1, fires())
}

func (s *eventsSuite) TestDetachAfterFailedConstruction() {
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
	logs := logger.StartCapture()
	registry := failpointtest.NewRegistry(s.T())
	fp := failpoint.New(testFault)
	fp.Return(errTest)
	registry.Set(fp, failpoint.AnyScope)
	fires := func() int {
		return len(slices.DeleteFunc(logs.Snapshot(), func(l testlogger.CapturedLog) bool { return l.Message != "Failpoint fired" }))
	}

	// No stop hook runs when the graph fails, so the observer stays until the detacher removes it.
	detacher := &Detacher{}
	app := fx.New(
		fx.NopLogger,
		fx.Supply(registry, detacher),
		fx.Provide(
			func() log.Logger { return logger },
			func() metrics.Handler { return metrics.NoopMetricsHandler },
		),
		Module,
		fx.Invoke(func(r *failpoint.Registry) error {
			s.ErrorIs(testFault.Fail(s.Context(), r), errTest)
			return errTest
		}),
	)
	s.ErrorIs(app.Err(), errTest)
	s.Equal(1, fires(), "the failed construction is still observed")
	s.ErrorIs(testFault.Fail(s.Context(), registry), errTest)
	s.Equal(2, fires())

	detacher.Detach()
	detacher.Detach()
	s.ErrorIs(testFault.Fail(s.Context(), registry), errTest)
	s.Equal(2, fires())
}
