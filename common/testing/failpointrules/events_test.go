package failpointrules

import (
	"errors"
	"time"

	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/failpoint"
)

var (
	testFault    = failpoint.NewFaultKey("failpointrules.fault", "A fault key of the tests of failpointrules.")
	testDelayKey = failpoint.NewFaultKey("failpointrules.delay", "A fault key of the tests of failpointrules.")
	errTest      = errors.New("failpointrules: test error")
)

func (s *applierSuite) TestLogEvents() {
	s.Synctest(func(s *applierSuite) {
		logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
		logs := logger.StartCapture()
		ctx := s.Context()
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testFault)
		fp.Return(errTest)
		registry.Set(fp, failpoint.AnyScope)
		s.NoError(registry.SetRules(failpoint.RuleSet{
			Rules: []failpoint.Rule{{
				Key:                   "failpointrules.delay",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults: []failpoint.Fault{{
					Delay: failpoint.Delay{Min: time.Second, Max: time.Second},
				}},
			}},
		}))
		defer registry.OnEvent(LogEvents(logger))()

		s.ErrorIs(testFault.Fail(ctx, registry), errTest)
		s.NoError(testDelayKey.Fail(ctx, registry))

		logs.RequireContains(s.T(), testlogger.CapturedLogPattern{
			Level:   testlogger.Info,
			Message: "Failpoint fired",
			Tags: map[string]any{
				"failpoint-key":       "failpointrules.fault",
				"failpoint-action":    "Return",
				"failpoint-error":     "failpointrules: test error",
				"failpoint-execution": 0,
				"failpoint-rule":      "",
			},
		})
		logs.RequireContains(s.T(), testlogger.CapturedLogPattern{
			Level:   testlogger.Info,
			Message: "Failpoint fired",
			Tags: map[string]any{
				"failpoint-key":       "failpointrules.delay",
				"failpoint-action":    "Pause",
				"failpoint-delay":     time.Second,
				"failpoint-execution": 1,
				"failpoint-rule":      "failpointrules.delay",
			},
		})
	})
}

func (s *applierSuite) TestCountEvents() {
	s.Synctest(func(s *applierSuite) {
		handler := metricstest.NewCaptureHandler()
		capture := handler.StartCapture()
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testFault)
		fp.Return(errTest)
		registry.Set(fp, failpoint.AnyScope)
		s.NoError(registry.SetRules(failpoint.RuleSet{
			Rules: []failpoint.Rule{{
				Key:                   "failpointrules.delay",
				ActivationProbability: 1,
				FireProbability:       1,
				Faults:                []failpoint.Fault{{Delay: failpoint.Delay{Min: time.Second, Max: time.Second}}},
			}},
		}))
		defer registry.OnEvent(CountEvents(handler))()

		s.ErrorIs(testFault.Fail(s.Context(), registry), errTest)
		s.NoError(testDelayKey.Fail(s.Context(), registry))

		snapshot := capture.Snapshot()
		fires := snapshot[metrics.FailpointFires.Name()]
		s.Len(fires, 2)
		s.Equal(map[string]string{"failpoint_key": "failpointrules.fault", "failpoint_action": "Return"}, fires[0].Tags)
		s.Equal(map[string]string{"failpoint_key": "failpointrules.delay", "failpoint_action": "Pause"}, fires[1].Tags)
		activations := snapshot[metrics.FailpointActivations.Name()]
		s.Len(activations, 1)
		s.Equal(map[string]string{"failpoint_key": "failpointrules.delay", "failpoint_active": "true"}, activations[0].Tags)
	})
}
