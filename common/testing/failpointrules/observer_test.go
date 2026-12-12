package failpointrules

import (
	"os"
	"os/exec"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/failpoint"
)

func (s *applierSuite) TestStructuredObserver() {
	s.Synctest(func(s *applierSuite) {
		logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
		logs := logger.StartCapture()
		spans := tracetest.NewSpanRecorder()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
		ctx, span := provider.Tracer("test").Start(s.Context(), "request")
		defer span.End()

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
		stop := registry.ObserveWithContext(NewObserver(logger))

		s.ErrorIs(testFault.Fail(ctx, registry), errTest)
		s.NoError(testDelayKey.Fail(ctx, registry))
		s.NoError(stop(ctx))
		span.End()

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
				"failpoint-action":    "Delay",
				"failpoint-delay":     time.Second,
				"failpoint-execution": 1,
				"failpoint-rule":      "failpointrules.delay",
			},
		})
		s.Len(spans.Ended(), 1)
		events := spans.Ended()[0].Events()
		s.Len(events, 3)
		s.Equal([]string{"failpoint.fire", "failpoint.activation", "failpoint.fire"},
			[]string{events[0].Name, events[1].Name, events[2].Name})
		s.Contains(events[0].Attributes, attribute.String("failpoint-error", "failpointrules: test error"))
		s.Contains(events[2].Attributes, attribute.String("failpoint-delay", "1s"))
	})
}

func (s *applierSuite) TestStructuredObserverDoesNotWriteStdout() {
	cmd := exec.CommandContext(s.Context(), os.Args[0], "-test.run=^TestApplierSuite$/^TestStructuredObserver$")
	out, err := cmd.Output()
	s.NoError(err, "%s", out)
	// A run with coverage adds a coverage line after PASS. Anything else on stdout is a log line.
	s.Regexp(`\APASS\n(coverage: [^\n]*\n)?\z`, string(out))
}
