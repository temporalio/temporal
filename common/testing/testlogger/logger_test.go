package testlogger_test

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"testing"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/testx/parallelsuite"
	testxlogger "go.temporal.io/testx/testlogger"
)

type compatibilitySuite struct {
	parallelsuite.Suite[*compatibilitySuite]
}

func TestCompatibilitySuite(t *testing.T) {
	parallelsuite.Run(t, &compatibilitySuite{})
}

func (s *compatibilitySuite) TestWithLoggerPreservesServerInterface() {
	testLogger := testlogger.NewTestLogger(s.T(), testlogger.FailOnExpectedErrorOnly)
	capture := testLogger.StartCapture()

	log.With(testLogger, tag.String("inherited", "value")).Info("with")
	testLogger.WithTags(tag.String("direct", "value")).Info("with-tags")

	s.Equal([]testlogger.CapturedLog{
		{Level: testlogger.Info, Message: "with", Tags: []tag.Tag{tag.String("inherited", "value")}},
		{Level: testlogger.Info, Message: "with-tags", Tags: []tag.Tag{tag.String("direct", "value")}},
	}, capture.Snapshot())
}

type outputT struct {
	*testing.T
	logs []string
}

func (t *outputT) Logf(format string, args ...any) {
	t.logs = append(t.logs, fmt.Sprintf(format, args...))
}

func (s *compatibilitySuite) TestOutputPreservesServerConfiguration(parallelsuite.Sequential) {
	s.T().Setenv(log.TestLogFormatEnvVar, "json")
	s.T().Setenv(log.TestLogLevelEnvVar, "info")
	s.T().Setenv(log.TestLogFileEnvVar, "")
	tb := &outputT{T: s.T()}
	logger := testlogger.NewTestLogger(tb, testlogger.FailOnAnyUnexpectedError,
		testlogger.WithLogTags(tag.String("inherited", "value")),
	)
	logger.Debug("filtered")
	_, file, line, _ := runtime.Caller(0)
	logger.Info("visible", tag.Int("count", 7))

	s.Len(tb.logs, 1)
	var record map[string]any
	s.NoError(json.Unmarshal([]byte(tb.logs[0]), &record))
	delete(record, "ts")
	s.Equal(map[string]any{
		"level": "info", "msg": "visible", "count": float64(7), "inherited": "value",
		"logging-call-at": fmt.Sprintf("%s:%d", file, line+1),
	}, record)
}

func (s *compatibilitySuite) TestLazyLoggerCapturesDebugAtInfoLevel(parallelsuite.Sequential) {
	s.T().Setenv(log.TestLogFormatEnvVar, "json")
	s.T().Setenv(log.TestLogLevelEnvVar, "info")
	s.T().Setenv(log.TestLogFileEnvVar, "")
	tb := &outputT{T: s.T()}
	testLogger := testlogger.NewTestLogger(tb, testlogger.FailOnExpectedErrorOnly)
	capture := testLogger.StartCapture()
	expected := testLogger.Expect(testlogger.Debug, "captured debug", tag.WorkflowID("wf-testlogger"))

	tagFnCalls := 0
	lazy := log.NewLazyLogger(testLogger, func() []tag.Tag {
		tagFnCalls++
		return []tag.Tag{tag.WorkflowID("wf-testlogger")}
	})
	lazy.Debug("captured debug", tag.String("call", "1"))

	s.Equal(1, tagFnCalls)
	s.Empty(tb.logs)
	s.True(expected.Matched())
	snapshot := capture.Snapshot()
	s.Len(snapshot, 1)
	s.Equal(testlogger.Debug, snapshot[0].Level)
	s.Equal("captured debug", snapshot[0].Message)
	s.ElementsMatch([]tag.Tag{tag.WorkflowID("wf-testlogger"), tag.String("call", "1")}, snapshot[0].Tags)
}

func (s *compatibilitySuite) TestFailureReportsCaller() {
	if level := os.Getenv("TESTLOGGER_FAILURE_PROBE"); level != "" {
		logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError)
		switch level {
		case "Error":
			logger.Error("unexpected")
		case "DPanic":
			logger.DPanic("unexpected")
		case "Panic":
			logger.Panic("unexpected")
		case "Fatal":
			logger.Fatal("unexpected")
		case "Capture":
			logger.StartCapture().RequireContains(s.T(), testlogger.CapturedLogPattern{Message: "missing"})
		default:
			s.T().Fatalf("unknown failure probe %q", level)
		}
		return
	}
	for _, level := range []string{"Error", "DPanic", "Panic", "Fatal", "Capture"} {
		s.Run(level, func(s *compatibilitySuite) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestCompatibilitySuite$/^TestFailureReportsCaller$")
			cmd.Env = append(os.Environ(), "TESTLOGGER_FAILURE_PROBE="+level)
			output, err := cmd.CombinedOutput()
			s.Error(err)
			s.Regexp(`logger_test.go:[0-9]+: (FAIL: Unexpected|captured log pattern not found)`, string(output))
		})
	}
}

type customTag struct{}

func (customTag) Key() string { return "custom" }
func (customTag) Value() any  { return "value" }

func (s *compatibilitySuite) TestCustomTagsSurviveAdapter(parallelsuite.Sequential) {
	s.T().Setenv(log.TestLogFormatEnvVar, "json")
	s.T().Setenv(log.TestLogFileEnvVar, "")
	tb := &outputT{T: s.T()}
	logger := testlogger.NewTestLogger(tb, testlogger.FailOnAnyUnexpectedError)
	expected := logger.Expect(testlogger.Info, "message", customTag{})
	capture := logger.StartCapture(customTag{})
	logger.Info("message", customTag{})

	s.Len(tb.logs, 1)
	var record map[string]any
	s.NoError(json.Unmarshal([]byte(tb.logs[0]), &record))
	s.Equal("value", record["custom"])
	s.True(expected.Matched())
	s.Len(capture.Snapshot(), 1)
	s.Equal("value", capture.Snapshot()[0].Tags[0].Value())
}

func (s *compatibilitySuite) TestOptionsReceiveInitializedLogger() {
	var expected *testlogger.Expectation
	logger := testlogger.NewTestLogger(s.T(), testlogger.FailOnAnyUnexpectedError, func(logger *testlogger.TestLogger) {
		s.Same(s.T(), logger.T())
		logger.FailOnFatal(false)
		expected = logger.Expect(testlogger.Info, "configured")
	})
	logger.Info("configured")
	s.True(expected.Matched())
}

func (s *compatibilitySuite) TestExpectationOutputPreservesCaller(parallelsuite.Sequential) {
	s.T().Setenv(log.TestLogFormatEnvVar, "json")
	s.T().Setenv(log.TestLogFileEnvVar, "")
	tb := &outputT{T: s.T()}
	logger := testlogger.NewTestLogger(tb, testlogger.FailOnAnyUnexpectedError, func(logger *testlogger.TestLogger) {
		testxlogger.LogExpectations(logger.Engine)
	})
	_, file, line, _ := runtime.Caller(0)
	logger.Expect(testlogger.Info, "expected")
	s.Len(tb.logs, 1)
	var record map[string]any
	s.NoError(json.Unmarshal([]byte(tb.logs[0]), &record))
	s.Equal(fmt.Sprintf("%s:%d", file, line+1), record["logging-call-at"])
	s.Contains(record["msg"], "TestLogger::Expecting")
}
