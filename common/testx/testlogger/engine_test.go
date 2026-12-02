package testlogger_test

import (
	"fmt"
	"sync/atomic"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testlogger"
)

type engineSuite struct {
	parallelsuite.Suite[*engineSuite]
}

func TestEngine(t *testing.T) {
	parallelsuite.Run(t, &engineSuite{})
}

type field struct {
	key   string
	value any
}

func (f field) Key() string { return f.key }
func (f field) Value() any  { return f.value }

type discardLogger struct{}

func (discardLogger) Debug(string, ...field)  {}
func (discardLogger) Info(string, ...field)   {}
func (discardLogger) Warn(string, ...field)   {}
func (discardLogger) Error(string, ...field)  {}
func (discardLogger) DPanic(string, ...field) {}
func (discardLogger) Panic(string, ...field)  {}
func (discardLogger) Fatal(string, ...field)  {}

func (s *engineSuite) TestEngineUsesCallerFieldType() {
	logger := testlogger.NewEngine[field](s.T(), testlogger.FailOnAnyUnexpectedError, discardLogger{})
	expected := logger.Expect(testlogger.Error, "expected error", field{"code", "4[0-9]+"})
	capture := logger.StartCapture(field{"tenant", "one"})

	logger.WithTags(field{"tenant", "one"}).Error("expected error", field{"code", 404})
	logger.Info("another tenant", field{"tenant", "two"})

	s.True(expected.Matched())
	s.Equal([]testlogger.CapturedLog[field]{
		{
			Level:   testlogger.Error,
			Message: "expected error",
			Tags: []field{
				{"code", 404},
				{"tenant", "one"},
			},
		},
	}, capture.Snapshot())
	capture.RequireContains(s.T(), testlogger.CapturedLogPattern[field]{
		Level:   testlogger.Error,
		Message: "expected error",
		Tags:    map[string]any{"code": 404},
	})

	logger.StopCapture(capture)
	logger.Info("not captured", field{"tenant", "one"})

	s.Len(capture.Snapshot(), 1)
	expected.Forget()
}

type panicLogger struct{ discardLogger }

func (panicLogger) Panic(message string, _ ...field) { panic(message) }

func newEngine(t testlogger.TestingT, mode testlogger.Mode) *testlogger.Engine[field] {
	return testlogger.NewEngine[field](t, mode, panicLogger{})
}

// mockT wraps a testing.T such that we can know if a test is failed.
type mockT struct {
	*testing.T
	failure atomic.Pointer[string]
}

// Errorf implements testlogger.TestingT.
func (m *mockT) Errorf(msg string, args ...any) {
	s := fmt.Sprintf("ERROR: "+msg, args...)
	m.failure.Store(&s)
}

// Fail implements testlogger.TestingT.
func (m *mockT) Fail() {
	s := "Fail() called"
	m.failure.Store(&s)
}

// FailNow implements testlogger.TestingT.
func (m *mockT) FailNow() {
	s := "FailNow() called"
	m.failure.Store(&s)
}

// Failed implements testlogger.TestingT.
func (m *mockT) Failed() bool {
	return m.failure.Load() != nil
}

// Fatal implements testlogger.TestingT.
func (m *mockT) Fatal(args ...any) {
	s := fmt.Sprintf("FATAL: %v", args...)
	m.failure.Store(&s)
}

// Fatalf implements testlogger.TestingT.
func (m *mockT) Fatalf(format string, args ...any) {
	s := fmt.Sprintf(format, args...)
	m.failure.Store(&s)
}

var _ testlogger.TestingT = (*mockT)(nil)

func (s *engineSuite) assertMatches(level testlogger.Level, msg string, tags []field) {
	tl := newEngine(s.T(), testlogger.FailOnAnyUnexpectedError)
	tl.Expect(level, msg, tags...)

	switch level {
	case testlogger.Error:
		tl.Error(msg, tags...)
	case testlogger.Fatal:
		s.Panics(func() {
			tl.Fatal(msg, tags...)
		})
	case testlogger.DPanic:
		s.NotPanics(func() {
			tl.DPanic(msg, tags...)
		})
	case testlogger.Panic:
		s.Panics(func() {
			tl.Panic(msg, tags...)
		})
	default:
		s.Failf("unknown log level", "level %s", level)
	}
}

func (s *engineSuite) TestTestLogger_ExpectationsMatch() {
	for _, level := range []testlogger.Level{testlogger.Error, testlogger.DPanic, testlogger.Panic, testlogger.Fatal} {
		s.Run(level.String()+" with tags", func(s *engineSuite) {
			s.assertMatches(level, "message with tags", []field{field{"key", "value"}})
		})
		s.Run(level.String()+" without tags", func(s *engineSuite) {
			s.assertMatches(level, "message without tags", nil)
		})
		s.Run(level.String()+" no message only tags", func(s *engineSuite) {
			s.assertMatches(level, "", []field{field{"key", "value"}})
		})
	}

}

func (s *engineSuite) TestTestLogger_InfoExpectationMatchCount() {
	tl := newEngine(s.T(), testlogger.FailOnAnyUnexpectedError)
	expected := tl.Expect(testlogger.Info, "expected info", field{"key", "value"})
	s.False(expected.Matched())
	s.Zero(expected.MatchCount())

	tl.Info("expected info", field{"key", "other"})
	s.False(expected.Matched())
	s.Zero(expected.MatchCount())

	tl.Info("expected info", field{"key", "value"})
	s.True(expected.Matched())
	s.Equal(int64(1), expected.MatchCount())

	tl.Info("expected info", field{"key", "value"})
	s.Equal(int64(2), expected.MatchCount())
}

func (s *engineSuite) assertFails(level testlogger.Level, msg string, tags []field) {
	mt := &mockT{T: s.T()}
	tl := newEngine(mt, testlogger.FailOnAnyUnexpectedError)

	switch level {
	case testlogger.Error:
		tl.Error(msg, tags...)
		s.True(mt.Failed())
	case testlogger.Fatal:
		tl.Fatal(msg, tags...)
		s.True(mt.Failed())
	case testlogger.DPanic:
		tl.DPanic(msg, tags...)
		s.True(mt.Failed())
	case testlogger.Panic:
		tl.Panic(msg, tags...)
		s.True(mt.Failed())
	default:
		s.Failf("unknown log level", "level %s", level)
	}
}

func (s *engineSuite) TestTestLogger_Uncaught() {
	// Non-panicking levels
	for _, level := range []testlogger.Level{testlogger.Error, testlogger.DPanic} {
		s.Run(level.String()+" with tags", func(s *engineSuite) {
			s.assertFails(level, "message with tags", []field{field{"key", "value"}})
		})
		s.Run(level.String()+" without tags", func(s *engineSuite) {
			s.assertFails(level, "message without tags", nil)
		})
		s.Run(level.String()+" no message only tags", func(s *engineSuite) {
			s.assertFails(level, "", []field{field{"key", "value"}})
		})
	}
	// Panicking levels
	for _, level := range []testlogger.Level{testlogger.Panic, testlogger.Fatal} {
		s.Run(level.String()+" with tags", func(s *engineSuite) {
			s.Panics(func() {
				s.assertFails(level, "message with tags", []field{field{"key", "value"}})
			})
		})
		s.Run(level.String()+" without tags", func(s *engineSuite) {
			s.Panics(func() {
				s.assertFails(level, "message without tags", nil)
			})
		})
		s.Run(level.String()+" no message only tags", func(s *engineSuite) {
			s.Panics(func() {
				s.assertFails(level, "", []field{field{"key", "value"}})
			})
		})
	}
}

// TestTestLogger_Failure_StickyOnAnyUnexpected verifies that Failure() captures
// the first failure-worthy log in FailOnAnyUnexpectedError mode and that
// subsequent failures do not overwrite it (first-failure-wins via CAS).
func (s *engineSuite) TestTestLogger_Failure_StickyOnAnyUnexpected() {
	mt := &mockT{T: s.T()}
	tl := newEngine(mt, testlogger.FailOnAnyUnexpectedError)
	s.Nil(tl.Failure())

	fields := []field{{"code", 400}}
	tl.Error("first", fields...)
	first := tl.Failure()
	s.NotNil(first)
	s.Equal(testlogger.Error, first.Level)
	s.Equal("first", first.Msg)
	s.NotEmpty(first.Stack)

	fields[0] = field{"code", 500}
	tl.Error("second", fields...)
	s.Same(first, tl.Failure(), "first failure should win")
	s.Equal([]field{{"code", 400}}, first.Tags)
}

// TestTestLogger_Failure_OnExpectedMatch is the soft-assert path: in
// FailOnExpectedErrorOnly mode, an Error matching a registered expectation
// (e.g. a failed assertion tag) should mark Failure().
func (s *engineSuite) TestTestLogger_Failure_OnExpectedMatch() {
	mt := &mockT{T: s.T()}
	tl := newEngine(mt, testlogger.FailOnExpectedErrorOnly)
	tl.Expect(testlogger.Error, ".*", field{"failed-assertion", true})
	s.Nil(tl.Failure())

	tl.Error("failed assertion: bad", field{"failed-assertion", true})

	f := tl.Failure()
	s.NotNil(f)
	s.Equal("failed assertion: bad", f.Msg)
}

// TestTestLogger_Failure_NoMatch verifies that FailOnExpectedErrorOnly remains an
// escape hatch: an Error with no matching expectation does not flip Failure().
func (s *engineSuite) TestTestLogger_Failure_NoMatch() {
	mt := &mockT{T: s.T()}
	tl := newEngine(mt, testlogger.FailOnExpectedErrorOnly)
	s.Nil(tl.Failure())

	tl.Error("ignored")
	s.Nil(tl.Failure())
}
