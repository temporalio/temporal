package testlogger_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testlogger"
)

type captureSuite struct {
	parallelsuite.Suite[*captureSuite]
}

func TestCapture(t *testing.T) {
	parallelsuite.Run(t, &captureSuite{})
}

func (s *captureSuite) TestCaptureLifecycle() {
	testLogger := newEngine(s.T(), testlogger.FailOnExpectedErrorOnly)
	testLogger.Info("before") // won't be captured

	capture := testLogger.StartCapture()
	testLogger.Debug("debug", field{"key", "value"})
	testLogger.Info("info")
	testLogger.Warn("warn")
	testLogger.Error("error")

	testLogger.StopCapture(capture)
	testLogger.Info("after") // won't be captured

	s.Equal([]testlogger.CapturedLog[field]{
		{Level: testlogger.Debug, Message: "debug", Tags: []field{field{"key", "value"}}},
		{Level: testlogger.Info, Message: "info"},
		{Level: testlogger.Warn, Message: "warn"},
		{Level: testlogger.Error, Message: "error"},
	}, capture.Snapshot())
}

func (s *captureSuite) TestCaptureSharesStateWithDerivedLoggers() {
	testLogger := newEngine(s.T(), testlogger.FailOnExpectedErrorOnly)
	capture := testLogger.StartCapture()

	testLogger.With(field{"inherited", "value"}).Info("with")
	testLogger.WithTags(field{"direct", "value"}).Info("with-tags")

	s.Equal([]testlogger.CapturedLog[field]{
		{Level: testlogger.Info, Message: "with", Tags: []field{field{"inherited", "value"}}},
		{Level: testlogger.Info, Message: "with-tags", Tags: []field{field{"direct", "value"}}},
	}, capture.Snapshot())
}

func (s *captureSuite) TestCaptureFiltersIndependently() {
	testLogger := newEngine(s.T(), testlogger.FailOnExpectedErrorOnly)
	all := testLogger.StartCapture()
	matching := testLogger.StartCapture(field{"keep", "true"})

	testLogger.Info("excluded")
	testLogger.Info("included", field{"keep", "true"})

	s.Len(all.Snapshot(), 2)
	s.Equal([]testlogger.CapturedLog[field]{{
		Level:   testlogger.Info,
		Message: "included",
		Tags:    []field{field{"keep", "true"}},
	}}, matching.Snapshot())
}

func (s *captureSuite) TestCaptureSnapshotIsDefensiveCopy() {
	testLogger := newEngine(s.T(), testlogger.FailOnExpectedErrorOnly)
	capture := testLogger.StartCapture()
	tags := []field{field{"key", "original"}}

	testLogger.Info("message", tags...)
	tags[0] = field{"key", "mutated input"}

	// mutate the snapshot
	first := capture.Snapshot()
	first[0].Message = "mutated snapshot"
	first[0].Tags[0] = field{"key", "mutated snapshot"}

	s.Equal([]testlogger.CapturedLog[field]{{
		Level:   testlogger.Info,
		Message: "message",
		Tags:    []field{field{"key", "original"}},
	}}, capture.Snapshot())
}

func (s *captureSuite) TestCaptureRequireContains() {
	testLogger := newEngine(s.T(), testlogger.FailOnExpectedErrorOnly)
	capture := testLogger.StartCapture()
	testLogger.Error("failed", field{"operation", "StartOperation"}, field{"attempt-start", time.Now()}, field{"error", errors.New("failure")})

	s.Run("matching pattern", func(s *captureSuite) {
		capture.RequireContains(s.T(), testlogger.CapturedLogPattern[field]{
			Level:   testlogger.Error,
			Message: "failed",
			Tags: map[string]any{
				"operation":     "StartOperation",
				"attempt-start": testlogger.AnyTagValue,
				"error":         "failure",
			},
		})
	})

	s.Run("mismatched tag", func(s *captureSuite) {
		recorder := &mockT{T: s.T()}
		capture.RequireContains(recorder, testlogger.CapturedLogPattern[field]{
			Level:   testlogger.Error,
			Message: "failed",
			Tags: map[string]any{
				"operation":     "CancelOperation", // mismatch!
				"attempt-start": testlogger.AnyTagValue,
				"error":         "failure",
			},
		})
		failure := recorder.failure.Load()
		s.NotNil(failure)
		s.Contains(*failure, "candidate 1 tag mismatch")
		s.Contains(*failure, "CancelOperation")
		s.Contains(*failure, "StartOperation")
	})

	// A pattern with an extra tag matches nothing.
	s.Run("extra tag", func(s *captureSuite) {
		recorder := &mockT{T: s.T()}
		capture.RequireContains(recorder, testlogger.CapturedLogPattern[field]{
			Level:   testlogger.Error,
			Message: "failed",
			Tags: map[string]any{
				"operation":     "StartOperation",
				"attempt-start": testlogger.AnyTagValue,
				"error":         "failure",
				"unexpected":    "value", // extra!
			},
		})
		failure := recorder.failure.Load()
		s.NotNil(failure)
		s.Contains(*failure, "unexpected")
	})

	s.Run("missing level and message", func(s *captureSuite) {
		recorder := &mockT{T: s.T()}
		capture.RequireContains(recorder, testlogger.CapturedLogPattern[field]{
			Level:   testlogger.Warn,
			Message: "missing",
			// missing!
		})
		failure := recorder.failure.Load()
		s.NotNil(failure)
		s.Contains(*failure, `Error "failed" operation=StartOperation`)
		s.NotContains(*failure, "zapcore")
	})
}

func (s *captureSuite) TestCaptureRecordsConcurrentDerivedLoggers() {
	testLogger := newEngine(s.T(), testlogger.FailOnExpectedErrorOnly)
	capture := testLogger.StartCapture()

	const (
		loggerCount   = 10
		recordsPerLog = 20
	)
	var wg sync.WaitGroup
	for loggerID := range loggerCount {
		derived := testLogger.With(field{"logger-id", loggerID})
		wg.Go(func() {
			for range recordsPerLog {
				derived.Info("concurrent")
			}
		})
	}
	s.Join(&wg)

	s.Len(capture.Snapshot(), loggerCount*recordsPerLog)
}
