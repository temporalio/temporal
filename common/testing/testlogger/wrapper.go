package testlogger

import (
	"os"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/testx/testlogger"
	"go.uber.org/zap/zapcore"
)

// TestLogger is a log.Logger implementation that logs to the test's logger
// _but_ will fail the test if log levels _above_ Warn are present
type TestLogger struct {
	*testlogger.Engine[tag.Tag]
	wrapped log.Logger
	level   zapcore.Level
}

type LoggerOption func(*TestLogger)

func logExpectations(t *TestLogger) *TestLogger {
	testlogger.LogExpectations(t.Engine)
	return t
}

// WithLogTags adds tags to the logs emitted by the underlying logger
func WithLogTags(tags ...tag.Tag) LoggerOption {
	return func(t *TestLogger) {
		testlogger.WithLogTags(tags...)(t.Engine)
	}
}

func wrapLogger(l log.Logger) LoggerOption {
	return func(t *TestLogger) {
		t.wrapped = l
		testlogger.WrapLogger[tag.Tag](l)(t.Engine)
	}
}

// SetLogLevel overrides the temporal test log level during this test.
func SetLogLevel(tt CleanupCapableT, level zapcore.Level) LoggerOption {
	return func(t *TestLogger) {
		oldLevel := os.Getenv(log.TestLogLevelEnvVar)
		_ = os.Setenv(log.TestLogLevelEnvVar, level.String())
		tt.Cleanup(func() {
			_ = os.Setenv(log.TestLogLevelEnvVar, oldLevel)
		})

		t.level = level
	}
}

// NewTestLogger creates a new TestLogger that logs to the provided testing.T.
// Mode controls the behavior of the logger for when an expected or unexpected error is encountered.
func NewTestLogger(t TestingT, mode Mode, opts ...LoggerOption) *TestLogger {
	tl := &TestLogger{level: zapcore.DebugLevel}
	tl.Engine = testlogger.NewEngine[tag.Tag](t, mode, nil, func(e *testlogger.Engine[tag.Tag]) {
		tl.Engine = e
		for _, opt := range opts {
			opt(tl)
		}
		if tl.wrapped == nil {
			tl.configureLogger(t)
		}
		testlogger.WrapLogger[tag.Tag](tl.wrapped)(e)
	})
	return tl
}

// WithTags gives you a new logger, copying the tags of the source, appending the provided new Tags
func (tl *TestLogger) WithTags(tags ...tag.Tag) *TestLogger {
	clone := *tl
	clone.Engine = tl.Engine.WithTags(tags...)
	return &clone
}

// With implements log.WithLogger
func (tl *TestLogger) With(tags ...tag.Tag) log.Logger {
	clone := *tl
	clone.Engine = tl.Engine.With(tags...)
	return &clone
}

var _ log.Logger = (*TestLogger)(nil)
var _ log.WithLogger = (*TestLogger)(nil)
