// TODO: Remove this forwarding file once all callers use go.temporal.io/testx/testlogger.

package testlogger

import (
	"os"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/testx/testlogger"
	"go.uber.org/zap/zapcore"
)

const (
	Debug                    = testlogger.Debug
	Info                     = testlogger.Info
	Warn                     = testlogger.Warn
	Error                    = testlogger.Error
	FailOnAnyUnexpectedError = testlogger.FailOnAnyUnexpectedError
	FailOnExpectedErrorOnly  = testlogger.FailOnExpectedErrorOnly
)

// AnyTagValue matches any formatted value for a tag that must be present.
var AnyTagValue = testlogger.AnyTagValue

type (
	CapturedLog        = testlogger.CapturedLog[tag.Tag]
	CapturedLogPattern = testlogger.CapturedLogPattern[tag.Tag]
	Capture            = testlogger.Capture[tag.Tag]
	Level              = testlogger.Level
	Mode               = testlogger.Mode
	TestingT           = testlogger.TestingT
	CleanupCapableT    = testlogger.CleanupCapableT
	Expectation        = testlogger.Expectation[tag.Tag]
)

// TODO: Remove the options once callers outside this repository use TestLogger.WithTags and set the log level directly.

// LoggerOption is an option that callers outside this repository pass to NewTestLogger.
type LoggerOption func(*TestLogger)

// WithLogTags adds tags to the logs emitted by the underlying logger
func WithLogTags(tags ...tag.Tag) LoggerOption {
	return func(t *TestLogger) {
		testlogger.WithLogTags(tags...)(t.Engine)
	}
}

// SetLogLevel overrides the temporal test log level during this test.
func SetLogLevel(tt CleanupCapableT, level zapcore.Level) LoggerOption {
	return func(*TestLogger) {
		oldLevel := os.Getenv(log.TestLogLevelEnvVar)
		_ = os.Setenv(log.TestLogLevelEnvVar, level.String())
		tt.Cleanup(func() {
			_ = os.Setenv(log.TestLogLevelEnvVar, oldLevel)
		})
	}
}

// TODO: Remove WithTags once callers outside this repository use With and a type assertion;
// without it, the embedded Engine.WithTags would return an *Engine instead of a *TestLogger.

// WithTags gives you a new logger, copying the tags of the source, appending the provided new Tags
func (tl *TestLogger) WithTags(tags ...tag.Tag) *TestLogger {
	clone := *tl
	clone.Engine = tl.Engine.WithTags(tags...)
	return &clone
}
