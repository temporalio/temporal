// TODO: Remove this forwarding file once all callers use go.temporal.io/testx/testlogger.
package testlogger

import (
	"os"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/testx/testlogger"
	"go.uber.org/zap/zapcore"
)

type CapturedLog = testlogger.CapturedLog[tag.Tag]
type CapturedLogPattern = testlogger.CapturedLogPattern[tag.Tag]
type Capture = testlogger.Capture[tag.Tag]

// AnyTagValue matches any formatted value for a tag that must be present.
var AnyTagValue = testlogger.AnyTagValue

type (
	Level           = testlogger.Level
	Mode            = testlogger.Mode
	TestingT        = testlogger.TestingT
	CleanupCapableT = testlogger.CleanupCapableT
	Expectation     = testlogger.Expectation[tag.Tag]
)

const (
	Debug                    = testlogger.Debug
	Info                     = testlogger.Info
	Warn                     = testlogger.Warn
	Error                    = testlogger.Error
	FailOnAnyUnexpectedError = testlogger.FailOnAnyUnexpectedError
	FailOnExpectedErrorOnly  = testlogger.FailOnExpectedErrorOnly
)

// Options that callers outside this repository pass to NewTestLogger.
// TODO: Remove them once those callers use TestLogger.WithTags and set the log level directly.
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
