package log

import (
	"sync"

	"go.temporal.io/server/common/log/tag"
	"go.uber.org/zap/zapcore"
)

var _ Logger = (*lazyLogger)(nil)
var _ WithLogger = (*lazyLogger)(nil)

type (
	lazyLogger struct {
		base  Logger
		tagFn func() []tag.Tag

		once   sync.Once
		tagged Logger
	}
)

func NewLazyLogger(logger Logger, tagFn func() []tag.Tag) *lazyLogger {
	return &lazyLogger{
		base:  logger,
		tagFn: tagFn,
	}
}

func isLevelEnabled(logger Logger, level zapcore.Level) bool {
	switch l := logger.(type) {
	case *zapLogger:
		return l.zl.Core().Enabled(level)
	case *noopLogger:
		return false
	case *throttledLogger:
		return isLevelEnabled(l.logger, level)
	case *withLogger:
		return isLevelEnabled(l.logger, level)
	case *replayLogger:
		return isLevelEnabled(l.logger, level)
	case *lazyLogger:
		return isLevelEnabled(l.base, level)
	default:
		return true
	}
}

func (l *lazyLogger) Debug(msg string, tags ...tag.Tag) {
	if !isLevelEnabled(l.base, zapcore.DebugLevel) {
		return
	}
	l.once.Do(l.tagLogger)
	l.tagged.Debug(msg, tags...)
}

func (l *lazyLogger) Info(msg string, tags ...tag.Tag) {
	if !isLevelEnabled(l.base, zapcore.InfoLevel) {
		return
	}
	l.once.Do(l.tagLogger)
	l.tagged.Info(msg, tags...)
}

func (l *lazyLogger) Warn(msg string, tags ...tag.Tag) {
	if !isLevelEnabled(l.base, zapcore.WarnLevel) {
		return
	}
	l.once.Do(l.tagLogger)
	l.tagged.Warn(msg, tags...)
}

func (l *lazyLogger) Error(msg string, tags ...tag.Tag) {
	if !isLevelEnabled(l.base, zapcore.ErrorLevel) {
		return
	}
	l.once.Do(l.tagLogger)
	l.tagged.Error(msg, tags...)
}

func (l *lazyLogger) DPanic(msg string, tags ...tag.Tag) {
	if !isLevelEnabled(l.base, zapcore.DPanicLevel) {
		return
	}
	l.once.Do(l.tagLogger)
	l.tagged.DPanic(msg, tags...)
}

func (l *lazyLogger) Panic(msg string, tags ...tag.Tag) {
	if !isLevelEnabled(l.base, zapcore.PanicLevel) {
		return
	}
	l.once.Do(l.tagLogger)
	l.tagged.Panic(msg, tags...)
}

func (l *lazyLogger) Fatal(msg string, tags ...tag.Tag) {
	if !isLevelEnabled(l.base, zapcore.FatalLevel) {
		return
	}
	l.once.Do(l.tagLogger)
	l.tagged.Fatal(msg, tags...)
}

func (l *lazyLogger) With(tags ...tag.Tag) Logger {
	l.once.Do(l.tagLogger)
	return With(l.tagged, tags...)
}

func (l *lazyLogger) tagLogger() {
	l.tagged = l.base
	fn := l.tagFn
	l.tagFn = nil
	tags := fn()
	l.tagged = With(l.base, tags...)
}
