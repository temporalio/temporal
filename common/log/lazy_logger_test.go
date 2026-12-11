package log

import (
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/quotas"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type countingRateLimiter struct {
	quotas.RateLimiter
	allowCalls atomic.Int32
}

func (c *countingRateLimiter) Allow() bool {
	c.allowCalls.Add(1)
	return true
}

type capturedCall struct {
	level zapcore.Level
	msg   string
	tags  []tag.Tag
}

// capturingEmbeddedLogger embeds Logger around a zapLogger whose console level may filter Debug,
// modeling out-of-package logger wrappers that observe every call before delegating.
type capturingEmbeddedLogger struct {
	Logger
	mu    sync.Mutex
	calls []capturedCall
}

func (c *capturingEmbeddedLogger) Debug(msg string, tags ...tag.Tag) {
	c.mu.Lock()
	c.calls = append(c.calls, capturedCall{level: zapcore.DebugLevel, msg: msg, tags: tags})
	c.mu.Unlock()
	c.Logger.Debug(msg, tags...)
}

// capturingWithLogger implements Logger and WithLogger around a level-filtered zapLogger,
// matching the interface shape of out-of-package test loggers that record captures and
// expectations before delegating to a wrapped zapLogger.
type capturingWithLogger struct {
	Logger
	tags  []tag.Tag
	mu    *sync.Mutex
	calls *[]capturedCall
}

var _ WithLogger = (*capturingWithLogger)(nil)

func newCapturingWithLogger(wrapped Logger) *capturingWithLogger {
	var calls []capturedCall
	return &capturingWithLogger{
		Logger: wrapped,
		mu:     &sync.Mutex{},
		calls:  &calls,
	}
}

func (c *capturingWithLogger) With(tags ...tag.Tag) Logger {
	merged := make([]tag.Tag, 0, len(c.tags)+len(tags))
	merged = append(merged, c.tags...)
	merged = append(merged, tags...)
	return &capturingWithLogger{
		Logger: With(c.Logger, tags...),
		tags:   merged,
		mu:     c.mu,
		calls:  c.calls,
	}
}

func (c *capturingWithLogger) Debug(msg string, tags ...tag.Tag) {
	allTags := make([]tag.Tag, 0, len(c.tags)+len(tags))
	allTags = append(allTags, c.tags...)
	allTags = append(allTags, tags...)
	c.mu.Lock()
	*c.calls = append(*c.calls, capturedCall{level: zapcore.DebugLevel, msg: msg, tags: allTags})
	c.mu.Unlock()
	c.Logger.Debug(msg, tags...)
}

func callLogMethod(logger Logger, level zapcore.Level, msg string, tags ...tag.Tag) {
	switch level {
	case zapcore.DebugLevel:
		logger.Debug(msg, tags...)
	case zapcore.InfoLevel:
		logger.Info(msg, tags...)
	case zapcore.WarnLevel:
		logger.Warn(msg, tags...)
	case zapcore.ErrorLevel:
		logger.Error(msg, tags...)
	case zapcore.DPanicLevel:
		logger.DPanic(msg, tags...)
	case zapcore.PanicLevel:
		logger.Panic(msg, tags...)
	case zapcore.FatalLevel:
		logger.Fatal(msg, tags...)
	default:
		panic(fmt.Sprintf("unsupported level %v", level))
	}
}

func TestLazyLoggerDisabledLevelSkipsMaterialization(t *testing.T) {
	t.Parallel()

	allLevels := []struct {
		name  string
		level zapcore.Level
	}{
		{name: "debug", level: zapcore.DebugLevel},
		{name: "info", level: zapcore.InfoLevel},
		{name: "warn", level: zapcore.WarnLevel},
		{name: "error", level: zapcore.ErrorLevel},
		{name: "dpanic", level: zapcore.DPanicLevel},
		{name: "panic", level: zapcore.PanicLevel},
		{name: "fatal", level: zapcore.FatalLevel},
	}

	t.Run("zap logger disables below threshold", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name        string
			minLevel    zapcore.Level
			disabledLvl zapcore.Level
		}{
			{name: "debug at info", minLevel: zapcore.InfoLevel, disabledLvl: zapcore.DebugLevel},
			{name: "info at warn", minLevel: zapcore.WarnLevel, disabledLvl: zapcore.InfoLevel},
			{name: "warn at error", minLevel: zapcore.ErrorLevel, disabledLvl: zapcore.WarnLevel},
			{name: "error at dpanic", minLevel: zapcore.DPanicLevel, disabledLvl: zapcore.ErrorLevel},
			{name: "dpanic at panic", minLevel: zapcore.PanicLevel, disabledLvl: zapcore.DPanicLevel},
			{name: "panic at fatal", minLevel: zapcore.FatalLevel, disabledLvl: zapcore.PanicLevel},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				core, recorded := observer.New(tc.minLevel)
				var tagFnCalls atomic.Int32
				lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
					tagFnCalls.Add(1)
					return []tag.Tag{tag.WorkflowID("wf-1")}
				})

				callLogMethod(lazy, tc.disabledLvl, "disabled", tag.String("k", "v"))

				require.Zero(t, tagFnCalls.Load())
				require.Nil(t, lazy.tagged)
				require.Empty(t, recorded.All())
			})
		}
	})

	t.Run("zap nop core skips all levels including fatal", func(t *testing.T) {
		t.Parallel()

		for _, tc := range allLevels {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				var tagFnCalls atomic.Int32
				lazy := NewLazyLogger(NewZapLogger(zap.NewNop()), func() []tag.Tag {
					tagFnCalls.Add(1)
					return []tag.Tag{tag.WorkflowID("wf-nop")}
				})

				callLogMethod(lazy, tc.level, "disabled")

				require.Zero(t, tagFnCalls.Load())
				require.Nil(t, lazy.tagged)
			})
		}
	})

	t.Run("noop logger skips all levels", func(t *testing.T) {
		t.Parallel()

		for _, tc := range allLevels {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				var tagFnCalls atomic.Int32
				lazy := NewLazyLogger(NewNoopLogger(), func() []tag.Tag {
					tagFnCalls.Add(1)
					return []tag.Tag{tag.WorkflowID("wf-noop")}
				})

				callLogMethod(lazy, tc.level, "disabled")

				require.Zero(t, tagFnCalls.Load())
				require.Nil(t, lazy.tagged)
			})
		}
	})

	t.Run("throttled logger skips materialization and rate limiter", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		limiter := &countingRateLimiter{}
		throttled := &throttledLogger{
			limiter: limiter,
			logger:  NewZapLogger(zap.New(core)),
		}
		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(throttled, func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{tag.WorkflowID("wf-throttled")}
		})

		lazy.Debug("disabled")

		require.Zero(t, tagFnCalls.Load())
		require.Nil(t, lazy.tagged)
		require.Zero(t, limiter.allowCalls.Load())
		require.Empty(t, recorded.All())
	})

	t.Run("withLogger wrapper skips materialization", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		wrapped := newWithLogger(NewZapLogger(zap.New(core)), tag.String("outer", "val"))
		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(wrapped, func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{tag.WorkflowID("wf-with")}
		})

		lazy.Debug("disabled")

		require.Zero(t, tagFnCalls.Load())
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())
	})

	t.Run("replayLogger wrapper skips materialization", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		replay := NewReplayLogger(NewZapLogger(zap.New(core)), nil, false)
		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(replay, func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{tag.WorkflowID("wf-replay")}
		})

		lazy.Debug("disabled")

		require.Zero(t, tagFnCalls.Load())
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())
	})

	t.Run("nested lazyLoggers skip materialization at every depth", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		var innerCalls, midCalls, outerCalls atomic.Int32

		inner := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			innerCalls.Add(1)
			return []tag.Tag{tag.WorkflowNamespaceID("ns-id"), tag.WorkflowID("wf-1"), tag.WorkflowRunID("run-1")}
		})
		mid := NewLazyLogger(inner, func() []tag.Tag {
			midCalls.Add(1)
			return []tag.Tag{tag.WorkflowNamespace("ns-name"), tag.WorkflowID("wf-1"), tag.WorkflowRunID("run-1")}
		})
		outer := NewLazyLogger(mid, func() []tag.Tag {
			outerCalls.Add(1)
			return []tag.Tag{tag.WorkflowNamespace("ns-name"), tag.WorkflowID("wf-1"), tag.WorkflowRunID("run-2")}
		})

		mid.Debug("depth-2 disabled")
		outer.Debug("depth-3 disabled")

		require.Zero(t, innerCalls.Load())
		require.Zero(t, midCalls.Load())
		require.Zero(t, outerCalls.Load())
		require.Nil(t, inner.tagged)
		require.Nil(t, mid.tagged)
		require.Nil(t, outer.tagged)
		require.Empty(t, recorded.All())
	})

	t.Run("dynamic AtomicLevel change re-enables materialization", func(t *testing.T) {
		t.Parallel()

		atomicLevel := zap.NewAtomicLevelAt(zapcore.InfoLevel)
		core, recorded := observer.New(atomicLevel)
		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{tag.WorkflowID("wf-dynamic")}
		})

		lazy.Debug("before enable")
		require.Zero(t, tagFnCalls.Load())
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())

		atomicLevel.SetLevel(zapcore.DebugLevel)
		lazy.Debug("after enable")

		require.Equal(t, int32(1), tagFnCalls.Load())
		entries := recorded.All()
		require.Len(t, entries, 1)
		require.Equal(t, "after enable", entries[0].Message)
		require.Equal(t, "wf-dynamic", entries[0].ContextMap()[tag.WorkflowID("").Key()])
	})
}

func TestLazyLoggerExternalLoggerAlwaysEnabled(t *testing.T) {
	t.Parallel()

	t.Run("mock logger receives debug calls with lazy tags", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		mockLogger := NewMockLogger(ctrl)
		lazyTag := tag.WorkflowID("wf-mock")
		callTag := tag.String("call", "yes")
		mockLogger.EXPECT().Debug("mock debug", lazyTag, callTag)

		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(mockLogger, func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{lazyTag}
		})

		lazy.Debug("mock debug", callTag)
		require.Equal(t, int32(1), tagFnCalls.Load())
	})

	t.Run("custom embedded logger around info-level zapLogger still captures debug", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		capturing := &capturingEmbeddedLogger{Logger: NewZapLogger(zap.New(core))}
		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(capturing, func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{tag.WorkflowID("wf-embedded")}
		})

		lazy.Debug("captured debug", tag.String("call", "1"))

		require.Equal(t, int32(1), tagFnCalls.Load())
		require.Empty(t, recorded.All())
		require.Len(t, capturing.calls, 1)
		require.Equal(t, zapcore.DebugLevel, capturing.calls[0].level)
		require.Equal(t, "captured debug", capturing.calls[0].msg)
		require.Equal(t, []tag.Tag{tag.WorkflowID("wf-embedded"), tag.String("call", "1")}, capturing.calls[0].tags)
	})

	t.Run("custom WithLogger around info-level zapLogger still captures debug", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		capturing := newCapturingWithLogger(NewZapLogger(zap.New(core)))
		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(capturing, func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{tag.WorkflowID("wf-with-custom")}
		})

		lazy.Debug("captured debug", tag.String("call", "2"))

		require.Equal(t, int32(1), tagFnCalls.Load())
		require.Empty(t, recorded.All())
		require.Len(t, *capturing.calls, 1)
		require.Equal(t, zapcore.DebugLevel, (*capturing.calls)[0].level)
		require.Equal(t, "captured debug", (*capturing.calls)[0].msg)
		require.Equal(t, []tag.Tag{tag.WorkflowID("wf-with-custom"), tag.String("call", "2")}, (*capturing.calls)[0].tags)
	})
}

func TestLazyLoggerEnabledAndWith(t *testing.T) {
	t.Parallel()

	t.Run("enabled levels materialize once and emit lazy tags", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name        string
			level       zapcore.Level
			expectPanic bool
		}{
			{name: "debug", level: zapcore.DebugLevel},
			{name: "info", level: zapcore.InfoLevel},
			{name: "warn", level: zapcore.WarnLevel},
			{name: "error", level: zapcore.ErrorLevel},
			{name: "dpanic", level: zapcore.DPanicLevel},
			{name: "panic", level: zapcore.PanicLevel, expectPanic: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				core, recorded := observer.New(zapcore.DebugLevel)
				var tagFnCalls atomic.Int32
				lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
					tagFnCalls.Add(1)
					return []tag.Tag{tag.WorkflowID("wf-enabled")}
				})

				if tc.expectPanic {
					require.Panics(t, func() {
						callLogMethod(lazy, tc.level, "msg-1", tag.String("seq", "1"))
					})
					require.Panics(t, func() {
						callLogMethod(lazy, tc.level, "msg-2", tag.String("seq", "2"))
					})
				} else {
					callLogMethod(lazy, tc.level, "msg-1", tag.String("seq", "1"))
					callLogMethod(lazy, tc.level, "msg-2", tag.String("seq", "2"))
				}

				require.Equal(t, int32(1), tagFnCalls.Load())
				entries := recorded.All()
				require.Len(t, entries, 2)
				require.Equal(t, tc.level, entries[0].Level)
				require.Equal(t, "wf-enabled", entries[0].ContextMap()[tag.WorkflowID("").Key()])
				require.Equal(t, "1", entries[0].ContextMap()["seq"])
				require.Equal(t, "2", entries[1].ContextMap()["seq"])
			})
		}
	})

	t.Run("nested lazyLogger overrides overlapping parent keys", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		var innerCalls, outerCalls atomic.Int32
		inner := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			innerCalls.Add(1)
			return []tag.Tag{
				tag.WorkflowNamespaceID("ns-id"),
				tag.WorkflowID("wf-1"),
				tag.WorkflowRunID("old-run"),
			}
		})
		outer := NewLazyLogger(inner, func() []tag.Tag {
			outerCalls.Add(1)
			return []tag.Tag{
				tag.WorkflowNamespace("ns-name"),
				tag.WorkflowRunID("new-run"),
			}
		})

		outer.Warn("nested warn")

		require.Equal(t, int32(1), innerCalls.Load())
		require.Equal(t, int32(1), outerCalls.Load())
		entries := recorded.All()
		require.Len(t, entries, 1)
		ctx := entries[0].ContextMap()
		require.Equal(t, "ns-id", ctx[tag.WorkflowNamespaceID("").Key()])
		require.Equal(t, "ns-name", ctx[tag.WorkflowNamespace("").Key()])
		require.Equal(t, "wf-1", ctx[tag.WorkflowID("").Key()])
		require.Equal(t, "new-run", ctx[tag.WorkflowRunID("").Key()])
	})

	t.Run("With preserves tags and call-site attribution", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		var tagFnCalls atomic.Int32
		lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			tagFnCalls.Add(1)
			return []tag.Tag{tag.WorkflowID("wf-with"), tag.String("k", "parent")}
		})

		child := With(lazy, tag.String("k", "child"), tag.String("extra", "yes"))
		_, _, callerLine, ok := runtime.Caller(0)
		child.Warn("warn via With")
		require.True(t, ok)

		require.Equal(t, int32(1), tagFnCalls.Load())
		entries := recorded.All()
		require.Len(t, entries, 1)
		ctx := entries[0].ContextMap()
		require.Equal(t, "wf-with", ctx[tag.WorkflowID("").Key()])
		require.Equal(t, "child", ctx["k"])
		require.Equal(t, "yes", ctx["extra"])
		wantCallAt := fmt.Sprintf("lazy_logger_test.go:%d", callerLine+1)
		require.True(t, strings.HasSuffix(loggingCallAt(entries[0]), wantCallAt),
			"%q does not end with %q", loggingCallAt(entries[0]), wantCallAt)
	})

	t.Run("recovered panic in tagFn leaves logger usable", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			panic("tagFn boom")
		})

		require.PanicsWithValue(t, "tagFn boom", func() {
			lazy.Info("first call panics")
		})
		require.NotPanics(t, func() {
			lazy.Info("second call falls back to base")
		})

		entries := recorded.All()
		require.Len(t, entries, 1)
		require.Equal(t, "second call falls back to base", entries[0].Message)
	})
}

func TestLazyLoggerConcurrentAccess(t *testing.T) {
	t.Parallel()

	core, recorded := observer.New(zapcore.InfoLevel)
	var innerCalls, outerCalls atomic.Int32
	inner := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
		innerCalls.Add(1)
		return []tag.Tag{tag.WorkflowNamespaceID("ns-race"), tag.WorkflowID("wf-race")}
	})
	outer := NewLazyLogger(inner, func() []tag.Tag {
		outerCalls.Add(1)
		return []tag.Tag{tag.WorkflowRunID("run-race")}
	})

	const workers = 16
	const iters = 20
	start := make(chan struct{})
	var wg sync.WaitGroup

	for range workers {
		wg.Go(func() {
			<-start
			for range iters {
				outer.Debug("disabled race")
				outer.Info("enabled race")
			}
		})
	}

	close(start)
	wg.Wait()

	require.Equal(t, int32(1), innerCalls.Load())
	require.Equal(t, int32(1), outerCalls.Load())
	entries := recorded.All()
	require.Len(t, entries, workers*iters)
	for _, entry := range entries {
		ctx := entry.ContextMap()
		require.Equal(t, "ns-race", ctx[tag.WorkflowNamespaceID("").Key()])
		require.Equal(t, "wf-race", ctx[tag.WorkflowID("").Key()])
		require.Equal(t, "run-race", ctx[tag.WorkflowRunID("").Key()])
	}
}

func BenchmarkLazyLoggerDisabledDebug(b *testing.B) {
	base := NewZapLogger(zap.New(zapcore.NewCore(
		zapcore.NewJSONEncoder(DefaultZapEncoderConfig),
		zapcore.AddSync(io.Discard),
		zapcore.InfoLevel,
	)))
	innerTags := func() []tag.Tag {
		return []tag.Tag{
			tag.WorkflowNamespaceID("ns-id"),
			tag.WorkflowID("wf-id"),
			tag.WorkflowRunID("run-id"),
		}
	}
	outerTags := func() []tag.Tag {
		return []tag.Tag{
			tag.WorkflowNamespace("ns-name"),
			tag.WorkflowID("wf-id"),
			tag.WorkflowRunID("run-id"),
		}
	}
	callTags := []tag.Tag{
		tag.WorkflowScheduledEventID(1),
		tag.WorkflowStartedEventID(2),
	}

	b.Run("repeated_single", func(b *testing.B) {
		logger := NewLazyLogger(base, innerTags)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			logger.Debug("Workflow task updated", callTags...)
		}
	})

	b.Run("repeated_nested", func(b *testing.B) {
		outer := NewLazyLogger(NewLazyLogger(base, innerTags), outerTags)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			outer.Debug("Workflow task updated", callTags...)
		}
	})

	b.Run("fresh_nested", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			outer := NewLazyLogger(NewLazyLogger(base, innerTags), outerTags)
			outer.Debug("Workflow task updated", callTags...)
		}
	})
}
