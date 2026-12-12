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
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/quotas"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func stringFieldValues(fields []zapcore.Field, key string) []string {
	var vals []string
	for _, f := range fields {
		if f.Key == key {
			vals = append(vals, f.String)
		}
	}
	return vals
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
				tagFnCalls := 0
				lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
					tagFnCalls++
					return []tag.Tag{tag.WorkflowID("wf-1")}
				})

				callLogMethod(lazy, tc.disabledLvl, "disabled", tag.String("k", "v"))

				require.Zero(t, tagFnCalls)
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

				tagFnCalls := 0
				lazy := NewLazyLogger(NewZapLogger(zap.NewNop()), func() []tag.Tag {
					tagFnCalls++
					return []tag.Tag{tag.WorkflowID("wf-nop")}
				})

				callLogMethod(lazy, tc.level, "disabled")

				require.Zero(t, tagFnCalls)
				require.Nil(t, lazy.tagged)
			})
		}
	})

	t.Run("noop logger skips all levels", func(t *testing.T) {
		t.Parallel()

		for _, tc := range allLevels {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				tagFnCalls := 0
				lazy := NewLazyLogger(NewNoopLogger(), func() []tag.Tag {
					tagFnCalls++
					return []tag.Tag{tag.WorkflowID("wf-noop")}
				})

				callLogMethod(lazy, tc.level, "disabled")

				require.Zero(t, tagFnCalls)
				require.Nil(t, lazy.tagged)
			})
		}
	})

	t.Run("throttled logger skips materialization and rate limiter", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		limiter := quotas.NewMockRateLimiter(ctrl)
		limiter.EXPECT().Allow().Times(0)

		core, recorded := observer.New(zapcore.InfoLevel)
		throttled := &throttledLogger{
			limiter: limiter,
			logger:  NewZapLogger(zap.New(core)),
		}
		tagFnCalls := 0
		lazy := NewLazyLogger(throttled, func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-throttled")}
		})

		lazy.Debug("disabled")

		require.Zero(t, tagFnCalls)
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())
	})

	t.Run("withLogger wrapper skips materialization", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		wrapped := newWithLogger(NewZapLogger(zap.New(core)), tag.String("outer", "val"))
		tagFnCalls := 0
		lazy := NewLazyLogger(wrapped, func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-with")}
		})

		lazy.Debug("disabled")

		require.Zero(t, tagFnCalls)
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())
	})

	t.Run("replayLogger wrapper skips materialization", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		replay := NewReplayLogger(NewZapLogger(zap.New(core)), nil, false)
		tagFnCalls := 0
		lazy := NewLazyLogger(replay, func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-replay")}
		})

		lazy.Debug("disabled")

		require.Zero(t, tagFnCalls)
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())
	})

	t.Run("nested lazyLoggers skip materialization at every depth", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		var innerCalls, midCalls, outerCalls int

		inner := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			innerCalls++
			return []tag.Tag{tag.WorkflowNamespaceID("ns-id"), tag.WorkflowID("wf-1"), tag.WorkflowRunID("run-1")}
		})
		mid := NewLazyLogger(inner, func() []tag.Tag {
			midCalls++
			return []tag.Tag{tag.WorkflowNamespace("ns-name"), tag.WorkflowID("wf-1"), tag.WorkflowRunID("run-1")}
		})
		outer := NewLazyLogger(mid, func() []tag.Tag {
			outerCalls++
			return []tag.Tag{tag.WorkflowNamespace("ns-name"), tag.WorkflowID("wf-1"), tag.WorkflowRunID("run-2")}
		})

		mid.Debug("depth-2 disabled")
		outer.Debug("depth-3 disabled")

		require.Zero(t, innerCalls)
		require.Zero(t, midCalls)
		require.Zero(t, outerCalls)
		require.Nil(t, inner.tagged)
		require.Nil(t, mid.tagged)
		require.Nil(t, outer.tagged)
		require.Empty(t, recorded.All())
	})

	t.Run("dynamic AtomicLevel change re-enables materialization", func(t *testing.T) {
		t.Parallel()

		atomicLevel := zap.NewAtomicLevelAt(zapcore.InfoLevel)
		core, recorded := observer.New(atomicLevel)
		tagFnCalls := 0
		lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-dynamic")}
		})

		lazy.Debug("before enable")
		require.Zero(t, tagFnCalls)
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())

		atomicLevel.SetLevel(zapcore.DebugLevel)
		lazy.Debug("after enable")

		require.Equal(t, 1, tagFnCalls)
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

		tagFnCalls := 0
		lazy := NewLazyLogger(mockLogger, func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{lazyTag}
		})

		lazy.Debug("mock debug", callTag)
		require.Equal(t, 1, tagFnCalls)
	})
}

func TestLazyLoggerEnabledAndWith(t *testing.T) {
	t.Parallel()

	t.Run("exact threshold levels materialize once and emit lazy tags", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name        string
			level       zapcore.Level
			expectPanic bool
			zapOpts     []zap.Option
		}{
			{name: "debug", level: zapcore.DebugLevel},
			{name: "info", level: zapcore.InfoLevel},
			{name: "warn", level: zapcore.WarnLevel},
			{name: "error", level: zapcore.ErrorLevel},
			{name: "dpanic", level: zapcore.DPanicLevel},
			{name: "panic", level: zapcore.PanicLevel, expectPanic: true},
			{name: "fatal", level: zapcore.FatalLevel, expectPanic: true, zapOpts: []zap.Option{zap.WithFatalHook(zapcore.WriteThenPanic)}},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				core, recorded := observer.New(tc.level)
				tagFnCalls := 0
				lazy := NewLazyLogger(NewZapLogger(zap.New(core, tc.zapOpts...)), func() []tag.Tag {
					tagFnCalls++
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

				require.Equal(t, 1, tagFnCalls)
				entries := recorded.All()
				require.Len(t, entries, 2)
				require.Equal(t, tc.level, entries[0].Level)
				require.Equal(t, "wf-enabled", entries[0].ContextMap()[tag.WorkflowID("").Key()])
				require.Equal(t, "1", entries[0].ContextMap()["seq"])
				require.Equal(t, "2", entries[1].ContextMap()["seq"])
			})
		}
	})

	t.Run("throttled logger materializes and logs on enabled level", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		limiter := quotas.NewMockRateLimiter(ctrl)
		limiter.EXPECT().Allow().Return(true).Times(1)

		core, recorded := observer.New(zapcore.InfoLevel)
		throttled := &throttledLogger{
			limiter: limiter,
			logger:  NewZapLogger(zap.New(core)),
		}
		tagFnCalls := 0
		lazy := NewLazyLogger(throttled, func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-throttled-enabled")}
		})

		lazy.Warn("throttled warn", tag.String("k", "v"))

		require.Equal(t, 1, tagFnCalls)
		entries := recorded.All()
		require.Len(t, entries, 1)
		require.Equal(t, zapcore.WarnLevel, entries[0].Level)
		require.Equal(t, "throttled warn", entries[0].Message)
		require.Equal(t, "wf-throttled-enabled", entries[0].ContextMap()[tag.WorkflowID("").Key()])
		require.Equal(t, "v", entries[0].ContextMap()["k"])
	})

	t.Run("withLogger wrapper materializes and logs on enabled level", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		wrapped := newWithLogger(NewZapLogger(zap.New(core)), tag.String("outer", "val"))
		tagFnCalls := 0
		lazy := NewLazyLogger(wrapped, func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-with-enabled")}
		})

		lazy.Warn("with warn", tag.String("call", "1"))

		require.Equal(t, 1, tagFnCalls)
		entries := recorded.All()
		require.Len(t, entries, 1)
		require.Equal(t, zapcore.WarnLevel, entries[0].Level)
		require.Equal(t, "with warn", entries[0].Message)
		ctx := entries[0].ContextMap()
		require.Equal(t, "val", ctx["outer"])
		require.Equal(t, "wf-with-enabled", ctx[tag.WorkflowID("").Key()])
		require.Equal(t, "1", ctx["call"])
	})

	t.Run("replayLogger wrapper materializes and logs on enabled level", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		tagFnCalls := 0

		var wfSuite testsuite.WorkflowTestSuite
		env := wfSuite.NewTestWorkflowEnvironment()
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			replay := NewReplayLogger(NewZapLogger(zap.New(core)), ctx, false)
			lazy := NewLazyLogger(replay, func() []tag.Tag {
				tagFnCalls++
				return []tag.Tag{tag.WorkflowID("wf-replay-enabled")}
			})
			lazy.Warn("replay warn", tag.String("call", "1"))
			return nil
		})

		require.True(t, env.IsWorkflowCompleted())
		require.NoError(t, env.GetWorkflowError())
		require.Equal(t, 1, tagFnCalls)
		entries := recorded.All()
		require.Len(t, entries, 1)
		require.Equal(t, zapcore.WarnLevel, entries[0].Level)
		require.Equal(t, "replay warn", entries[0].Message)
		ctx := entries[0].ContextMap()
		require.Equal(t, "wf-replay-enabled", ctx[tag.WorkflowID("").Key()])
		require.Equal(t, "1", ctx["call"])
	})

	t.Run("nested lazyLogger overrides overlapping parent keys without duplicates", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		var innerCalls, outerCalls int
		inner := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			innerCalls++
			return []tag.Tag{
				tag.WorkflowNamespaceID("ns-id"),
				tag.WorkflowID("wf-1"),
				tag.WorkflowRunID("old-run"),
			}
		})
		outer := NewLazyLogger(inner, func() []tag.Tag {
			outerCalls++
			return []tag.Tag{
				tag.WorkflowNamespace("ns-name"),
				tag.WorkflowRunID("new-run"),
			}
		})

		outer.Warn("nested warn")

		require.Equal(t, 1, innerCalls)
		require.Equal(t, 1, outerCalls)
		entries := recorded.All()
		require.Len(t, entries, 1)
		ctx := entries[0].ContextMap()
		require.Equal(t, "ns-id", ctx[tag.WorkflowNamespaceID("").Key()])
		require.Equal(t, "ns-name", ctx[tag.WorkflowNamespace("").Key()])
		require.Equal(t, "wf-1", ctx[tag.WorkflowID("").Key()])
		require.Equal(t, []string{"new-run"}, stringFieldValues(entries[0].Context, tag.WorkflowRunID("").Key()))
	})

	t.Run("With materializes eagerly and preserves tags and call-site attribution", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		tagFnCalls := 0
		lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-with"), tag.String("k", "parent")}
		})

		child := With(lazy, tag.String("k", "child"), tag.String("extra", "yes"))
		require.Equal(t, 1, tagFnCalls)

		_, _, callerLine, ok := runtime.Caller(0)
		child.Warn("warn via With")
		require.True(t, ok)

		require.Equal(t, 1, tagFnCalls)
		entries := recorded.All()
		require.Len(t, entries, 1)
		ctx := entries[0].ContextMap()
		require.Equal(t, "wf-with", ctx[tag.WorkflowID("").Key()])
		require.Equal(t, []string{"child"}, stringFieldValues(entries[0].Context, "k"))
		require.Equal(t, "yes", ctx["extra"])
		wantCallAt := fmt.Sprintf("lazy_logger_test.go:%d", callerLine+1)
		require.True(t, strings.HasSuffix(loggingCallAt(entries[0]), wantCallAt),
			"%q does not end with %q", loggingCallAt(entries[0]), wantCallAt)
	})

	t.Run("recovered panic in tagFn clears tagFn and leaves logger usable", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			panic("tagFn boom")
		})

		require.PanicsWithValue(t, "tagFn boom", func() {
			lazy.Info("first call panics")
		})
		require.Nil(t, lazy.tagFn)
		require.NotNil(t, lazy.tagged)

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
		for b.Loop() {
			logger.Debug("Workflow task updated", callTags...)
		}
	})

	b.Run("repeated_nested", func(b *testing.B) {
		outer := NewLazyLogger(NewLazyLogger(base, innerTags), outerTags)
		b.ReportAllocs()
		for b.Loop() {
			outer.Debug("Workflow task updated", callTags...)
		}
	})

	b.Run("fresh_nested", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			outer := NewLazyLogger(NewLazyLogger(base, innerTags), outerTags)
			outer.Debug("Workflow task updated", callTags...)
		}
	})
}
