package log

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/quotas"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type writeBuffer struct {
	buf []byte
}

var _ zapcore.WriteSyncer = (*writeBuffer)(nil)

// Sync implements zapcore.WriteSyncer.
func (*writeBuffer) Sync() error {
	return nil
}

// Write implements zapcore.WriteSyncer.
func (b *writeBuffer) Write(p []byte) (n int, err error) {
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func TestSlogFromLayeredLogger(t *testing.T) {
	buffer := writeBuffer{nil}
	core := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), &buffer, zap.InfoLevel)
	l := NewSlogLogger(NewThrottledLogger(With(NewZapLogger(zap.New(core)), tag.ClusterName("corn")), quotas.InfDuration.Hours))
	require.True(t, l.Enabled(context.Background(), slog.LevelInfo))
	require.False(t, l.Enabled(context.Background(), slog.LevelDebug))
	// Derive the expected call site rather than hardcoding it, so that editing anything above
	// this point does not require updating the assertion below.
	_, _, callerLine, ok := runtime.Caller(0)
	l.With("a", "b").WithGroup("hey").With("ho", "lets").WithGroup("go").With("c", 4).Info("wow", "gg", "wp")
	require.True(t, ok, "runtime.Caller failed")
	wantCallSite := fmt.Sprintf("slog_test.go:%d", callerLine+1) // the Info call is one line below
	var record map[string]any
	err := json.Unmarshal(buffer.buf, &record)
	require.NoError(t, err)
	require.Equal(t, "b", record["a"])
	require.Equal(t, "lets", record["hey.ho"])
	require.Equal(t, float64(4), record["hey.go.c"]) // untyped json unmarshals numbers as floats
	require.Equal(t, "wp", record["hey.go.gg"])
	require.Equal(t, "wow", record["msg"])
	require.Equal(t, "corn", record["cluster-name"])
	require.True(t, strings.HasSuffix(record["logging-call-at"].(string), wantCallSite), "%q doesn't end with %q", record["logging-call-at"], wantCallSite)
}

// TestSlogLevelMapping pins Handle's level mapping to the one Enabled already uses
// (convertSlogToZapLevel). slog levels are plain ints and the API supports values between the
// named constants, so a record admitted by Enabled must also be emitted by Handle.
func TestSlogLevelMapping(t *testing.T) {
	core, recorded := observer.New(zap.DebugLevel)
	l := NewSlogLogger(NewZapLogger(zap.New(core)))

	for _, tc := range []struct {
		name  string
		level slog.Level
		want  zapcore.Level
	}{
		// The named levels.
		{"debug", slog.LevelDebug, zapcore.DebugLevel},
		{"info", slog.LevelInfo, zapcore.InfoLevel},
		{"warn", slog.LevelWarn, zapcore.WarnLevel},
		{"error", slog.LevelError, zapcore.ErrorLevel},
		// Levels between and beyond them, which slog explicitly permits.
		{"below debug", slog.LevelDebug - 1, zapcore.DebugLevel},
		{"between debug and info", slog.LevelDebug + 1, zapcore.DebugLevel},
		{"between info and warn", slog.LevelInfo + 1, zapcore.InfoLevel},
		{"between warn and error", slog.LevelWarn + 1, zapcore.WarnLevel},
		{"above error", slog.LevelError + 1, zapcore.ErrorLevel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(recorded.All())
			require.True(t, l.Enabled(context.Background(), tc.level),
				"Enabled must admit level %d", tc.level)

			l.Log(context.Background(), tc.level, tc.name)

			entries := recorded.All()
			require.Len(t, entries, before+1,
				"level %d was admitted by Enabled but dropped by Handle", tc.level)
			got := entries[before]
			require.Equal(t, tc.want, got.Level, "wrong zap level for slog level %d", tc.level)
			require.Equal(t, tc.name, got.Message)
		})
	}
}

func TestSlogEnabledWrappers(t *testing.T) {
	t.Parallel()

	t.Run("noop logger disables all levels", func(t *testing.T) {
		t.Parallel()

		l := NewSlogLogger(NewNoopLogger())
		for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError} {
			require.False(t, l.Enabled(t.Context(), level), "expected noop logger disabled at %v", level)
		}
	})

	t.Run("lazy logger respects underlying level without materializing", func(t *testing.T) {
		t.Parallel()

		core, recorded := observer.New(zapcore.InfoLevel)
		tagFnCalls := 0
		lazy := NewLazyLogger(NewZapLogger(zap.New(core)), func() []tag.Tag {
			tagFnCalls++
			return []tag.Tag{tag.WorkflowID("wf-slog")}
		})
		l := NewSlogLogger(lazy)

		require.False(t, l.Enabled(t.Context(), slog.LevelDebug))
		require.True(t, l.Enabled(t.Context(), slog.LevelInfo))
		child := l.With("a", "b").WithGroup("g")
		require.False(t, child.Enabled(t.Context(), slog.LevelDebug))
		require.True(t, child.Enabled(t.Context(), slog.LevelInfo))

		l.Debug("disabled via slog")
		require.Zero(t, tagFnCalls)
		require.Nil(t, lazy.tagged)
		require.Empty(t, recorded.All())

		l.Info("enabled via slog", "k", "v")
		require.Equal(t, 1, tagFnCalls)
		entries := recorded.All()
		require.Len(t, entries, 1)
		require.Equal(t, "enabled via slog", entries[0].Message)
		require.Equal(t, "wf-slog", entries[0].ContextMap()[tag.WorkflowID("").Key()])
		require.Equal(t, "v", entries[0].ContextMap()["k"])
	})

	t.Run("replay logger respects underlying level", func(t *testing.T) {
		t.Parallel()

		core, _ := observer.New(zapcore.InfoLevel)
		l := NewSlogLogger(NewReplayLogger(NewZapLogger(zap.New(core)), nil, false))

		require.False(t, l.Enabled(t.Context(), slog.LevelDebug))
		require.True(t, l.Enabled(t.Context(), slog.LevelInfo))
	})

	t.Run("external logger reports enabled", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		l := NewSlogLogger(NewMockLogger(ctrl))

		require.True(t, l.Enabled(t.Context(), slog.LevelDebug))
		require.True(t, l.Enabled(t.Context(), slog.LevelError))
	})
}
