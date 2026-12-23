package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

func TestSignalBufferPauseReason(t *testing.T) {
	t.Parallel()

	const namespaceName = "test-namespace"

	testCases := []struct {
		name          string
		enabled       bool
		started       bool
		exempt        []string
		maxEvents     int
		maxBytes      int
		bufferedCount int
		bufferedBytes int
		signalName    string
		want          metrics.ReasonString
	}{
		{name: "disabled", enabled: false, started: true, maxEvents: 1, maxBytes: 1, bufferedCount: 5, bufferedBytes: 500, want: ""},
		{name: "no started workflow task", enabled: true, started: false, maxEvents: 1, bufferedCount: 5, want: ""},
		{name: "below count threshold", enabled: true, started: true, maxEvents: 3, bufferedCount: 2, want: ""},
		{name: "at count threshold", enabled: true, started: true, maxEvents: 3, bufferedCount: 3, want: "max_events"},
		{name: "below byte threshold", enabled: true, started: true, maxBytes: 100, bufferedBytes: 99, want: ""},
		{name: "at byte threshold", enabled: true, started: true, maxBytes: 100, bufferedBytes: 100, want: "max_bytes"},
		{name: "both reached reports max_events", enabled: true, started: true, maxEvents: 3, maxBytes: 100, bufferedCount: 3, bufferedBytes: 100, want: "max_events"},
		{name: "only bytes reached", enabled: true, started: true, maxEvents: 10, maxBytes: 100, bufferedCount: 3, bufferedBytes: 200, want: "max_bytes"},
		{name: "zero thresholds", enabled: true, started: true, bufferedCount: 5, bufferedBytes: 500, want: ""},
		{name: "negative thresholds", enabled: true, started: true, maxEvents: -1, maxBytes: -1, bufferedCount: 5, bufferedBytes: 500, want: ""},
		{name: "exempt signal", enabled: true, started: true, exempt: []string{"Drain"}, maxEvents: 1, bufferedCount: 5, signalName: "Drain", want: ""},
		{name: "exempt match is case-sensitive", enabled: true, started: true, exempt: []string{"Drain"}, maxEvents: 1, bufferedCount: 5, signalName: "drain", want: "max_events"},
		{name: "exempt match is exact", enabled: true, started: true, exempt: []string{"Drain"}, maxEvents: 1, bufferedCount: 5, signalName: "Drain2", want: "max_events"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			mutableState := historyi.NewMockMutableState(ctrl)
			mutableState.EXPECT().HasStartedWorkflowTask().Return(tc.started).AnyTimes()
			mutableState.EXPECT().NumBufferedEvents().Return(tc.bufferedCount).AnyTimes()
			mutableState.EXPECT().SizeInBytesOfBufferedEvents().Return(tc.bufferedBytes).AnyTimes()

			signalName := tc.signalName
			if signalName == "" {
				signalName = "signal"
			}
			config := &configs.Config{
				SignalBufferPauseEnabled:       dynamicconfig.GetBoolPropertyFnFilteredByNamespace(tc.enabled),
				SignalBufferPauseMaxEvents:     dynamicconfig.GetIntPropertyFnFilteredByNamespace(tc.maxEvents),
				SignalBufferPauseMaxBytes:      dynamicconfig.GetIntPropertyFnFilteredByNamespace(tc.maxBytes),
				SignalBufferPauseExemptSignals: dynamicconfig.GetTypedPropertyFnFilteredByNamespace(tc.exempt),
			}

			require.Equal(t, tc.want, signalBufferPauseReason(config, namespaceName, mutableState, signalName))
		})
	}
}

func TestValidateSignalBufferPause(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name       string
		signalName string
		maxEvents  int
		maxBytes   int
		wantErr    error
		wantReason string
	}{
		{name: "below thresholds", signalName: "signal", maxEvents: 4, maxBytes: 200},
		{name: "count threshold reached", signalName: "signal", maxEvents: 3, wantErr: consts.ErrSignalBufferPaused, wantReason: "max_events"},
		{name: "byte threshold reached", signalName: "signal", maxBytes: 100, wantErr: consts.ErrSignalBufferPaused, wantReason: "max_bytes"},
		{name: "exempt signal", signalName: "Drain", maxEvents: 3, maxBytes: 100},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			config := tests.NewDynamicConfig()
			config.SignalBufferPauseEnabled = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
			config.SignalBufferPauseMaxEvents = dynamicconfig.GetIntPropertyFnFilteredByNamespace(tc.maxEvents)
			config.SignalBufferPauseMaxBytes = dynamicconfig.GetIntPropertyFnFilteredByNamespace(tc.maxBytes)
			config.SignalBufferPauseExemptSignals = dynamicconfig.GetTypedPropertyFnFilteredByNamespace([]string{"Drain"})

			shard := historyi.NewMockShardContext(ctrl)
			shard.EXPECT().GetConfig().Return(config).AnyTimes()
			shard.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
			shard.EXPECT().GetThrottledLogger().Return(log.NewNoopLogger()).AnyTimes()

			mutableState := historyi.NewMockMutableState(ctrl)
			mutableState.EXPECT().GetNamespaceEntry().Return(tests.GlobalNamespaceEntry).AnyTimes()
			mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{WorkflowId: tests.WorkflowID}).AnyTimes()
			mutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{RunId: tests.RunID}).AnyTimes()
			mutableState.EXPECT().HasStartedWorkflowTask().Return(true).AnyTimes()
			mutableState.EXPECT().NumBufferedEvents().Return(3).AnyTimes()
			mutableState.EXPECT().SizeInBytesOfBufferedEvents().Return(100).AnyTimes()

			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			ctx := interceptor.AddTelemetryContext(context.Background(), metricsHandler)

			err := ValidateSignalBufferPause(ctx, shard, mutableState, tc.signalName)

			recordings := capture.SnapshotMetric(metrics.SignalBufferPaused.Name())
			if tc.wantErr == nil {
				require.NoError(t, err)
				require.Empty(t, recordings)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, []*metricstest.CapturedRecording{{
				Value: int64(1),
				Tags: map[string]string{
					"namespace": tests.GlobalNamespaceEntry.Name().String(),
					"reason":    tc.wantReason,
				},
			}}, recordings)
		})
	}
}
