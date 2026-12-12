package workflow

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	runtimemetrics "runtime/metrics"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/limiter"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/hsm"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestContextApproximateSizeTracksHeap checks that the size charged to the history cache is
// close to the heap an entry actually retains. The protobuf wire size alone undercounts a
// workflow with many small activities or timers by roughly eight times.
//
// Set HISTORY_CACHE_SIZE_REPRO=1 to include the GC-based shapes; they are skipped by default
// because measuring live heap is sensitive to other work in the test process.
func TestContextApproximateSizeTracksHeap(t *testing.T) {
	if os.Getenv("HISTORY_CACHE_SIZE_REPRO") != "1" {
		t.Skip("set HISTORY_CACHE_SIZE_REPRO=1 to run the heap measurement")
	}

	controller := gomock.NewController(t)
	config := tests.NewDynamicConfig()
	config.HistoryCacheLimitSizeBased = true
	shardContext := shard.NewTestContext(controller, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, config)
	registry := hsm.NewRegistry()
	require.NoError(t, RegisterStateMachine(registry))
	shardContext.SetStateMachineRegistry(registry)
	shardContext.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	shardContext.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	shardContext.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(gomock.Any(), gomock.Any()).Return("active").AnyTimes()

	shapes := []struct {
		name          string
		n             int
		activities    int
		timers        int
		heartbeatSize int
	}{
		{name: "10 activities", n: 100, activities: 10},
		{name: "200 activities", n: 50, activities: 200},
		{name: "500 timers", n: 50, timers: 500},
		{name: "1 activity, 256 KiB heartbeat", n: 20, activities: 1, heartbeatSize: 256 << 10},
	}

	paginationLimiter := limiter.NewKeyedBytesLimiter()
	t.Logf("%-32s %12s %12s %10s", "shape", "charged B", "heap B", "heap/charged")
	for _, shape := range shapes {
		held := make([]*ContextImpl, 0, shape.n)
		before := liveHeapBytes()
		for range shape.n {
			record := newSizeTestWorkflowRecord(shape.activities, shape.timers, shape.heartbeatSize)
			ms, err := NewMutableStateFromDB(shardContext, nil, log.NewNoopLogger(), tests.GlobalNamespaceEntry, record, 1)
			require.NoError(t, err)
			wfContext := NewContext(
				config,
				definition.NewWorkflowKey(tests.NamespaceID.String(), record.ExecutionInfo.WorkflowId, record.ExecutionState.RunId),
				chasm.WorkflowArchetypeID,
				log.NewNoopLogger(), log.NewNoopLogger(), metrics.NoopMetricsHandler,
				paginationLimiter, testhooks.TestHooks{},
			)
			wfContext.MutableState = ms
			held = append(held, wfContext)
		}
		heap := int(liveHeapBytes()-before) / shape.n
		charged := 0
		for _, wfContext := range held {
			charged += wfContext.ApproximateSize()
		}
		charged /= shape.n
		runtime.KeepAlive(held)

		ratio := float64(heap) / float64(charged)
		t.Logf("%-32s %12d %12d %9.2fx", shape.name, charged, heap, ratio)
		require.GreaterOrEqual(t, ratio, 0.5, "%s: cache charge exceeds retained heap", shape.name)
		require.LessOrEqual(t, ratio, 2.0, "%s: cache charge undercounts retained heap", shape.name)
	}
}

// TestMutableStateInMemorySizeAccounting verifies the deterministic part of the accounting:
// each pending protobuf message contributes its wire size plus a fixed Go heap overhead.
func TestMutableStateInMemorySizeAccounting(t *testing.T) {
	controller := gomock.NewController(t)
	config := tests.NewDynamicConfig()
	shardContext := shard.NewTestContext(controller, &persistencespb.ShardInfo{ShardId: 1, RangeId: 1}, config)
	registry := hsm.NewRegistry()
	require.NoError(t, RegisterStateMachine(registry))
	shardContext.SetStateMachineRegistry(registry)
	shardContext.Resource.ClusterMetadata.EXPECT().GetCurrentClusterName().Return("active").AnyTimes()
	shardContext.Resource.ClusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()
	shardContext.Resource.ClusterMetadata.EXPECT().ClusterNameForFailoverVersion(gomock.Any(), gomock.Any()).Return("active").AnyTimes()

	record := newSizeTestWorkflowRecord(3, 4, 0)
	record.ChildExecutionInfos = map[int64]*persistencespb.ChildExecutionInfo{
		1: {InitiatedEventId: 1},
	}
	record.RequestCancelInfos = map[int64]*persistencespb.RequestCancelInfo{
		1: {InitiatedEventId: 1},
	}
	record.SignalInfos = map[int64]*persistencespb.SignalInfo{
		1: {InitiatedEventId: 1},
	}
	record.SignalRequestedIds = []string{"a", "b"}

	ms, err := NewMutableStateFromDB(shardContext, nil, log.NewNoopLogger(), tests.GlobalNamespaceEntry, record, 1)
	require.NoError(t, err)

	expected := ms.GetApproximatePersistedSize() + contextHeapOverhead +
		3*activityInfoHeapOverhead +
		4*timerInfoHeapOverhead +
		1*childExecutionInfoHeapOverhead +
		1*requestCancelInfoHeapOverhead +
		1*signalInfoHeapOverhead +
		2*signalRequestedIDHeapOverhead
	require.Equal(t, expected, ms.GetApproximateInMemorySize())
	require.Greater(t, ms.GetApproximateInMemorySize(), 5*ms.GetApproximatePersistedSize())
}

func liveHeapBytes() uint64 {
	runtime.GC() //nolint:revive // a completed mark is needed for a stable reading
	runtime.GC() //nolint:revive // a completed mark is needed for a stable reading
	sample := []runtimemetrics.Sample{{Name: "/gc/heap/live:bytes"}}
	runtimemetrics.Read(sample)
	return sample[0].Value.Uint64()
}

func newSizeTestWorkflowRecord(activities, timers, heartbeatSize int) *persistencespb.WorkflowMutableState {
	now := timestamppb.New(time.Now())
	runID := uuid.NewString()
	record := &persistencespb.WorkflowMutableState{
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			NamespaceId:      tests.NamespaceID.String(),
			WorkflowId:       "size-test-" + uuid.NewString(),
			WorkflowTypeName: "size-test-type",
			TaskQueue:        "size-test-tq",
			StartTime:        now,
			LastUpdateTime:   now,
			ExecutionStats:   &persistencespb.ExecutionStats{},
			VersionHistories: versionhistory.NewVersionHistories(&historyspb.VersionHistory{}),
		},
		ExecutionState: &persistencespb.WorkflowExecutionState{
			RunId:           runID,
			CreateRequestId: uuid.NewString(),
			State:           enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING,
			Status:          enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			StartTime:       now,
		},
		ActivityInfos: map[int64]*persistencespb.ActivityInfo{},
		TimerInfos:    map[string]*persistencespb.TimerInfo{},
		NextEventId:   int64(activities + timers + 10),
	}
	for i := range activities {
		id := int64(i + 5)
		ai := &persistencespb.ActivityInfo{
			ScheduledEventId:       id,
			ScheduledTime:          timestamppb.New(time.Now()),
			StartedEventId:         id + 1,
			StartedTime:            timestamppb.New(time.Now()),
			ActivityId:             fmt.Sprintf("activity-%d", i),
			ActivityType:           &commonpb.ActivityType{Name: "size-test-activity"},
			RequestId:              uuid.NewString(),
			TaskQueue:              "size-test-tq",
			ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
			StartToCloseTimeout:    durationpb.New(time.Minute),
			HeartbeatTimeout:       durationpb.New(10 * time.Second),
			RetryInitialInterval:   durationpb.New(time.Second),
			RetryMaximumInterval:   durationpb.New(time.Minute),
			Attempt:                1,
		}
		if heartbeatSize > 0 {
			ai.LastHeartbeatDetails = &commonpb.Payloads{Payloads: []*commonpb.Payload{{
				Metadata: map[string][]byte{"encoding": []byte("binary/plain")},
				Data:     bytes.Repeat([]byte("x"), heartbeatSize),
			}}}
		}
		record.ActivityInfos[id] = ai
	}
	for i := range timers {
		timerID := fmt.Sprintf("timer-%d", i)
		record.TimerInfos[timerID] = &persistencespb.TimerInfo{
			TimerId:        timerID,
			StartedEventId: int64(i + 5),
			ExpiryTime:     timestamppb.New(time.Now().Add(time.Hour)),
		}
	}
	return record
}
