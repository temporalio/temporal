package matching

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/chasm/lib/flowcontrol/concurrency"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/matching/fc"
	"go.temporal.io/server/service/matching/simplelimiter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestParentPollForwarderBypassesFlowControl(t *testing.T) {
	t.Parallel()
	testPollForwarderBypassesFlowControl(t, parentPollForwarder)
}

func TestPriorityBacklogPollForwarderBypassesFlowControl(t *testing.T) {
	t.Parallel()
	testPollForwarderBypassesFlowControl(t, priorityBacklogPollForwarder)
}

func testPollForwarderBypassesFlowControl(t *testing.T, kind pollForwarderType) {
	t.Helper()
	dc := dynamicconfig.NewNoopCollection()
	taskQueue := tqid.UnsafeTaskQueueFamily("ns", "tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	cfg := newTaskQueueConfig(taskQueue, NewConfig(dc), "namespace")
	ts := clock.NewEventTimeSource()
	readiness := fc.NewReadiness(ts, nil, fc.NewReadinessConfig(dc), metrics.NoopMetricsHandler)
	t.Cleanup(readiness.Stop)

	// Pause local dispatch.
	rateLimit := &rateLimitManager{wholeQueueLimit: simplelimiter.MakeParams(0, 0)}
	manager := newFCManager(taskQueue.RootPartition(), &mockUserDataManager{}, rateLimit, readiness, dynamicconfig.GetBoolPropertyFn(false), metrics.NoopMetricsHandler)
	data := newMatcherData(cfg, log.NewNoopLogger(), ts, true, manager, func(syncMatchOutcome) {})
	t.Cleanup(data.Stop)

	task := newPollForwarderTask(pollForwarderPriority, kind)
	require.NoError(t, data.EnqueueTaskNoWait(task))
	require.Empty(t, task.Limiters())

	// The forwarder takes the poll without a local token.
	poller := &waitingPoller{startTime: ts.Now(), forwardCtx: t.Context()}
	require.Nil(t, data.MatchPollerImmediately(poller))
	require.NotNil(t, task.matchResult)
	require.Same(t, poller, task.matchResult.poller)
	require.Nil(t, task.fcTx)
}

func TestFCManagerInitialGrants(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		rate    float64
		granted int32
	}{
		{name: "zero rate", rate: 0, granted: 0},
		{name: "one per second", rate: 1, granted: 2},
		{name: "ten per second", rate: 10, granted: 11},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			configClient := dynamicconfig.NewMemoryClient()
			configClient.OverrideSetting(dynamicconfig.AdminMatchingNamespaceTaskqueueToPartitionDispatchRate, test.rate)
			config := newTaskQueueConfig(
				tqid.UnsafeTaskQueueFamily("test-namespace", "test-task-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY),
				NewConfig(dynamicconfig.NewCollection(configClient, log.NewNoopLogger())),
				"test-namespace",
			)
			manager := newRateLimitManager(nil, config, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
			manager.Start()
			t.Cleanup(manager.Stop)
			fcManager := newGrantTestFCManager(t, manager, clock.NewEventTimeSource().Update(time.Now()), dynamicconfig.GetBoolPropertyFn(false))

			require.Equal(t, test.granted, fcManager.grantEagerTokens(nil, 20))
			require.Zero(t, fcManager.grantEagerTokens(nil, 1))
		})
	}
}

func TestFCManagerGrantTokens(t *testing.T) {
	t.Run("new matcher applies the whole queue limit", func(t *testing.T) {
		manager := &rateLimitManager{
			config:          &taskQueueConfig{},
			wholeQueueLimit: simplelimiter.MakeParams(2, 500*time.Millisecond),
		}

		fcManager := newGrantTestFCManager(t, manager, clock.NewEventTimeSource().Update(time.Now()), dynamicconfig.GetBoolPropertyFn(false))
		granted := fcManager.grantEagerTokens(nil, 5)
		require.Equal(t, int32(2), granted)
		granted = fcManager.grantEagerTokens(nil, 1)
		require.Equal(t, int32(0), granted)
	})

	t.Run("new matcher isolates fairness keys", func(t *testing.T) {
		timeSource := clock.NewEventTimeSource().Update(time.Now())
		manager := &rateLimitManager{
			config:          &taskQueueConfig{},
			wholeQueueLimit: simplelimiter.NoLimit(),
			perKeyLimit:     simplelimiter.MakeParams(1, 0),
		}

		keyOne := &commonpb.Priority{FairnessKey: "one"}
		keyTwo := &commonpb.Priority{FairnessKey: "two"}
		fcManager := newGrantTestFCManager(t, manager, timeSource, dynamicconfig.GetBoolPropertyFn(false))
		granted := fcManager.grantEagerTokens(keyOne, 20)
		require.Equal(t, int32(1), granted)
		granted = fcManager.grantEagerTokens(keyOne, 1)
		require.Equal(t, int32(0), granted)
		granted = fcManager.grantEagerTokens(keyTwo, 1)
		require.Equal(t, int32(1), granted)

		timeSource.Advance(time.Second)
		granted = fcManager.grantEagerTokens(keyOne, 2)
		require.Equal(t, int32(1), granted)
	})
}

func newGrantTestFCManager(t *testing.T, rateLimit *rateLimitManager, timeSource clock.TimeSource, concurrencyLimitsEnabled dynamicconfig.BoolPropertyFn) *fcManager {
	t.Helper()
	partition := tqid.UnsafeTaskQueueFamily("test-namespace", "test-task-queue").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY).RootPartition()
	readiness := fc.NewReadiness(timeSource, nil, fc.NewReadinessConfig(dynamicconfig.NewNoopCollection()), metrics.NoopMetricsHandler)
	t.Cleanup(readiness.Stop)
	return newFCManager(partition, &mockUserDataManager{}, rateLimit, readiness, concurrencyLimitsEnabled, metrics.NoopMetricsHandler)
}

func TestEagerDispatchConsumesRateTokenForRegularDispatch(t *testing.T) {
	t.Parallel()
	manager, task := newTaskWithSharedDispatchRate(t)

	require.Equal(t, int32(1), manager.grantEagerTokens(nil, 1))
	require.ErrorIs(t, manager.TaskReady(task, nil), fc.ErrLocalLimiterBlocked)
}

func TestRegularDispatchConsumesRateTokenForEagerDispatch(t *testing.T) {
	t.Parallel()
	manager, task := newTaskWithSharedDispatchRate(t)

	require.NoError(t, manager.TaskReady(task, nil))
	task.fcTx.Close()
	require.Zero(t, manager.grantEagerTokens(nil, 1))
}

func newTaskWithSharedDispatchRate(t *testing.T) (*fcManager, *internalTask) {
	t.Helper()
	rateLimit := &rateLimitManager{
		wholeQueueLimit: simplelimiter.MakeParams(1, 0),
	}
	manager := newGrantTestFCManager(t, rateLimit, clock.NewEventTimeSource().Update(time.Now()), dynamicconfig.GetBoolPropertyFn(false))
	task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{CreateTime: timestamppb.Now()}, nil, 0, nil)
	require.NoError(t, task.updateLimitersFromConfig(manager))
	return manager, task
}

func TestEagerDispatchFairnessGrantPreservesOtherKeysCapacity(t *testing.T) {
	t.Parallel()
	manager := newGrantTestFCManager(t, &rateLimitManager{
		wholeQueueLimit: simplelimiter.MakeParams(2, 500*time.Millisecond),
		perKeyLimit:     simplelimiter.MakeParams(1, 0),
	}, clock.NewEventTimeSource().Update(time.Now()), dynamicconfig.GetBoolPropertyFn(false))
	first := &commonpb.Priority{FairnessKey: "first"}
	second := &commonpb.Priority{FairnessKey: "second"}
	require.Equal(t, int32(1), manager.grantEagerTokens(first, 10))
	require.Zero(t, manager.grantEagerTokens(first, 1))
	require.Equal(t, int32(1), manager.grantEagerTokens(second, 10))
	require.Zero(t, manager.grantEagerTokens(second, 1))
}

func TestEagerDispatchConcurrentGrants(t *testing.T) {
	t.Parallel()
	manager := newGrantTestFCManager(t, &rateLimitManager{
		wholeQueueLimit: simplelimiter.MakeParams(10, time.Second),
	}, clock.NewEventTimeSource().Update(time.Now()), dynamicconfig.GetBoolPropertyFn(false))
	const callers = 16
	results := make(chan int32, callers)
	for range callers {
		go func() { results <- manager.grantEagerTokens(nil, 5) }()
	}
	var total int32
	for range callers {
		total += <-results
	}
	require.Equal(t, int32(11), total)
}

func newConcurrencyLimitedFCManager(t *testing.T) *fcManager {
	t.Helper()

	manager := newGrantTestFCManager(t, &rateLimitManager{
		wholeQueueLimit: simplelimiter.MakeParams(1, 0),
	}, clock.NewEventTimeSource().Update(time.Now()), dynamicconfig.GetBoolPropertyFn(true))
	manager.userDataManager = &mockUserDataManager{data: &persistencespb.VersionedTaskQueueUserData{Data: &persistencespb.TaskQueueUserData{
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {Config: &taskqueuepb.TaskQueueConfig{
				QueueConcurrencyLimit: &taskqueuepb.ConcurrencyLimitConfig{ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 10}},
			}},
		},
	}}}
	return manager
}

func TestEagerDispatchBlocksConcurrencyLimitedQueues(t *testing.T) {
	t.Parallel()

	manager := newConcurrencyLimitedFCManager(t)
	require.Zero(t, manager.grantEagerTokens(nil, 1))
	manager.concurrencyLimitsEnabled = dynamicconfig.GetBoolPropertyFn(false)
	require.Equal(t, int32(1), manager.grantEagerTokens(nil, 1), "blocked concurrency grants must not consume rate tokens")
}

func TestCHASMActivityBypassesQueueConcurrencyLimit(t *testing.T) {
	t.Parallel()

	manager := newConcurrencyLimitedFCManager(t)
	task := newInternalTaskForSyncMatch(&persistencespb.TaskInfo{
		ComponentRef: []byte("activity ref"),
	}, nil, 0, nil)

	limiters, err := manager.UpdateLimitersFromConfig(nil, task)
	require.NoError(t, err)
	require.Len(t, limiters, 1)
	require.Equal(t, enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT, limiters[0].Type)
}

type trailerCapturingStream struct {
	grpc.ServerTransportStream
	trailer metadata.MD
}

func (s *trailerCapturingStream) SetTrailer(md metadata.MD) error {
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

func TestLimiterHintsTrailer_RoundTrip(t *testing.T) {
	t.Parallel()
	stream := &trailerCapturingStream{}
	ctx := grpc.NewContextWithServerTransportStream(context.Background(), stream)

	hints := []*taskqueuespb.LimiterHint{{
		LimiterType:        enumsspb.LIMITER_TYPE_CONCURRENCY,
		Key:                "key",
		Generation:         3,
		AvailableSlotsHint: 7,
	}}
	require.NoError(t, setLimiterHintsTrailer(ctx, hints))

	got := getLimiterHintsFromTrailer(stream.trailer)
	require.Len(t, got, 1)
	protorequire.ProtoEqual(t, hints[0], got[0])
}

func TestLimiterHintsTrailer_NoHints(t *testing.T) {
	t.Parallel()
	stream := &trailerCapturingStream{}
	ctx := grpc.NewContextWithServerTransportStream(context.Background(), stream)

	require.NoError(t, setLimiterHintsTrailer(ctx, nil))
	require.Nil(t, stream.trailer)
	require.Nil(t, getLimiterHintsFromTrailer(nil))
}

func TestLimiterHintsTrailer_Malformed(t *testing.T) {
	t.Parallel()
	require.Nil(t, getLimiterHintsFromTrailer(metadata.Pairs(limiterHintsTrailerName, "\xff\xff")))
}

func TestBlockedLatencyRecordedWhenUnblocked(t *testing.T) {
	t.Parallel()
	md, rateLimit, ts, capture := newBlockedMetricsTestMatcher(t)
	// 1 RPS with no burst, so one dispatch makes the limiter block for a second.
	rateLimit.SetEffectiveRPSAndSourceForTesting(1.0, enumspb.RATE_LIMIT_SOURCE_API)
	rateLimit.UpdateSimpleRateLimitWithBurstForTesting(0)

	t1 := newBlockedMetricsBacklogTask(1, ts, nil)
	require.NoError(t, md.EnqueueTaskNoWait(t1))
	require.Equal(t, t1, pollBlockedMetricsMatcher(md, ts).task)

	// Every poller makes the matcher check t2 again; nothing is recorded until it's dispatched.
	t2 := newBlockedMetricsBacklogTask(2, ts, nil)
	require.NoError(t, md.EnqueueTaskNoWait(t2))
	require.Nil(t, pollBlockedMetricsMatcher(md, ts))
	require.Nil(t, pollBlockedMetricsMatcher(md, ts))
	require.Empty(t, capture.Snapshot()[metrics.FlowControlBlockedLatency.Name()])

	ts.Advance(time.Second)
	require.Equal(t, t2, pollBlockedMetricsMatcher(md, ts).task)
	md.fcManager.recordDispatched(t2)
	latency := capture.Snapshot()[metrics.FlowControlBlockedLatency.Name()]
	require.Len(t, latency, 1)
	require.Equal(t, time.Second, latency[0].Value)
	require.Equal(t, enumsspb.LIMITER_TYPE_LOCAL_RATE_LIMIT.String(), latency[0].Tags["limiter_type"])
	require.Equal(t, metrics.LimiterScopeWholeQueue, latency[0].Tags["limiter_scope"])
}

// A task can pass Check, fail its concurrency Reserve, go back to the matcher, and be blocked
// again. That's one delayed dispatch, so it should record one sample covering the whole time it
// was delayed, not one per Check that passes.
func TestBlockedLatencyRecordedOncePerDispatch(t *testing.T) {
	t.Parallel()
	client := newBlockedMetricsConcurrencyClient()
	md, ts, capture := newConcurrencyBlockedMetricsTestMatcher(t, client)
	blockedLatency := func() []*metricstest.CapturedRecording {
		return capture.Snapshot()[metrics.FlowControlBlockedLatency.Name()]
	}
	task := newBlockedMetricsBacklogTask(1, ts, nil)
	// dispatch does what the matching engine does with a polled task: Reserve, then Commit and
	// dispatch, or put the task back in the matcher if Reserve is blocked.
	dispatch := func() bool {
		if err := task.fcTx.Reserve(t.Context()); err != nil {
			require.True(t, isFlowControlBlocked(err), "unexpected Reserve error: %v", err)
			task.resetMatcherState()
			require.NoError(t, md.EnqueueTaskNoWait(task))
			return false
		}
		require.NoError(t, task.fcTx.Commit(t.Context()))
		task.fcTx.Close()
		md.fcManager.recordDispatched(task)
		return true
	}
	// freeSlot answers the limiter's Wait with a free slot after d, and waits for the task to
	// pass Check.
	freeSlot := func(d time.Duration) {
		ts.Advance(d)
		client.wake <- struct{}{}
		await.RequireTrue(t, func() bool {
			res := pollBlockedMetricsMatcher(md, ts)
			return res != nil && res.task == task
		})
	}

	// The limiter starts out optimistic, so the task passes Check, but there's no slot.
	require.NoError(t, md.EnqueueTaskNoWait(task))
	require.Equal(t, task, pollBlockedMetricsMatcher(md, ts).task)
	require.False(t, dispatch())

	// Now it's blocked by the concurrency limiter until a slot frees up, and then another
	// partition takes the slot first, so Reserve fails again.
	require.Nil(t, pollBlockedMetricsMatcher(md, ts))
	freeSlot(time.Second)
	require.False(t, dispatch())
	require.Empty(t, blockedLatency(), "recorded before the task was dispatched")

	require.Nil(t, pollBlockedMetricsMatcher(md, ts))
	client.reserveOK.Store(true)
	freeSlot(time.Second)
	require.True(t, dispatch())

	latency := blockedLatency()
	require.Len(t, latency, 1)
	require.Equal(t, 2*time.Second, latency[0].Value)
	require.Equal(t, enumsspb.LIMITER_TYPE_CONCURRENCY.String(), latency[0].Tags["limiter_type"])
	require.Equal(t, metrics.LimiterScopeWholeQueue, latency[0].Tags["limiter_scope"])
}

func TestBlockedLatencyFairnessKeyScope(t *testing.T) {
	t.Parallel()
	md, rateLimit, ts, capture := newBlockedMetricsTestMatcher(t)
	rateLimit.SetFairnessKeyRateLimitDefaultForTesting(1.0, enumspb.RATE_LIMIT_SOURCE_API)
	rateLimit.UpdatePerKeySimpleRateLimitWithBurstForTesting(0)
	key := &commonpb.Priority{FairnessKey: "key1"}

	t1 := newBlockedMetricsBacklogTask(1, ts, key)
	require.NoError(t, md.EnqueueTaskNoWait(t1))
	require.Equal(t, t1, pollBlockedMetricsMatcher(md, ts).task)
	t2 := newBlockedMetricsBacklogTask(2, ts, key)
	require.NoError(t, md.EnqueueTaskNoWait(t2))
	require.Nil(t, pollBlockedMetricsMatcher(md, ts))

	ts.Advance(time.Second)
	require.Equal(t, t2, pollBlockedMetricsMatcher(md, ts).task)
	md.fcManager.recordDispatched(t2)
	latency := capture.Snapshot()[metrics.FlowControlBlockedLatency.Name()]
	require.Len(t, latency, 1)
	require.Equal(t, metrics.LimiterScopeKeyed, latency[0].Tags["limiter_scope"])
}

func TestBlockedSyncMatchAttemptNotRecorded(t *testing.T) {
	t.Parallel()
	md, rateLimit, ts, capture := newBlockedMetricsTestMatcher(t)
	rateLimit.SetEffectiveRPSAndSourceForTesting(1.0, enumspb.RATE_LIMIT_SOURCE_API)
	rateLimit.UpdateSimpleRateLimitWithBurstForTesting(0)
	for range 2 {
		go md.EnqueuePollerAndWait([]context.Context{t.Context()}, &waitingPoller{startTime: ts.Now(), pollMetadata: &pollMetadata{}})
	}
	await.RequireTrue(t, func() bool {
		md.lock.Lock()
		defer md.lock.Unlock()
		return md.pollers.Len() == 2
	})
	newSyncTask := func() *internalTask {
		return newInternalTaskForSyncMatch(&persistencespb.TaskInfo{CreateTime: timestamppb.New(ts.Now())}, nil, 0, nil)
	}
	require.Equal(t, syncMatchSuccess, md.MatchTaskImmediately(newSyncTask()))

	// The caller spools a blocked attempt to the backlog, where the backlog task is recorded if
	// it's blocked, so the attempt itself shouldn't be.
	require.Equal(t, syncMatchRateLimited, md.MatchTaskImmediately(newSyncTask()))
	ts.Advance(time.Second)
	require.Empty(t, capture.Snapshot()[metrics.FlowControlBlockedLatency.Name()])
}

// newBlockedMetricsTestMatcher returns a matcher whose flow control metrics are captured. Each
// test gets its own matcher because limiter timers fire asynchronously and can outlive the test.
func newBlockedMetricsTestMatcher(t *testing.T) (*matcherData, *rateLimitManager, *clock.EventTimeSource, *metricstest.Capture) {
	t.Helper()
	dc := dynamicconfig.NewNoopCollection()
	taskQueue := tqid.UnsafeTaskQueueFamily("nsid", "tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	cfg := newTaskQueueConfig(taskQueue, NewConfig(dc), "nsname")
	ts := clock.NewEventTimeSource().Update(time.Now())
	ts.UseAsyncTimers(true)
	rateLimit := newRateLimitManager(&mockUserDataManager{}, cfg, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	rateLimit.Start()
	t.Cleanup(rateLimit.Stop)
	readiness := fc.NewReadiness(ts, nil, fc.NewReadinessConfig(dc), metrics.NoopMetricsHandler)
	t.Cleanup(readiness.Stop)
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	md := newMatcherData(cfg, log.NewNoopLogger(), ts, true,
		newFCManager(taskQueue.RootPartition(), &mockUserDataManager{}, rateLimit, readiness, dynamicconfig.GetBoolPropertyFn(false), handler), func(syncMatchOutcome) {})
	t.Cleanup(md.Stop)
	return &md, rateLimit, ts, capture
}

// blockedMetricsConcurrencyClient is a fake concurrency service. Reserve fails until reserveOK
// is set, and each Wait returns one free slot when the test sends on wake.
type blockedMetricsConcurrencyClient struct {
	fcpb.ConcurrencyServiceClient
	reserveOK  atomic.Bool
	generation atomic.Int64
	wake       chan struct{}
}

func newBlockedMetricsConcurrencyClient() *blockedMetricsConcurrencyClient {
	return &blockedMetricsConcurrencyClient{wake: make(chan struct{})}
}

func (c *blockedMetricsConcurrencyClient) Batch(
	_ context.Context,
	req *fcpb.ConcurrencyServiceBatchRequest,
	_ ...grpc.CallOption,
) (*fcpb.ConcurrencyServiceBatchResponse, error) {
	res := &fcpb.ConcurrencyServiceBatchResponse{Generation: c.generation.Add(1)}
	for range req.GetReserveSlots() {
		res.ReserveSuccess = append(res.ReserveSuccess, c.reserveOK.Load())
	}
	for range req.GetCommitSlots() {
		res.CommitSuccess = append(res.CommitSuccess, true)
	}
	return res, nil
}

func (c *blockedMetricsConcurrencyClient) Wait(
	ctx context.Context,
	_ *fcpb.ConcurrencyServiceWaitRequest,
	_ ...grpc.CallOption,
) (*fcpb.ConcurrencyServiceWaitResponse, error) {
	select {
	case <-c.wake:
		return &fcpb.ConcurrencyServiceWaitResponse{Generation: c.generation.Add(1), WakeTokens: 1}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// newConcurrencyBlockedMetricsTestMatcher returns a matcher for an activity queue with a
// whole-queue concurrency limit, backed by client, whose flow control metrics are captured.
func newConcurrencyBlockedMetricsTestMatcher(t *testing.T, client fcpb.ConcurrencyServiceClient) (*matcherData, *clock.EventTimeSource, *metricstest.Capture) {
	t.Helper()
	// Send each concurrency request on its own: batching waits on timers from ts, which only
	// advances when the test says so.
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		concurrency.MatchingClientBatcherOptions.Key(): map[string]any{"MaxItems": 1, "IdleTime": "1m", "ClearInterval": "1h"},
	}, log.NewNoopLogger())
	taskQueue := tqid.UnsafeTaskQueueFamily("nsid", "tq").TaskQueue(enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	cfg := newTaskQueueConfig(taskQueue, NewConfig(dc), "nsname")
	ts := clock.NewEventTimeSource().Update(time.Now())
	ts.UseAsyncTimers(true)
	userDataManager := &mockUserDataManager{data: &persistencespb.VersionedTaskQueueUserData{Data: &persistencespb.TaskQueueUserData{
		PerType: map[int32]*persistencespb.TaskQueueTypeUserData{
			int32(enumspb.TASK_QUEUE_TYPE_ACTIVITY): {Config: &taskqueuepb.TaskQueueConfig{
				QueueConcurrencyLimit: &taskqueuepb.ConcurrencyLimitConfig{ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}},
			}},
		},
	}}}
	rateLimit := newRateLimitManager(userDataManager, cfg, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	rateLimit.Start()
	t.Cleanup(rateLimit.Stop)
	readiness := fc.NewReadiness(ts, client, fc.NewReadinessConfig(dc), metrics.NoopMetricsHandler)
	t.Cleanup(readiness.Stop)
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	md := newMatcherData(cfg, log.NewNoopLogger(), ts, true,
		newFCManager(taskQueue.RootPartition(), userDataManager, rateLimit, readiness, dynamicconfig.GetBoolPropertyFn(true), handler), func(syncMatchOutcome) {})
	t.Cleanup(md.Stop)
	return &md, ts, capture
}

func newBlockedMetricsBacklogTask(id int64, ts clock.TimeSource, pri *commonpb.Priority) *internalTask {
	return newInternalTaskFromBacklog(&persistencespb.AllocatedTaskInfo{
		TaskId: id,
		Data:   &persistencespb.TaskInfo{CreateTime: timestamppb.New(ts.Now()), Priority: pri},
	}, nil)
}

func pollBlockedMetricsMatcher(md *matcherData, ts clock.TimeSource) *matchResult {
	return md.MatchPollerImmediately(&waitingPoller{startTime: ts.Now(), pollMetadata: &pollMetadata{}})
}
