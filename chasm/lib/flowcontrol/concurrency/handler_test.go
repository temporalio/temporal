package concurrency

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/streambatcher"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type testLibrary struct {
	chasm.UnimplementedLibrary
}

func (*testLibrary) Name() string {
	return "flowcontrol_test"
}

func (*testLibrary) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*Component]("concurrency_limiter"),
	}
}

func newTestMutableContext(now time.Time) *chasm.MockMutableContext {
	return &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time { return now },
		},
	}
}

type testHandlerContext struct {
	ctx        context.Context
	engine     *chasmtest.Engine
	handler    *Handler
	key        batchKey
	timeSource *clock.EventTimeSource
}

func newTestHandlerContext(t *testing.T) *testHandlerContext {
	t.Helper()
	registry := chasm.NewRegistry(log.NewNoopLogger())
	require.NoError(t, registry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, registry.Register(&testLibrary{}))
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	engine := chasmtest.NewEngine(t, registry, chasmtest.WithTimeSource(timeSource))
	return &testHandlerContext{
		ctx:        chasm.NewEngineContext(context.Background(), engine),
		engine:     engine,
		handler:    NewHandler(log.NewTestLogger(), dynamicconfig.NewNoopCollection()),
		key:        batchKey{namespaceID: "namespace", key: "limiter"},
		timeSource: timeSource,
	}
}

func (tc *testHandlerContext) start(t *testing.T, limit int32) {
	t.Helper()
	req := &fcpb.ConcurrencyServiceBatchRequest{
		NamespaceId:         tc.key.namespaceID,
		Key:                 tc.key.key,
		ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: limit},
		ConfigUpdateVersion: 1,
	}
	_, err := chasm.StartExecution(
		tc.ctx,
		chasm.ExecutionKey{NamespaceID: tc.key.namespaceID, BusinessID: tc.key.key},
		initFn,
		chasmReq{items: []batchReq{{ctx: tc.ctx, req: req}}},
	)
	require.NoError(t, err)
}

// testUpdateFn calls updateFn with default dynamic config values.
func testUpdateFn(c *Component, cctx chasm.MutableContext, creq chasmReq) ([]*fcpb.ConcurrencyServiceBatchResponse, error) {
	creq.reserveTimeout = defaultReserveTimeout
	creq.stagedWake = defaultStagedWakeOptions
	return updateFn(c, cctx, creq)
}

func (tc *testHandlerContext) apply(reqs ...*fcpb.ConcurrencyServiceBatchRequest) []batchRes {
	items := make([]batchReq, len(reqs))
	for i, req := range reqs {
		items[i] = batchReq{ctx: tc.ctx, req: req}
	}
	return tc.handler.applyBatch(tc.key, items)
}

func newBatchTestHandler(t *testing.T, maxItems int) *Handler {
	t.Helper()
	opts := streambatcher.BatcherOptions{
		MaxItems: maxItems,
		MinDelay: time.Second,
		MaxDelay: time.Second,
		IdleTime: time.Minute,
	}
	t.Cleanup(func() {
		// Let the batcher workers reach their idle deadline before the bubble exits.
		synctest.Sleep(opts.MaxDelay + opts.IdleTime)
	})
	return NewHandler(log.NewTestLogger(), dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		ServerBatcherOptions.Key(): opts,
	}, log.NewNoopLogger()))
}

func callBatchAsync(ctx context.Context, handler *Handler, req *fcpb.ConcurrencyServiceBatchRequest) <-chan batchRes {
	result := make(chan batchRes, 1)
	go func() {
		res, err := handler.Batch(ctx, req)
		result <- batchRes{res: res, err: err}
	}()
	return result
}

func TestHandlerBatchCoalescesRequests(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tc := newTestHandlerContext(t)
		tc.start(t, 2)
		h := newBatchTestHandler(t, 2)

		first := callBatchAsync(tc.ctx, h, &fcpb.ConcurrencyServiceBatchRequest{
			NamespaceId:  tc.key.namespaceID,
			Key:          tc.key.key,
			ReserveSlots: []string{"first"},
		})
		synctest.Wait() // The first request is waiting in the batch.
		second := callBatchAsync(tc.ctx, h, &fcpb.ConcurrencyServiceBatchRequest{
			NamespaceId:  tc.key.namespaceID,
			Key:          tc.key.key,
			ReserveSlots: []string{"second", "third"},
		})

		// Both callers see the state after the last slot was taken, with their own results.
		firstResult := await.Rcv(t, first)
		require.NoError(t, firstResult.err)
		protorequire.ProtoEqual(t, &fcpb.ConcurrencyServiceBatchResponse{
			Generation:     1,
			ReserveSuccess: []bool{true},
		}, firstResult.res)
		secondResult := await.Rcv(t, second)
		require.NoError(t, secondResult.err)
		protorequire.ProtoEqual(t, &fcpb.ConcurrencyServiceBatchResponse{
			Generation:     1,
			ReserveSuccess: []bool{true, false},
		}, secondResult.res)
	})
}

func TestHandlerBatchSeparatesNamespacesAndLimiterKeys(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		keys := []chasm.ExecutionKey{
			{NamespaceID: "first-namespace", BusinessID: "first-limiter"},
			{NamespaceID: "first-namespace", BusinessID: "second-limiter"},
			{NamespaceID: "second-namespace", BusinessID: "first-limiter"},
		}
		h := newBatchTestHandler(t, len(keys))
		calls := make(chan chasm.ExecutionKey, len(keys))
		updateErr := serviceerror.NewUnavailable("update failed")
		engine := chasm.NewMockEngine(gomock.NewController(t))
		engine.EXPECT().UpdateComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, ref chasm.ComponentRef, _ func(chasm.MutableContext, chasm.Component) error, _ ...chasm.TransitionOption) ([]byte, error) {
				calls <- ref.ExecutionKey
				return nil, updateErr
			},
		).AnyTimes()
		ctx := chasm.NewEngineContext(t.Context(), engine)

		results := make([]<-chan batchRes, 0, len(keys))
		for _, key := range keys {
			results = append(results, callBatchAsync(ctx, h, &fcpb.ConcurrencyServiceBatchRequest{
				NamespaceId: key.NamespaceID,
				Key:         key.BusinessID,
				CommitSlots: []string{"slot"},
			}))
		}

		for _, result := range results {
			res := await.Rcv(t, result)
			require.ErrorIs(t, res.err, updateErr)
			require.Nil(t, res.res)
		}
		require.Len(t, calls, len(keys))
		actual := make([]chasm.ExecutionKey, 0, len(keys))
		for range keys {
			actual = append(actual, await.Rcv(t, calls))
		}
		require.ElementsMatch(t, keys, actual)
	})
}

func TestHandlerBatchCanceledLaterCaller(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tc := newTestHandlerContext(t)
		tc.start(t, 1)
		h := newBatchTestHandler(t, 3)

		first := callBatchAsync(tc.ctx, h, &fcpb.ConcurrencyServiceBatchRequest{
			NamespaceId:  tc.key.namespaceID,
			Key:          tc.key.key,
			ReserveSlots: []string{"live"},
		})
		synctest.Wait() // Put the live caller first in the shared batch.
		ctx, cancel := context.WithCancel(tc.ctx)
		defer cancel()
		second := callBatchAsync(ctx, h, &fcpb.ConcurrencyServiceBatchRequest{
			NamespaceId: tc.key.namespaceID,
			Key:         tc.key.key,
			CommitSlots: []string{"missing"},
		})
		synctest.Wait()
		cancel()
		synctest.Wait()

		// The canceled caller can return while the batch is still waiting for more items.
		select {
		case res := <-second:
			require.ErrorIs(t, res.err, context.Canceled)
			require.Nil(t, res.res)
		default:
			t.Fatal("canceled Batch did not return")
		}
		res := await.Rcv(t, first)
		require.NoError(t, res.err)
		protorequire.ProtoEqual(t, &fcpb.ConcurrencyServiceBatchResponse{
			Generation:     1,
			ReserveSuccess: []bool{true},
		}, res.res)
	})
}

func TestHandlerBatchCanceledFirstCaller(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newBatchTestHandler(t, 2)
		type updateCall struct {
			err      error
			deadline time.Time
		}
		calls := make(chan updateCall, 1)
		updateErr := serviceerror.NewUnavailable("update failed")
		engine := chasm.NewMockEngine(gomock.NewController(t))
		engine.EXPECT().UpdateComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ chasm.ComponentRef, _ func(chasm.MutableContext, chasm.Component) error, _ ...chasm.TransitionOption) ([]byte, error) {
				deadline, _ := ctx.Deadline()
				calls <- updateCall{err: ctx.Err(), deadline: deadline}
				return nil, updateErr
			},
		)
		engineCtx := chasm.NewEngineContext(t.Context(), engine)
		req := &fcpb.ConcurrencyServiceBatchRequest{
			NamespaceId: "namespace",
			Key:         "limiter",
			CommitSlots: []string{"slot"},
		}

		firstCtx, cancelFirst := context.WithTimeout(engineCtx, time.Minute)
		defer cancelFirst()
		first := callBatchAsync(firstCtx, h, req)
		synctest.Wait() // The first request is waiting in the batch.
		cancelFirst()
		require.ErrorIs(t, await.Rcv(t, first).err, context.Canceled)
		lateDeadline := time.Now().Add(time.Hour)
		secondCtx, cancelSecond := context.WithDeadline(engineCtx, lateDeadline)
		defer cancelSecond()
		second := callBatchAsync(secondCtx, h, req)

		// The batch runs with the latest deadline and is not canceled by the first caller.
		require.Equal(t, updateCall{deadline: lateDeadline}, await.Rcv(t, calls))
		require.ErrorIs(t, await.Rcv(t, second).err, updateErr)
	})
}

func TestHandlerWaiterEntries(t *testing.T) {
	h := NewHandler(log.NewTestLogger(), dynamicconfig.NewNoopCollection())
	key := batchKey{namespaceID: "namespace", key: "limiter"}
	otherKey := batchKey{namespaceID: "namespace", key: "other"}

	h.registerWaiter(key, 10, 2)
	h.registerWaiter(key, 20, 2)
	h.registerWaiter(key, 20, 1)
	h.registerWaiter(key, 30, 1)
	h.registerWaiter(otherKey, 5, 1)

	tests := []struct {
		wantTokens   int32
		wantWakeUpTo int64
		wantWakeAll  bool
	}{
		{wantTokens: 1, wantWakeUpTo: 10},
		{wantTokens: 2, wantWakeUpTo: 10},
		{wantTokens: 3, wantWakeUpTo: 20},
		{wantTokens: 5, wantWakeUpTo: 20},
		{wantTokens: 6, wantWakeAll: true},
		{wantTokens: 7, wantWakeAll: true},
	}
	for _, tt := range tests {
		wakeUpTo, wakeAll := h.getWakeLevel(key, tt.wantTokens)
		require.Equal(t, tt.wantWakeUpTo, wakeUpTo)
		require.Equal(t, tt.wantWakeAll, wakeAll)
	}

	h.unregisterWaiter(key, 20, 1)
	wakeUpTo, wakeAll := h.getWakeLevel(key, 5)
	require.Zero(t, wakeUpTo)
	require.True(t, wakeAll)

	h.unregisterWaiter(key, 10, 2)
	h.unregisterWaiter(key, 20, 2)
	h.unregisterWaiter(key, 30, 1)
	require.NotContains(t, h.waiterShardFor(key).waiters, key)
	require.Contains(t, h.waiterShardFor(otherKey).waiters, otherKey)

	wakeUpTo, wakeAll = h.getWakeLevel(key, 1)
	require.Zero(t, wakeUpTo)
	require.True(t, wakeAll)
}

func TestHandlerWaitRetriesWithCurrentGeneration(t *testing.T) {
	tc := newTestHandlerContext(t)
	tc.start(t, 1)
	res := tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"slot"}})
	require.NoError(t, res[0].err)
	require.Equal(t, int64(1), res[0].res.Generation)
	res = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CommitSlots: []string{"slot"}})
	require.NoError(t, res[0].err)
	require.Equal(t, []bool{true}, res[0].res.CommitSuccess)
	res = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReleaseSlots: []string{"slot"}})
	require.NoError(t, res[0].err)
	req := &fcpb.ConcurrencyServiceWaitRequest{
		NamespaceId: tc.key.namespaceID,
		Key:         tc.key.key,
	}

	waitRes, err := tc.handler.Wait(tc.ctx, req)
	require.NoError(t, err)
	require.Equal(t, int64(1), waitRes.Generation)
	require.Equal(t, int32(1), waitRes.WakeTokens)
	require.Zero(t, req.Generation)
	require.Zero(t, req.WakePriority)
	require.Zero(t, req.RequestedWakeTokens)
	require.Empty(t, tc.handler.waiterShardFor(tc.key).waiters)
}

func TestHandlerWaitLongPollTimeoutReturnsRequestGeneration(t *testing.T) {
	tc := newTestHandlerContext(t)
	tc.start(t, 0)
	ctx, cancel := context.WithCancel(tc.ctx)
	cancel()

	res, err := tc.handler.Wait(ctx, &fcpb.ConcurrencyServiceWaitRequest{
		NamespaceId:  tc.key.namespaceID,
		Key:          tc.key.key,
		WakePriority: 100,
	})
	require.NoError(t, err)
	require.Zero(t, res.Generation)
	require.Zero(t, res.WakeTokens)
	require.Empty(t, tc.handler.waiterShardFor(tc.key).waiters)
}

func TestHandlerWaitDeadlineExceededReturnsRequestGeneration(t *testing.T) {
	engine := chasm.NewMockEngine(gomock.NewController(t))
	engine.EXPECT().PollComponent(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, context.DeadlineExceeded)
	h := NewHandler(log.NewTestLogger(), dynamicconfig.NewNoopCollection())
	ctx := chasm.NewEngineContext(context.Background(), engine)

	res, err := h.Wait(ctx, &fcpb.ConcurrencyServiceWaitRequest{
		NamespaceId:  "namespace",
		Key:          "limiter",
		Generation:   2,
		WakePriority: 100,
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), res.Generation)
	require.Zero(t, res.WakeTokens)
	require.Empty(t, h.waiterShardFor(batchKey{namespaceID: "namespace", key: "limiter"}).waiters)
}

func TestHandlerWaitUsesLongPollConfig(t *testing.T) {
	longPoll := WaitLongPollOptions{Timeout: 5 * time.Second, Buffer: 2 * time.Second}
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		WaitLongPoll.Key(): longPoll,
	}, log.NewNoopLogger())
	h := NewHandler(log.NewTestLogger(), dc)

	tests := []struct {
		name          string
		parentTimeout time.Duration
		wantTimeout   time.Duration
	}{
		{name: "no parent deadline", wantTimeout: longPoll.Timeout},
		{name: "long parent deadline", parentTimeout: time.Minute, wantTimeout: longPoll.Timeout},
		{name: "short parent deadline", parentTimeout: 4 * time.Second, wantTimeout: 4*time.Second - longPoll.Buffer},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotTimeout time.Duration
			engine := chasm.NewMockEngine(gomock.NewController(t))
			engine.EXPECT().PollComponent(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ chasm.ComponentRef, _ func(chasm.Context, chasm.Component) (bool, error), _ ...chasm.TransitionOption) ([]byte, error) {
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					gotTimeout = time.Until(deadline)
					return nil, context.DeadlineExceeded
				})
			ctx := chasm.NewEngineContext(context.Background(), engine)
			if tt.parentTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.parentTimeout)
				defer cancel()
			}

			_, err := h.Wait(ctx, &fcpb.ConcurrencyServiceWaitRequest{NamespaceId: "namespace", Key: "limiter"})
			require.NoError(t, err)
			require.InDelta(t, tt.wantTimeout, gotTimeout, float64(time.Second))
		})
	}
}

func TestHandlerWaitPropagatesPollError(t *testing.T) {
	testErr := errors.New("poll failed")
	engine := chasm.NewMockEngine(gomock.NewController(t))
	engine.EXPECT().PollComponent(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, testErr)
	h := NewHandler(log.NewTestLogger(), dynamicconfig.NewNoopCollection())
	ctx := chasm.NewEngineContext(context.Background(), engine)
	key := batchKey{namespaceID: "namespace", key: "limiter"}

	res, err := h.Wait(ctx, &fcpb.ConcurrencyServiceWaitRequest{
		NamespaceId:  key.namespaceID,
		Key:          key.key,
		Generation:   2,
		WakePriority: 100,
	})
	require.ErrorIs(t, err, testErr)
	require.Nil(t, res)
	require.Empty(t, h.waiterShardFor(key).waiters)
}

func TestHandlerApplyBatchSlotLifecycle(t *testing.T) {
	tc := newTestHandlerContext(t)

	ress := tc.apply(&fcpb.ConcurrencyServiceBatchRequest{
		ReserveSlots:        []string{"first"},
		ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1},
		ConfigUpdateVersion: 1,
	})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)
	require.Equal(t, int64(1), ress[0].res.Generation)

	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CommitSlots: []string{"first", "first"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true, true}, ress[0].res.CommitSuccess)

	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CancelReservationSlots: []string{"first"}})
	require.NoError(t, ress[0].err)
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"second"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{false}, ress[0].res.ReserveSuccess)

	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReleaseSlots: []string{"first", "first"}})
	require.NoError(t, ress[0].err)
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"second", "second"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true, true}, ress[0].res.ReserveSuccess)
	require.Equal(t, int64(2), ress[0].res.Generation)

	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CancelReservationSlots: []string{"second", "second"}})
	require.NoError(t, ress[0].err)
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"third"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)
	require.Equal(t, int64(3), ress[0].res.Generation)
}

func TestHandlerApplyBatchByRunID(t *testing.T) {
	tc := newTestHandlerContext(t)
	// The test engine doesn't generate run ids, so start with an explicit one.
	const runID = "test-run"
	_, err := chasm.StartExecution(
		tc.ctx,
		chasm.ExecutionKey{NamespaceID: tc.key.namespaceID, BusinessID: tc.key.key, RunID: runID},
		initFn,
		chasmReq{items: []batchReq{{ctx: tc.ctx, req: &fcpb.ConcurrencyServiceBatchRequest{
			ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3},
			ConfigUpdateVersion: 1,
		}}}},
	)
	require.NoError(t, err)

	// without a run id, the response tells us the run id
	ress := tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"first"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, runID, ress[0].res.RunId)

	// addressed by run id
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{RunId: runID, ReserveSlots: []string{"second"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)
	require.Equal(t, runID, ress[0].res.RunId)

	// unknown run id: reserve falls back to the current run
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{RunId: "unknown-run", ReserveSlots: []string{"third"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)
	require.Equal(t, runID, ress[0].res.RunId)

	// unknown run id: commit (no start) also falls back to the current run
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{RunId: "unknown-run", CommitSlots: []string{"first"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.CommitSuccess)
	require.Equal(t, runID, ress[0].res.RunId)

	// release frees a slot, then Wait works by run id or with a stale one
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{RunId: runID, ReleaseSlots: []string{"first"}})
	require.NoError(t, ress[0].err)
	for _, reqRunID := range []string{runID, "unknown-run"} {
		waitRes, err := tc.handler.Wait(tc.ctx, &fcpb.ConcurrencyServiceWaitRequest{
			NamespaceId: tc.key.namespaceID,
			Key:         tc.key.key,
			Generation:  ress[0].res.Generation,
			RunId:       reqRunID,
		})
		require.NoError(t, err)
		require.Equal(t, int32(1), waitRes.WakeTokens)
		require.Equal(t, runID, waitRes.RunId)
	}
}

func TestHandlerApplyBatchClosedRun(t *testing.T) {
	tc := newTestHandlerContext(t)
	// The test engine doesn't generate run ids, so start with an explicit one.
	const closedRunID = "closed-run"
	closedKey := chasm.ExecutionKey{NamespaceID: tc.key.namespaceID, BusinessID: tc.key.key, RunID: closedRunID}
	_, err := chasm.StartExecution(tc.ctx, closedKey, initFn, chasmReq{items: []batchReq{{ctx: tc.ctx, req: &fcpb.ConcurrencyServiceBatchRequest{
		ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1},
		ConfigUpdateVersion: 1,
	}}}})
	require.NoError(t, err)
	ress := tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"old"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)

	// Close the run. Limiters don't close themselves, but they can be terminated.
	backend, err := tc.engine.BackendForRef(chasm.NewComponentRef[*Component](closedKey))
	require.NoError(t, err)
	backend.HandleGetExecutionState = func() *persistencespb.WorkflowExecutionState {
		return &persistencespb.WorkflowExecutionState{
			State:  enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		}
	}
	backend.HandleGetExecutionInfo = func() *persistencespb.WorkflowExecutionInfo {
		return &persistencespb.WorkflowExecutionInfo{CloseTime: timestamppb.New(tc.timeSource.Now())}
	}

	// Without a reserve, a closed run is treated as missing, by run id or as the current run.
	for _, runID := range []string{closedRunID, ""} {
		ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{RunId: runID, CommitSlots: []string{"old"}, ReleaseSlots: []string{"old"}})
		require.NoError(t, ress[0].err)
		require.Equal(t, []bool{false}, ress[0].res.CommitSuccess)
		require.Empty(t, ress[0].res.RunId)
	}

	// Wait reports a closed run as NotFound, by run id or as the current run, rather than
	// polling it until timeout.
	for _, runID := range []string{closedRunID, ""} {
		_, err = tc.handler.Wait(tc.ctx, &fcpb.ConcurrencyServiceWaitRequest{
			NamespaceId: tc.key.namespaceID,
			Key:         tc.key.key,
			Generation:  ress[0].res.GetGeneration(),
			RunId:       runID,
		})
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
	}

	// A reserve starts a new run, which doesn't have the closed run's slots.
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{RunId: closedRunID, ReserveSlots: []string{"new"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)
	require.NotEqual(t, closedRunID, ress[0].res.RunId)
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CommitSlots: []string{"new", "old"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true, false}, ress[0].res.CommitSuccess)
}

func TestHandlerApplyBatchCommitAfterReservationExpiry(t *testing.T) {
	tc := newTestHandlerContext(t)

	ress := tc.apply(&fcpb.ConcurrencyServiceBatchRequest{
		ReserveSlots:        []string{"expired"},
		ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1},
		ConfigUpdateVersion: 1,
	})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)
	tc.timeSource.Update(tc.timeSource.Now().Add(defaultReserveTimeout + time.Second))

	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CommitSlots: []string{"expired"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{false}, ress[0].res.CommitSuccess)
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"replacement"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.ReserveSuccess)
	require.Equal(t, int64(2), ress[0].res.Generation)
}

func TestHandlerApplyBatchUsesReserveTimeoutConfig(t *testing.T) {
	tc := newTestHandlerContext(t)
	reserveTimeout := 5 * time.Second
	tc.handler = NewHandler(log.NewTestLogger(), dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		ReserveTimeout.Key(): reserveTimeout,
	}, log.NewNoopLogger()))

	ress := tc.apply(&fcpb.ConcurrencyServiceBatchRequest{
		ReserveSlots:        []string{"short", "long"},
		ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 2},
		ConfigUpdateVersion: 1,
	})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true, true}, ress[0].res.ReserveSuccess)
	tc.timeSource.Update(tc.timeSource.Now().Add(reserveTimeout - 2*time.Second))
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CommitSlots: []string{"long"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{true}, ress[0].res.CommitSuccess)

	tc.timeSource.Update(tc.timeSource.Now().Add(4 * time.Second))
	ress = tc.apply(&fcpb.ConcurrencyServiceBatchRequest{CommitSlots: []string{"short"}})
	require.NoError(t, ress[0].err)
	require.Equal(t, []bool{false}, ress[0].res.CommitSuccess)
}

func TestHandlerApplyBatchWithoutReserveOnMissingLimiterIsNoop(t *testing.T) {
	tc := newTestHandlerContext(t)

	for _, runID := range []string{"", "unknown-run"} {
		ress := tc.apply(
			&fcpb.ConcurrencyServiceBatchRequest{RunId: runID, CommitSlots: []string{"missing", "missing2"}},
			&fcpb.ConcurrencyServiceBatchRequest{RunId: runID, ReleaseSlots: []string{"missing"}},
			&fcpb.ConcurrencyServiceBatchRequest{RunId: runID, CancelReservationSlots: []string{"missing"}},
		)
		require.Len(t, ress, 3)
		for _, res := range ress {
			require.NoError(t, res.err)
			require.Empty(t, res.res.GetRunId(), "no limiter state")
		}
		require.Equal(t, []bool{false, false}, ress[0].res.GetCommitSuccess())
		require.Empty(t, ress[1].res.GetCommitSuccess())
		require.Empty(t, ress[2].res.GetCommitSuccess())
	}
}

func TestInitFn(t *testing.T) {
	tests := []struct {
		name        string
		limit       int32
		wantWakeAll bool
	}{
		{name: "positive limit starts unblocked", limit: 2, wantWakeAll: true},
		{name: "zero limit starts blocked", limit: 0, wantWakeAll: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := initFn(nil, chasmReq{items: []batchReq{{
				req: &fcpb.ConcurrencyServiceBatchRequest{
					ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: tt.limit},
					ConfigUpdateVersion: 4,
				},
			}}})
			require.NoError(t, err)
			require.Equal(t, tt.limit, c.Config.ConcurrentTasks)
			require.Equal(t, int64(4), c.ConfigVersion)
			require.Equal(t, tt.wantWakeAll, c.WakeAll)
		})
	}
}

func TestInitFnUsesNewestConfigInBatch(t *testing.T) {
	c, err := initFn(nil, chasmReq{items: []batchReq{
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3},
			ConfigUpdateVersion: 3,
		}},
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1},
			ConfigUpdateVersion: 2,
		}},
	}})
	require.NoError(t, err)
	require.Equal(t, int32(3), c.Config.ConcurrentTasks)
	require.Equal(t, int64(3), c.ConfigVersion)
	require.True(t, c.WakeAll)
}

func TestUpdateFnReserveLastSlotIncrementsGeneration(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(1)
	c.Generation = 3
	c.WakeUpTo = 100
	c.WakeAll = true
	c.WakeStage = 4

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{{
		req: &fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"new"}},
	}}})
	require.NoError(t, err)
	require.Len(t, ress, 1)
	require.Equal(t, []bool{true}, ress[0].ReserveSuccess)
	require.Equal(t, int64(4), ress[0].Generation)
	require.Equal(t, int64(4), c.Generation)
	require.Zero(t, c.WakeUpTo)
	require.False(t, c.WakeAll)
	require.Zero(t, c.WakeStage)
}

func TestUpdateFnFailedReserveDoesNotIncrementGeneration(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(1)
	c.Generation = 3
	c.Slots = []*fcpb.ConcurrencyState_Slot{{SlotId: "existing", Committed: true}}

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{{
		req: &fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"new"}},
	}}})
	require.NoError(t, err)
	require.Equal(t, []bool{false}, ress[0].ReserveSuccess)
	require.Equal(t, int64(3), ress[0].Generation)
	require.Equal(t, int64(3), c.Generation)
}

func TestUpdateFnIgnoresStaleConfig(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(2)
	c.ConfigVersion = 2

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{{
		req: &fcpb.ConcurrencyServiceBatchRequest{
			ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 0},
			ConfigUpdateVersion: 1,
			ReserveSlots:        []string{"first", "second"},
		},
	}}})
	require.NoError(t, err)
	require.Equal(t, []bool{true, true}, ress[0].ReserveSuccess)
	require.Equal(t, int64(1), ress[0].Generation)
	require.Equal(t, int32(2), c.Config.ConcurrentTasks)
	require.Equal(t, int64(2), c.ConfigVersion)
}

func TestUpdateFnPreservesPerRequestResults(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(4)
	c.Slots = []*fcpb.ConcurrencyState_Slot{
		{SlotId: "first", Expires: timestamppb.New(now.Add(time.Minute))},
		{SlotId: "second", Expires: timestamppb.New(now.Add(time.Minute))},
	}

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			CommitSlots:  []string{"first", "missing"},
			ReserveSlots: []string{"third"},
		}},
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			CommitSlots:  []string{"second"},
			ReserveSlots: []string{"fourth", "fifth"},
		}},
	}})
	require.NoError(t, err)
	require.Len(t, ress, 2)
	require.Equal(t, []bool{true, false}, ress[0].CommitSuccess)
	require.Equal(t, []bool{true}, ress[0].ReserveSuccess)
	require.Equal(t, []bool{true}, ress[1].CommitSuccess)
	require.Equal(t, []bool{true, false}, ress[1].ReserveSuccess)
	require.Equal(t, int64(1), ress[0].Generation)
	require.Equal(t, int64(1), ress[1].Generation)
}

func TestUpdateFnRecordsReserveOwnersByIndex(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(5)
	ownerA := workflowEventOwner("wf-a", "run-a", 1)
	ownerB := workflowEventOwner("wf-b", "run-b", 2)
	ownerC := workflowEventOwner("wf-c", "run-c", 3)

	_, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			ReserveSlots:      []string{"a", "b"},
			ReserveSlotOwners: []*taskqueuespb.SlotOwner{ownerA, ownerB},
		}},
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			// owners list shorter than slots: "d" gets no owner
			ReserveSlots:      []string{"c", "d"},
			ReserveSlotOwners: []*taskqueuespb.SlotOwner{ownerC},
		}},
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			ReserveSlots: []string{"e"},
		}},
	}})
	require.NoError(t, err)

	owners := map[string]*taskqueuespb.SlotOwner{}
	for _, slot := range c.GetSlots() {
		owners[slot.GetSlotId()] = slot.GetOwner()
	}
	require.Len(t, owners, 5)
	protorequire.ProtoEqual(t, ownerA, owners["a"])
	protorequire.ProtoEqual(t, ownerB, owners["b"])
	protorequire.ProtoEqual(t, ownerC, owners["c"])
	require.Nil(t, owners["d"])
	require.Nil(t, owners["e"])
}

func TestUpdateFnIgnoresEmptyOwnerPadding(t *testing.T) {
	c := newTestComponent(2)
	_, err := testUpdateFn(c, newTestMutableContext(time.Now().UTC()), chasmReq{items: []batchReq{
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			ReserveSlots:      []string{"a"},
			ReserveSlotOwners: []*taskqueuespb.SlotOwner{{}},
		}},
	}})
	require.NoError(t, err)
	require.Nil(t, c.GetSlots()[0].GetOwner())
}

func TestUpdateFnCancelAndReleaseFreeCapacityBeforeReserve(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(2)
	c.Slots = []*fcpb.ConcurrencyState_Slot{
		{SlotId: "committed", Committed: true},
		{SlotId: "reserved", Expires: timestamppb.New(now.Add(time.Minute))},
	}

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			ReleaseSlots: []string{"committed"},
			ReserveSlots: []string{"first"},
		}},
		{req: &fcpb.ConcurrencyServiceBatchRequest{
			CancelReservationSlots: []string{"reserved"},
			ReserveSlots:           []string{"second"},
		}},
	}})
	require.NoError(t, err)
	require.Equal(t, []bool{true}, ress[0].ReserveSuccess)
	require.Equal(t, []bool{true}, ress[1].ReserveSuccess)
	require.Equal(t, int64(0), c.Generation)
	require.Len(t, c.Slots, 2)
	require.ElementsMatch(t, []string{"first", "second"}, []string{c.Slots[0].SlotId, c.Slots[1].SlotId})
}

func TestUpdateFnExpireAndReserveIncrementsGeneration(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(1)
	c.Generation = 3
	c.Slots = []*fcpb.ConcurrencyState_Slot{{
		SlotId:  "expired",
		Expires: timestamppb.New(now.Add(-time.Second)),
	}}

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{{
		req: &fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"replacement"}},
	}}})
	require.NoError(t, err)
	require.Equal(t, []bool{true}, ress[0].ReserveSuccess)
	require.Equal(t, int64(4), ress[0].Generation)
	require.Equal(t, int64(4), c.Generation)
	require.Equal(t, "replacement", c.Slots[0].SlotId)
}

func TestUpdateFnAtomicReleaseAndReserveDoesNotIncrementGeneration(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(1)
	c.Generation = 3
	c.Slots = []*fcpb.ConcurrencyState_Slot{{SlotId: "old", Committed: true}}

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{
		{req: &fcpb.ConcurrencyServiceBatchRequest{ReleaseSlots: []string{"old"}}},
		{req: &fcpb.ConcurrencyServiceBatchRequest{ReserveSlots: []string{"new"}}},
	}})
	require.NoError(t, err)
	require.Len(t, ress, 2)
	require.Equal(t, []bool{true}, ress[1].ReserveSuccess)
	require.Equal(t, int64(3), ress[0].Generation)
	require.Equal(t, int64(3), ress[1].Generation)
	require.Equal(t, int64(3), c.Generation)
	require.Equal(t, "new", c.Slots[0].SlotId)
}

func TestUpdateFnConfigDecreaseIncrementsGeneration(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(2)
	c.ConfigVersion = 1
	c.Generation = 3
	c.WakeAll = true
	c.Slots = []*fcpb.ConcurrencyState_Slot{{SlotId: "existing", Committed: true}}

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{items: []batchReq{{
		req: &fcpb.ConcurrencyServiceBatchRequest{
			ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1},
			ConfigUpdateVersion: 2,
		},
	}}})
	require.NoError(t, err)
	require.Equal(t, int64(4), ress[0].Generation)
	require.Equal(t, int64(4), c.Generation)
	require.False(t, c.WakeAll)
}

func TestUpdateFnConfigDecreaseDoesNotEvictSlots(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(3)
	c.ConfigVersion = 1
	c.Generation = 1
	c.Slots = []*fcpb.ConcurrencyState_Slot{
		{SlotId: "first", Committed: true},
		{SlotId: "second", Committed: true},
		{SlotId: "third", Committed: true},
	}
	getWakeLevel := func(int32) (int64, bool) { return 0, true }

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{
		items: []batchReq{{req: &fcpb.ConcurrencyServiceBatchRequest{
			ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1},
			ConfigUpdateVersion: 2,
		}}},
		getWakeLevel: getWakeLevel,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), ress[0].Generation)
	require.Len(t, c.Slots, 3)
	require.Zero(t, c.availableSlots())

	for _, slotID := range []string{"first", "second"} {
		_, err = testUpdateFn(c, newTestMutableContext(now), chasmReq{
			items:        []batchReq{{req: &fcpb.ConcurrencyServiceBatchRequest{ReleaseSlots: []string{slotID}}}},
			getWakeLevel: getWakeLevel,
		})
		require.NoError(t, err)
		require.Zero(t, c.availableSlots())
	}

	_, err = testUpdateFn(c, newTestMutableContext(now), chasmReq{
		items:        []batchReq{{req: &fcpb.ConcurrencyServiceBatchRequest{ReleaseSlots: []string{"third"}}}},
		getWakeLevel: getWakeLevel,
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), c.availableSlots())
	require.Empty(t, c.Slots)
	require.True(t, c.WakeAll)
}

func TestUpdateFnConfigIncreaseWakesWaiters(t *testing.T) {
	now := time.Now().UTC()
	c := newTestComponent(1)
	c.ConfigVersion = 1
	c.Generation = 1
	c.Slots = []*fcpb.ConcurrencyState_Slot{{SlotId: "existing", Committed: true}}
	var wantTokens int32

	ress, err := testUpdateFn(c, newTestMutableContext(now), chasmReq{
		items: []batchReq{{req: &fcpb.ConcurrencyServiceBatchRequest{
			ConfigUpdate:        &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 3},
			ConfigUpdateVersion: 2,
		}}},
		getWakeLevel: func(tokens int32) (int64, bool) {
			wantTokens = tokens
			return 0, true
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), ress[0].Generation)
	require.Equal(t, int32(3), c.Config.ConcurrentTasks)
	require.Equal(t, int64(2), c.ConfigVersion)
	require.Equal(t, int32(2), wantTokens)
	require.True(t, c.WakeAll)
}

func TestUpdateFnAvailabilityIncreaseStartsWake(t *testing.T) {
	now := time.Now().UTC()
	cctx := newTestMutableContext(now)
	c := newTestComponent(1)
	c.Generation = 3
	c.Slots = []*fcpb.ConcurrencyState_Slot{{SlotId: "existing", Committed: true}}
	wantTokens := int32(0)

	ress, err := testUpdateFn(c, cctx, chasmReq{
		items: []batchReq{{req: &fcpb.ConcurrencyServiceBatchRequest{ReleaseSlots: []string{"existing"}}}},
		getWakeLevel: func(tokens int32) (int64, bool) {
			wantTokens = tokens
			return 100, false
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), ress[0].Generation)
	require.Equal(t, int32(1), wantTokens)
	require.Equal(t, int64(100), c.WakeUpTo)
	require.False(t, c.WakeAll)
	require.Len(t, cctx.Tasks, 1)
	require.Equal(t, now.Add(defaultStagedWakeOptions.Interval), cctx.Tasks[0].Attributes.ScheduledTime)
	require.IsType(t, &stagedWake{}, cctx.Tasks[0].Payload)
}

func TestUpdateFnNoAvailabilityIncreaseDoesNotRestartWake(t *testing.T) {
	now := time.Now().UTC()
	cctx := newTestMutableContext(now)
	c := newTestComponent(2)
	c.Generation = 3
	c.WakeUpTo = 100
	c.Slots = []*fcpb.ConcurrencyState_Slot{{SlotId: "existing", Committed: true}}

	ress, err := testUpdateFn(c, cctx, chasmReq{
		items: []batchReq{{req: &fcpb.ConcurrencyServiceBatchRequest{ReleaseSlots: []string{"missing"}}}},
		getWakeLevel: func(int32) (int64, bool) {
			t.Fatal("getWakeLevel called without an availability increase")
			return 0, false
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), ress[0].Generation)
	require.Equal(t, int64(100), c.WakeUpTo)
	require.Empty(t, cctx.Tasks)
}

func TestUpdateFnExpirationStartsWake(t *testing.T) {
	now := time.Now().UTC()
	cctx := newTestMutableContext(now)
	c := newTestComponent(2)
	c.Generation = 3
	c.Slots = []*fcpb.ConcurrencyState_Slot{
		{
			SlotId:  "expired",
			Expires: timestamppb.New(now.Add(-time.Second)),
		},
		{
			SlotId:  "active",
			Expires: timestamppb.New(now.Add(time.Minute)),
		},
	}
	wantTokens := int32(0)

	ress, err := testUpdateFn(c, cctx, chasmReq{
		items: []batchReq{{req: &fcpb.ConcurrencyServiceBatchRequest{CommitSlots: []string{"active"}}}},
		getWakeLevel: func(tokens int32) (int64, bool) {
			wantTokens = tokens
			return 0, true
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), ress[0].Generation)
	require.Equal(t, []bool{true}, ress[0].CommitSuccess)
	require.Equal(t, int32(1), wantTokens)
	require.Len(t, c.Slots, 1)
	require.True(t, c.Slots[0].Committed)
	require.True(t, c.WakeAll)
	require.Empty(t, cctx.Tasks)
}
