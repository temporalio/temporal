package fc

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/streambatcher"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/grpc"
)

const (
	testNsID   = namespace.ID("nsid")
	testConKey = "conkey"
)

type testClient struct {
	fcpb.ConcurrencyServiceClient
	batch func(context.Context, *fcpb.ConcurrencyServiceBatchRequest) (*fcpb.ConcurrencyServiceBatchResponse, error)
	wait  func(context.Context, *fcpb.ConcurrencyServiceWaitRequest) (*fcpb.ConcurrencyServiceWaitResponse, error)
}

func (c *testClient) Batch(ctx context.Context, req *fcpb.ConcurrencyServiceBatchRequest, _ ...grpc.CallOption) (*fcpb.ConcurrencyServiceBatchResponse, error) {
	return c.batch(ctx, req)
}

func (c *testClient) Wait(ctx context.Context, req *fcpb.ConcurrencyServiceWaitRequest, _ ...grpc.CallOption) (*fcpb.ConcurrencyServiceWaitResponse, error) {
	return c.wait(ctx, req)
}

func TestOptimisticConcurrencyReserveAllowed(t *testing.T) {
	t.Parallel()
	testOptimisticConcurrencyReserve(t, true)
}

func TestOptimisticConcurrencyReserveBlocked(t *testing.T) {
	t.Parallel()
	testOptimisticConcurrencyReserve(t, false)
}

func testOptimisticConcurrencyReserve(t *testing.T, allow bool) {
	t.Helper()
	const generation = 7
	var batches []*fcpb.ConcurrencyServiceBatchRequest
	client := &testClient{batch: func(_ context.Context, req *fcpb.ConcurrencyServiceBatchRequest) (*fcpb.ConcurrencyServiceBatchResponse, error) {
		batches = append(batches, req)
		if len(req.ReserveSlots) > 0 {
			return &fcpb.ConcurrencyServiceBatchResponse{RunId: "run-1", Generation: generation, ReserveSuccess: []bool{allow}}, nil
		}
		return &fcpb.ConcurrencyServiceBatchResponse{RunId: "run-1", Generation: generation, AvailableSlotsHint: 2, CommitSuccess: []bool{true}}, nil
	}}
	r := NewReadiness(clock.NewRealTimeSource(), client, NewReadinessConfig(dynamicconfig.NewNoopCollection()))
	t.Cleanup(r.Stop)
	task := newConcurrencyTestTask()
	owner := &taskqueuespb.SlotOwner{Owner: &taskqueuespb.SlotOwner_WorkflowEvent{
		WorkflowEvent: &taskqueuespb.SlotOwner_WorkflowEventOwner{WorkflowId: "wf", RunId: "run", ScheduledEventId: 5},
	}}
	task.owner = owner
	tx := r.NewTx(testNsID, task, nil)
	defer tx.Close()
	require.EqualValues(t, 1, getTokens(r))
	require.NoError(t, tx.Check())
	require.Empty(t, batches)

	err := tx.Reserve(t.Context())
	require.Len(t, batches, 1)
	require.Len(t, batches[0].GetReserveSlotOwners(), 1)
	protorequire.ProtoEqual(t, owner, batches[0].GetReserveSlotOwners()[0])
	require.Zero(t, getTokens(r))
	lim := r.getConcurrencyLimiter(testNsID, testConKey)
	defer lim.unpin()
	require.EqualValues(t, generation, lim.generation)
	if !allow {
		require.ErrorAs(t, err, new(*serviceerrors.FlowControlBlocked))
		return
	}
	require.NoError(t, err)
	require.Len(t, batches[0].ReserveSlots, 1)
	slotID := batches[0].ReserveSlots[0]
	require.NotEmpty(t, slotID)
	refs := tx.LimiterRefs()
	require.Len(t, refs, 1)
	protorequire.ProtoEqual(t, &taskqueuespb.LimiterRef{
		LimiterType: enumsspb.LIMITER_TYPE_CONCURRENCY, Key: testConKey, SlotId: slotID, RunId: "run-1",
	}, refs[0])
	require.NoError(t, tx.Commit(t.Context()))
	require.Len(t, batches, 2)
	require.Equal(t, []string{slotID}, batches[1].CommitSlots)
	require.EqualValues(t, 2, getTokens(r))
}

func TestConcurrencyBatchedReserveAppliesHintOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const idleTime = time.Millisecond
		var allowedSlot string
		requests := make(chan *fcpb.ConcurrencyServiceBatchRequest, 2)
		client := &testClient{batch: func(_ context.Context, req *fcpb.ConcurrencyServiceBatchRequest) (*fcpb.ConcurrencyServiceBatchResponse, error) {
			requests <- req
			res := &fcpb.ConcurrencyServiceBatchResponse{RunId: "run-1", Generation: 2}
			for _, slot := range req.GetReserveSlots() {
				res.ReserveSuccess = append(res.ReserveSuccess, slot == allowedSlot)
			}
			return res, nil
		}}
		cfg := NewReadinessConfig(dynamicconfig.NewNoopCollection())
		cfg.clientBatcherOptions = func() streambatcher.BatcherOptions {
			return streambatcher.BatcherOptions{MaxItems: 2, MinDelay: time.Second, MaxDelay: time.Second, IdleTime: idleTime}
		}
		r := NewReadiness(clock.NewRealTimeSource(), client, cfg)
		defer r.Stop()
		defer func() {
			// Let the batcher exit before leaving the synctest bubble.
			synctest.Wait()
			await.Rcv(t, time.After(idleTime))
		}()
		setTokens(r, 1, 2)
		lim := r.getConcurrencyLimiter(testNsID, testConKey)
		checkSequence := lim.tokensSeq

		allowed := r.NewTx(testNsID, newConcurrencyTestTask(), nil)
		blocked := r.NewTx(testNsID, newConcurrencyTestTask(), nil)
		defer allowed.Close()
		defer blocked.Close()
		require.NoError(t, allowed.Check())
		require.NoError(t, blocked.Check())
		allowedSlot = allowed.LimiterRefs()[0].GetSlotId()
		blockedSlot := blocked.LimiterRefs()[0].GetSlotId()

		result := make(chan error, 1)
		go func() { result <- allowed.Reserve(t.Context()) }()
		blockedErr := blocked.Reserve(t.Context())
		require.NoError(t, await.Rcv(t, result))
		require.ErrorAs(t, blockedErr, new(*serviceerrors.FlowControlBlocked))
		require.Len(t, requests, 1)
		req := await.Rcv(t, requests)
		require.ElementsMatch(t, []string{allowedSlot, blockedSlot}, req.GetReserveSlots())
		require.EqualValues(t, 2, lim.generation)
		require.Equal(t, checkSequence+1, lim.tokensSeq)
		require.Zero(t, getTokens(r), "rejected Reserve must not refund a token superseded by the batch hint")
	})
}

func TestConcurrencyRollbackRefundsCheckToken(t *testing.T) {
	t.Parallel()
	r, tx := checkedConcurrencyTx(t)
	tx.Rollback(t.Context())
	require.EqualValues(t, 1, getTokens(r))
}

func TestConcurrencyRollbackPreservesReplacementTokens(t *testing.T) {
	t.Parallel()
	r, tx := checkedConcurrencyTx(t)
	lim := r.getConcurrencyLimiter(testNsID, testConKey)
	defer lim.unpin()
	lim.reportSlotsHint(1, 3, "run-1", notifySync)
	tx.Rollback(t.Context())
	require.EqualValues(t, 3, getTokens(r))
}

func TestConcurrencyIgnoresOlderGenerationHint(t *testing.T) {
	t.Parallel()
	r, tx := checkedConcurrencyTx(t)
	lim := r.getConcurrencyLimiter(testNsID, testConKey)
	defer lim.unpin()
	lim.reportSlotsHint(0, 3, "run-1", notifySync)
	require.Zero(t, getTokens(r))
	tx.Rollback(t.Context())
	require.EqualValues(t, 1, getTokens(r))
}

func checkedConcurrencyTx(t *testing.T) (*Readiness, *Tx) {
	t.Helper()
	r := NewReadiness(clock.NewRealTimeSource(), nil, NewReadinessConfig(dynamicconfig.NewNoopCollection()))
	t.Cleanup(r.Stop)
	setTokens(r, 1, 1)
	tx := r.NewTx(testNsID, newConcurrencyTestTask(), nil)
	require.NoError(t, tx.Check())
	require.Zero(t, getTokens(r))
	return r, tx
}

func TestConcurrencyRollbackCancelsReservationAfterCallerCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const timeout = 5 * time.Second
		type cancelCall struct {
			req         *fcpb.ConcurrencyServiceBatchRequest
			contextErr  error
			deadline    time.Time
			hasDeadline bool
		}
		cancels := make(chan cancelCall, 1)
		var reservedSlot string
		client := &testClient{batch: func(ctx context.Context, req *fcpb.ConcurrencyServiceBatchRequest) (*fcpb.ConcurrencyServiceBatchResponse, error) {
			if len(req.ReserveSlots) == 1 {
				reservedSlot = req.ReserveSlots[0]
				return &fcpb.ConcurrencyServiceBatchResponse{RunId: "run-1", Generation: 1, ReserveSuccess: []bool{true}}, nil
			}
			deadline, ok := ctx.Deadline()
			cancels <- cancelCall{req: req, contextErr: ctx.Err(), deadline: deadline, hasDeadline: ok}
			return &fcpb.ConcurrencyServiceBatchResponse{RunId: "run-1", Generation: 1, AvailableSlotsHint: 1}, nil
		}}
		cfg := NewReadinessConfig(dynamicconfig.NewNoopCollection())
		cfg.cancelReservationTimeout = func() time.Duration { return timeout }
		r := NewReadiness(clock.NewRealTimeSource(), client, cfg)
		defer r.Stop()
		defer func() {
			// Let the batcher exit before leaving the synctest bubble.
			synctest.Wait()
			await.Rcv(t, time.After(cfg.clientBatcherOptions().IdleTime))
		}()
		tx := r.NewTx(testNsID, newConcurrencyTestTask(), nil)
		defer tx.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		require.NoError(t, tx.Check())
		require.NoError(t, tx.Reserve(ctx))
		require.NotEmpty(t, reservedSlot)
		refs := tx.LimiterRefs()
		require.Len(t, refs, 1)
		require.Equal(t, reservedSlot, refs[0].SlotId)
		cancel()
		deadline := time.Now().Add(timeout)
		tx.Rollback(ctx)

		call := await.Rcv(t, cancels)
		protorequire.ProtoEqual(t, &fcpb.ConcurrencyServiceBatchRequest{
			NamespaceId: testNsID.String(), Key: testConKey, RunId: "run-1", CancelReservationSlots: []string{reservedSlot},
		}, call.req)
		require.NoError(t, call.contextErr)
		require.True(t, call.hasDeadline)
		require.Equal(t, deadline, call.deadline)
		synctest.Wait()
		require.EqualValues(t, 1, getTokens(r))
	})
}

func TestSkipCheck_DoesNotConsumeOrReturnTokens(t *testing.T) {
	r := NewReadiness(clock.NewRealTimeSource(), nil, NewReadinessConfig(dynamicconfig.NewNoopCollection()))
	t.Cleanup(r.Stop)
	setTokens(r, 1, 5)

	tx := r.NewTx(testNsID, newConcurrencyTestTask(), &testCallback{})
	require.NoError(t, tx.SkipCheck())
	require.Equal(t, int32(5), getTokens(r))

	tx.Rollback(context.Background())
	require.Equal(t, int32(5), getTokens(r))
}

func newConcurrencyTestTask() *testTask {
	return &testTask{limiters: []Limiter{{
		Type:   enumsspb.LIMITER_TYPE_CONCURRENCY,
		Key:    testConKey,
		Source: LimiterSourceConfig,
	}}}
}

func setTokens(r *Readiness, gen int64, tokens int32) {
	cs := r.getConcurrencyLimiter(testNsID, testConKey)
	defer cs.unpin()
	cs.reportWaitResponse(gen, tokens, "", notifySync)
}

func getTokens(r *Readiness) int32 {
	rs := r.getShard(testNsID)
	rs.lock.Lock()
	defer rs.lock.Unlock()
	return rs.concurrencyLimiters[testNsID.String()+testConKey].tokens
}

func TestConcurrencyRunIDCaching(t *testing.T) {
	t.Parallel()
	var gotRunIDs []string
	client := &testClient{batch: func(_ context.Context, req *fcpb.ConcurrencyServiceBatchRequest) (*fcpb.ConcurrencyServiceBatchResponse, error) {
		gotRunIDs = append(gotRunIDs, req.RunId)
		res := &fcpb.ConcurrencyServiceBatchResponse{RunId: "run-1", AvailableSlotsHint: 10}
		if len(req.ReserveSlots) > 0 {
			res.ReserveSuccess = []bool{true}
		}
		if len(req.CommitSlots) > 0 {
			res.CommitSuccess = []bool{true}
		}
		return res, nil
	}}
	r := newHintTestReadiness(t, client)
	task := &testTask{limiters: []Limiter{{
		Type: enumsspb.LIMITER_TYPE_CONCURRENCY, Source: LimiterSourceConfig, Key: "key",
	}}}
	tx := r.NewTx(namespace.ID("ns"), task, &testCallback{})
	require.NoError(t, tx.Check())
	require.NoError(t, tx.Reserve(context.Background()))
	// learned the run id from the reserve response: pass it to history and on later calls
	refs := tx.LimiterRefs()
	require.Len(t, refs, 1)
	require.Equal(t, "run-1", refs[0].RunId)
	require.NoError(t, tx.Commit(context.Background()))
	tx.Close()
	require.Equal(t, []string{"", "run-1"}, gotRunIDs)
}
