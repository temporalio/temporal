package xdc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/syncreplication"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Replicated signals (phase 2, decisions SIG-1..SIG-5). Each test enables
// history.enableSyncReplicationSignals on both clusters (the suite default keeps it off, so the
// phase-1 tests are unchanged).

type syncSignalResult struct {
	status string
	err    error
}

func (s *SyncReplicationTestSuite) enableSignals() func() {
	a := s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.EnableSyncReplicationSignals, true)
	b := s.clusters[1].OverrideDynamicConfig(s.T(), dynamicconfig.EnableSyncReplicationSignals, true)
	return func() { a(); b() }
}

func (s *SyncReplicationTestSuite) syncSignal(ctx context.Context, clusterIdx int, ns, workflowID, requestID, name, onUnavailable string, timeoutMs int64) syncSignalResult {
	var md metadata.MD
	_, err := s.clusters[clusterIdx].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace:         ns,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: workflowID},
		SignalName:        name,
		RequestId:         requestID,
		Identity:          "sync-replication-test",
		Header:            syncHeader(onUnavailable, timeoutMs),
	}, grpc.Header(&md))
	r := syncSignalResult{err: err}
	if v := md.Get(commonsr.ResponseStatusHeader); len(v) > 0 {
		r.status = v[0]
	}
	return r
}

// idleSyncWorkflow sync-starts a workflow and completes its first workflow task without commands:
// the run is open with no workflow task pending or in flight.
func (s *SyncReplicationTestSuite) idleSyncWorkflow(ctx context.Context, ns string, tq *taskqueuepb.TaskQueue, prefix string) (string, string) {
	wfID := prefix + uuid.NewString()
	r := s.syncStart(ctx, 0, ns, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)})
	return wfID, r.runID
}

// signalCountOn reads the run's signal count from a cluster's own database copy (no forwarding).
func (s *SyncReplicationTestSuite) signalCountOn(ctx context.Context, clusterIdx int, ns, workflowID, runID string) int64 {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		var nf *serviceerror.NotFound
		s.Require().True(errors.As(err, &nf), "describe mutable state: %v", err)
		return -1
	}
	return resp.GetDatabaseMutableState().GetExecutionInfo().GetSignalCount()
}

func (s *SyncReplicationTestSuite) cancelRequestedOn(ctx context.Context, clusterIdx int, ns, workflowID, runID string) bool {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		return false
	}
	return resp.GetDatabaseMutableState().GetExecutionInfo().GetCancelRequested()
}

func countSignalsWithRequestID(history []*historypb.HistoryEvent, requestID string) int {
	n := 0
	for _, e := range history {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED &&
			e.GetWorkflowExecutionSignaledEventAttributes().GetRequestId() == requestID {
			n++
		}
	}
	return n
}

func taskHasSignal(task *workflowservice.PollWorkflowTaskQueueResponse, name string) bool {
	return hasSignalNamed(task.GetHistory().GetEvents(), name)
}

// CONFIRMED only when the passive has the signal (stream blocked: only the barrier pull can deliver
// it), and the workflow task that delivers the signal is held while it is unconfirmed (SIG-2).
func (s *SyncReplicationTestSuite) TestSignal_ConfirmedOnlyWhenOnPassive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-")
	s.blockReplicationForWorkflow(1, wfID)

	r := s.syncSignal(ctx, 0, ns.Name, wfID, uuid.NewString(), "s1", "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	s.EqualValues(1, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "a CONFIRMED signal is on the passive")
	t1 := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.True(taskHasSignal(t1, "s1"))
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: t1})

	// Passive down: the signal is committed but unconfirmed (FAIL → ReplicationUnconfirmed) and the
	// workflow task that would deliver it is held; it is released (by its own retrier) once the
	// passive is back.
	up := s.passiveDown(1, ns.ID, false)
	r = s.syncSignal(ctx, 0, ns.Name, wfID, uuid.NewString(), "s2", "fail", 500)
	s.True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	s.EqualValues(2, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "committed on the active")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 6*time.Second), "the delivering workflow task is held while unconfirmed")
	up()
	t2 := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.True(taskHasSignal(t2, "s2"))
	s.EqualValues(2, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "released only after the passive has it")
}

// SIG-1 option (a): a signal that arrives while a workflow task is in flight is buffered; the reply
// waits for the task to finish (flush), then confirms. A too-short timeout gives
// ReplicationUnconfirmed, and the retry (same request id) dedupes and confirms — exactly one signal.
func (s *SyncReplicationTestSuite) TestSignal_DuringInFlightWorkflowTask() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-sig-inflight-" + uuid.NewString()
	start := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(start.err)
	inFlight := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second) // started, not completed
	s.blockReplicationForWorkflow(1, wfID)

	// Wait policy, long timeout: the reply waits for the flush.
	done := make(chan syncSignalResult, 1)
	go func() { done <- s.syncSignal(ctx, 0, ns.Name, wfID, uuid.NewString(), "buffered", "fail", 30_000) }()
	await.Require(ctx, s.T(), func(t *await.T) {
		require.True(t, s.hasBufferedEventType(ctx, 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: start.runID},
			enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED), "signal is buffered behind the in-flight task")
	}, await.Options(await.Timeout(20*time.Second), await.PollFixed(200*time.Millisecond)))
	select {
	case r := <-done:
		s.FailNow("replied while the signal was still buffered", "%+v", r)
	case <-time.After(3 * time.Second):
	}
	s.EqualValues(0, s.signalCountOn(ctx, 1, ns.Name, wfID, start.runID), "buffered events cannot replicate")
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: inFlight})
	r := <-done
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	s.EqualValues(1, s.signalCountOn(ctx, 1, ns.Name, wfID, start.runID))
	next := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.True(taskHasSignal(next, "buffered"))

	// Short timeout while in flight: unconfirmed; retry with the same request id after the flush.
	reqID := uuid.NewString()
	r = s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "short", "fail", 1000)
	s.True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: next})
	r = s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "short", "fail", 10_000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	last := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.Equal(1, countSignalsWithRequestID(s.getWorkflowHistory(ctx, s.T(), 0, ns.Name,
		&commonpb.WorkflowExecution{WorkflowId: wfID, RunId: start.runID}), reqID), "retry dedupes: exactly one signal")
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: last})
}

// SIG-1 option (d), policy "reject": a replicated signal is refused before commit (retryable
// ReplicationBusy) while a workflow task is in flight; nothing is committed.
func (s *SyncReplicationTestSuite) TestSignal_InFlightRejectPolicy() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationSignalInFlightPolicy, syncreplication.SignalInFlightReject)()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-sig-reject-" + uuid.NewString()
	start := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(start.err)
	inFlight := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "busy", "fail", 5000)
	var re *serviceerror.ResourceExhausted
	s.Require().True(errors.As(r.err, &re), "want ResourceExhausted, got %v", r.err)
	s.Contains(re.Message, syncreplication.BusyPrefix)
	s.EqualValues(0, s.signalCountOn(ctx, 0, ns.Name, wfID, start.runID), "rejected before commit")

	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: inFlight})
	r = s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "busy", "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
}

// Chatty signals: many concurrent replicated signals while a worker keeps completing workflow tasks
// (so tasks are constantly in flight). Every signal must be confirmed (no livelock) and present
// exactly once on both clusters.
func (s *SyncReplicationTestSuite) TestSignal_ChattyNoLivelock() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-chatty-")

	workerCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	go func() {
		for workerCtx.Err() == nil {
			if t := s.pollWFT(workerCtx, 0, ns.Name, tq, 2*time.Second); t != nil {
				time.Sleep(100 * time.Millisecond) //nolint:forbidigo // keep the task in flight so signals buffer
				_, _ = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(workerCtx, &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken: t.TaskToken, Identity: "sync-replication-test",
				})
			}
		}
	}()

	const senders, perSender = 6, 8
	var wg sync.WaitGroup
	results := make(chan error, senders*perSender)
	started := time.Now()
	for i := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range perSender {
				time.Sleep(time.Duration((i*7+j*13)%60) * time.Millisecond) //nolint:forbidigo // spread sends across workflow tasks
				reqID := fmt.Sprintf("chatty-%d-%d-%s", i, j, uuid.NewString())
				var r syncSignalResult
				for attempt := 0; attempt < 20; attempt++ { // client retry with the SAME request id
					r = s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "chatty", "fail", 5000)
					if r.err == nil || !commonsr.IsUnconfirmedError(r.err) {
						break
					}
				}
				if r.err == nil && r.status != commonsr.StatusConfirmed {
					r.err = fmt.Errorf("status %q", r.status)
				}
				results <- r.err
			}
		}()
	}
	wg.Wait()
	close(results)
	for err := range results {
		s.NoError(err)
	}
	s.T().Logf("%d replicated signals confirmed in %v", senders*perSender, time.Since(started))
	s.EqualValues(senders*perSender, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "every confirmed signal is on the passive")
	s.EqualValues(senders*perSender, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "exactly once on the active")
}

// Ack lost: the passive applied the signal but the confirmation was lost. The retry (same request
// id) dedupes and confirms; the signal exists exactly once.
func (s *SyncReplicationTestSuite) TestSignal_AckLostRetryDedupes() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-acklost-")
	s.blockReplicationForWorkflow(1, wfID)

	up := s.passiveDown(1, ns.ID, true) // apply, then lose the reply
	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "acklost", "fail", 500)
	s.True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	s.EqualValues(1, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "the passive applied it")
	up()
	r = s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "acklost", "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	s.EqualValues(1, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "dedupe: exactly once")
}

// Forced failover after a CONFIRMED signal: the new active has it, delivers it, a client retry on
// the new active dedupes, and after the old active rejoins the signal still exists exactly once.
func (s *SyncReplicationTestSuite) TestSignal_ForcedFailoverAfterConfirmed() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-failover-")
	blocked := s.blockReplicationForWorkflow(1, wfID)

	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "confirmed", "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)

	s.failoverToNewActiveCluster(ctx, ns.Name) // B never got anything for this workflow via the stream
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.Equal(runID, task.GetWorkflowExecution().GetRunId())
	s.True(taskHasSignal(task, "confirmed"), "the confirmed signal is delivered on the new active")
	retry := s.syncSignal(ctx, 1, ns.Name, wfID, reqID, "confirmed", "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status, "retry on the new active dedupes")
	_, err := s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: task.TaskToken, Identity: "sync-replication-test",
	})
	s.Require().NoError(err)

	drainBlocked(blocked)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, 1, countSignalsWithRequestID(s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, exec), reqID))
		require.Equal(t, 1, countSignalsWithRequestID(s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, exec), reqID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

// SIG-4: an UNCONFIRMED signal (S1: never reached the passive) is retried by the client on the new
// active after a forced failover; when the old active's losing branch is reapplied, the signal must
// not be delivered a second time (reapply dedupes by signal request id).
func (s *SyncReplicationTestSuite) TestSignal_UnconfirmedRetriedOnNewActiveNotDuplicatedByReapply() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-reapply-")
	blocked := s.blockReplicationForWorkflow(1, wfID)

	up := s.passiveDown(1, ns.ID, false)
	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "s1-signal", "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	s.EqualValues(0, s.signalCountOn(ctx, 1, ns.Name, wfID, runID))

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	retry := s.syncSignal(ctx, 1, ns.Name, wfID, reqID, "s1-signal", "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status)

	drainBlocked(blocked)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	// Let conflict resolution / reapply run, then check both copies.
	time.Sleep(10 * time.Second) //nolint:forbidigo // reapply is asynchronous; a duplicate would appear in this window
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, 1, countSignalsWithRequestID(s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, exec), reqID),
			"exactly one delivery on the new active")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

// SIG-5: degraded passive + FAIL rejects a replicated signal before commit; a retry whose request id
// is already recorded is not rejected (dedupe before degraded); ASYNC falls back.
func (s *SyncReplicationTestSuite) TestSignal_DegradedRejectsBeforeCommit() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-degraded-")
	reqID := uuid.NewString()
	first := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "first", "fail", 5000)
	s.Require().NoError(first.err)

	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, uuid.NewString(), "rejected", "fail", 2000)
	s.True(commonsr.IsUnavailableError(r.err), "%v", r.err)
	s.EqualValues(1, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "rejected signal not committed")

	retry := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "first", "fail", 5000)
	s.Require().NoError(retry.err, "a retry of a recorded signal is never rejected")
	s.Equal(commonsr.StatusConfirmed, retry.status)

	async := s.syncSignal(ctx, 0, ns.Name, wfID, uuid.NewString(), "async", "async", 2000)
	s.Require().NoError(async.err)
	s.Equal(commonsr.StatusAsyncFallback, async.status)
}

// SignalWithStart that signals an existing run: the signal part is a replicated signal.
func (s *SyncReplicationTestSuite) TestSignal_SignalWithStartExistingRunConfirmed() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-sws-")
	s.blockReplicationForWorkflow(1, wfID)

	signaled := s.syncSignalWithStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(signaled.err)
	s.Equal(runID, signaled.runID)
	s.Equal(commonsr.StatusConfirmed, signaled.status)
	s.EqualValues(1, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "the signal part is on the passive")
}

// SignalExternalWorkflow with the replication header: the send is held until the passive has the
// sender's initiation; the target's signal is replicated; the sender sees the result afterwards.
func (s *SyncReplicationTestSuite) TestSignal_ExternalSignalReplicated() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	srcTQ, dstTQ := s.newTQ(), s.newTQ()
	dstID, dstRun := s.idleSyncWorkflow(ctx, ns.Name, dstTQ, "sync-sig-ext-dst-")
	srcID := "sync-sig-ext-src-" + uuid.NewString()
	src := s.syncStart(ctx, 0, ns.Name, srcID, uuid.NewString(), srcTQ, "fail", 5000)
	s.Require().NoError(src.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, srcTQ, 30*time.Second)

	s.blockReplicationForWorkflow(1, srcID)
	s.blockReplicationForWorkflow(1, dstID)
	up := s.passiveDown(1, ns.ID, false)
	cmd := signalExternalWorkflowCommand(dstID, "", "ext")
	cmd.GetSignalExternalWorkflowExecutionCommandAttributes().Header = syncHeader("fail", 5000)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{cmd}})
	time.Sleep(6 * time.Second) //nolint:forbidigo // observe that the send is held
	s.EqualValues(0, s.signalCountOn(ctx, 0, ns.Name, dstID, dstRun), "not sent before the initiation is confirmed")

	up()
	await.Require(ctx, s.T(), func(t *await.T) {
		require.EqualValues(t, 1, s.signalCountOn(ctx, 1, ns.Name, dstID, dstRun), "target's signal is on the passive")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	reaction := s.pollWFTEventually(ctx, 0, ns.Name, srcTQ, 2*time.Minute)
	var sawSignaled bool
	for _, e := range reaction.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED {
			sawSignaled = true
		}
	}
	s.True(sawSignaled, "the sender's released task carries the result")
	s.EqualValues(1, s.signalCountOn(ctx, 0, ns.Name, dstID, dstRun), "delivered exactly once")
}

// RequestCancelExternal from a sync-started run (SIG-3, implicit opt-in): held until the passive has
// the initiation, and the target's cancel request is replicated.
func (s *SyncReplicationTestSuite) TestSignal_CancelExternalReplicated() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	srcTQ, dstTQ := s.newTQ(), s.newTQ()
	dstID, dstRun := s.idleSyncWorkflow(ctx, ns.Name, dstTQ, "sync-cancel-ext-dst-")
	srcID := "sync-cancel-ext-src-" + uuid.NewString()
	src := s.syncStart(ctx, 0, ns.Name, srcID, uuid.NewString(), srcTQ, "fail", 5000)
	s.Require().NoError(src.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, srcTQ, 30*time.Second)

	s.blockReplicationForWorkflow(1, srcID)
	s.blockReplicationForWorkflow(1, dstID)
	up := s.passiveDown(1, ns.ID, false)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{cancelExternalWorkflowCommand(dstID, "")}})
	time.Sleep(6 * time.Second) //nolint:forbidigo // observe that the request is held
	s.False(s.cancelRequestedOn(ctx, 0, ns.Name, dstID, dstRun), "not sent before the initiation is confirmed")

	up()
	await.Require(ctx, s.T(), func(t *await.T) {
		require.True(t, s.cancelRequestedOn(ctx, 1, ns.Name, dstID, dstRun), "target's cancel request is on the passive")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	reaction := s.pollWFTEventually(ctx, 0, ns.Name, srcTQ, 2*time.Minute)
	var saw bool
	for _, e := range reaction.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED {
			saw = true
		}
	}
	s.True(saw, "the requester's released task carries the result")
}

// ---- TLA rule tagFlush: a buffered replicated signal keeps its barrier through every flush path, so
// the workflow task that consumes the flushed signal is held until the signal is confirmed.

// bufferSignalBehindInFlightWFT starts a sync workflow (WFT timeout wftTimeout), starts its first
// workflow task and, with the passive down, sends a replicated signal that is buffered behind it.
// It returns the in-flight task, the run, and a func restoring the passive.
func (s *SyncReplicationTestSuite) bufferSignalBehindInFlightWFT(ctx context.Context, ns bufferedEventsNamespace, tq *taskqueuepb.TaskQueue, wfID string, wftTimeout time.Duration) (*workflowservice.PollWorkflowTaskQueueResponse, string, string, func()) {
	resp, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(5 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(wftTimeout), Identity: "sync-replication-test", Header: syncHeader("fail", 5000),
	})
	s.Require().NoError(err)
	inFlight := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "flushed", "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	s.Require().True(s.hasBufferedEventType(ctx, 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: resp.GetRunId()},
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED), "signal is buffered behind the in-flight task")
	return inFlight, resp.GetRunId(), reqID, up
}

// After the flush, the consuming WFT must stay held while the passive is down, then be released
// with the signal once the passive is back, and the signal must then be confirmed (retry dedupes).
func (s *SyncReplicationTestSuite) requireFlushedSignalHeld(ctx context.Context, ns bufferedEventsNamespace, tq *taskqueuepb.TaskQueue, wfID, runID, reqID string, up func()) {
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 8*time.Second), "tagFlush: the WFT consuming the flushed, unconfirmed signal must be held")
	s.EqualValues(0, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "the passive does not have it yet")
	up()
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.True(taskHasSignal(task, "flushed"), "released task carries the signal")
	s.EqualValues(1, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "released only once the passive has it")
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "flushed", "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	s.Equal(1, countSignalsWithRequestID(task.GetHistory().GetEvents(), reqID), "exactly once")
}

func (s *SyncReplicationTestSuite) TestSignal_TagFlushOnWFTFailure() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-sig-flush-fail-" + uuid.NewString()
	inFlight, runID, reqID, up := s.bufferSignalBehindInFlightWFT(ctx, ns, tq, wfID, time.Minute)
	_, err := s.clusters[0].FrontendClient().RespondWorkflowTaskFailed(ctx, &workflowservice.RespondWorkflowTaskFailedRequest{
		TaskToken: inFlight.TaskToken, Cause: enumspb.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND, Identity: "sync-replication-test",
	})
	s.Require().NoError(err)
	s.requireFlushedSignalHeld(ctx, ns, tq, wfID, runID, reqID, up)
}

func (s *SyncReplicationTestSuite) TestSignal_TagFlushOnWFTTimeout() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-sig-flush-timeout-" + uuid.NewString()
	_, runID, reqID, up := s.bufferSignalBehindInFlightWFT(ctx, ns, tq, wfID, 2*time.Second)
	// Never respond: the in-flight task times out (start-to-close 2s) and the buffer is flushed.
	await.Require(ctx, s.T(), func(t *await.T) {
		require.False(t, s.hasBufferedEventType(ctx, 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID},
			enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED), "flushed by the timeout")
	}, await.Options(await.Timeout(30*time.Second), await.PollFixed(250*time.Millisecond)))
	s.requireFlushedSignalHeld(ctx, ns, tq, wfID, runID, reqID, up)
}

// Completion with ReturnNewWorkflowTask (every SDK sets it): the server must not hand the worker the
// next task inline (that would bypass the gate) while the flushed signal is unconfirmed.
func (s *SyncReplicationTestSuite) TestSignal_TagFlushOnCompletionNoInlineBypass() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-sig-flush-complete-" + uuid.NewString()
	inFlight, runID, reqID, up := s.bufferSignalBehindInFlightWFT(ctx, ns, tq, wfID, time.Minute)
	resp, err := s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: inFlight.TaskToken, Identity: "sync-replication-test", ReturnNewWorkflowTask: true,
	})
	s.Require().NoError(err)
	s.Nil(resp.GetWorkflowTask(), "tagFlush: no inline next task while the flushed signal is unconfirmed")
	s.requireFlushedSignalHeld(ctx, ns, tq, wfID, runID, reqID, up)
}

// ---- TLA rule tagReapply: a signal reapplied from a losing branch onto the active is a replicated
// signal: its consuming workflow task is held until the (new) passive confirms it.
func (s *SyncReplicationTestSuite) TestSignal_TagReapply() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-tagreapply-")
	blocked := s.blockReplicationForWorkflow(1, wfID)

	upB := s.passiveDown(1, ns.ID, false)
	reqID := uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "reapplied", "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	s.failoverToNewActiveCluster(ctx, ns.Name)
	upB()

	// The new passive (A) cannot confirm; the losing branch is then reapplied onto B.
	upA := s.passiveDown(0, ns.ID, false)
	drainBlocked(blocked)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, 1, countSignalsWithRequestID(s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, exec), reqID),
			"the losing branch's signal is reapplied onto the new active")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	// Two legitimate paths (it depends on whether B wrote at its own version before A's events arrived):
	// - A's branch DIVERGED and lost: the signal was REAPPLIED by B (new event at B's version) -> tagReapply:
	//   the consuming WFT is held until A confirms;
	// - B adopted A's branch directly (no divergence): the signal is A's own transition, present on B ->
	//   receiver-side release (author A), the consuming WFT may be dispatched.
	reapplied := false
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, exec) {
		if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil && a.GetRequestId() == reqID {
			reapplied = e.GetVersion() != s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, exec)[0].GetVersion()
		}
	}
	s.T().Logf("tagReapply path: reapplied=%t", reapplied)
	if reapplied {
		s.Nil(s.pollWFT(ctx, 1, ns.Name, tq, 8*time.Second), "tagReapply: the WFT consuming the reapplied, unconfirmed signal must be held")
	}
	upA()
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, 2*time.Minute)
	s.True(taskHasSignal(task, "reapplied"))
}

// SIG-4 on the CLOSED-winner (reset) path: unconfirmed replicated signal s1 and another signal ("other") on A;
// forced failover; the client's same-request-id retry of s1 is confirmed on B; B's run closes; A's losing
// branch is then reapplied through the reset path (the closed winner is reset to accept "other"). s1 must be
// delivered exactly once in the reset run.
//
// "other" is sent ASYNC (INV-SIG4-1): with pauseAdmit (SURF-W-PAUSEADMIT, default on) a second REPLICATED
// signal cannot be written while s1's consuming workflow task is held by the signal barrier (the passive is
// down, so the hold cannot lift): it waits uncommitted and is rejected with ReplicationBusy, NOT written. The
// test asserts exactly that, then puts "other" on A's losing branch as an async signal (no barrier, never paused).
func (s *SyncReplicationTestSuite) TestSignal_ClosedWinnerResetReapplyDedupesByRequestID() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.idleSyncWorkflow(ctx, ns.Name, tq, "sync-sig-closedreset-")
	blocked := s.blockReplicationForWorkflow(1, wfID)

	up := s.passiveDown(1, ns.ID, false)
	reqID, otherID := uuid.NewString(), uuid.NewString()
	r := s.syncSignal(ctx, 0, ns.Name, wfID, reqID, "s1-signal", "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	r = s.syncSignal(ctx, 0, ns.Name, wfID, otherID, "other", "fail", 500)
	s.Require().True(commonsr.IsBusyError(r.err), "pauseAdmit: a replicated signal behind a held WFT is ReplicationBusy, got %v", r.err)
	s.EqualValues(1, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "pauseAdmit: the busy signal was NOT written")
	_, err := s.clusters[0].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}, SignalName: "other",
		RequestId: otherID, Identity: "sync-replication-test", // async: no sync header
	})
	s.Require().NoError(err)
	s.EqualValues(2, s.signalCountOn(ctx, 0, ns.Name, wfID, runID), "the async signal is on A's (losing) branch")

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	retry := s.syncSignal(ctx, 1, ns.Name, wfID, reqID, "s1-signal", "fail", 5000)
	s.Require().NoError(retry.err)
	_, err = s.clusters[1].FrontendClient().TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}, Reason: "winner closes",
	})
	s.Require().NoError(err)

	drainBlocked(blocked)
	var resetRun string
	await.Require(ctx, s.T(), func(t *await.T) {
		resetRun = s.currentRun(ctx, 1, ns.Name, wfID)
		require.NotEqual(t, runID, resetRun, "the closed winner is reset to accept the losing branch's other signal")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	time.Sleep(5 * time.Second) //nolint:forbidigo // a duplicate would appear in this window
	h := s.getWorkflowHistory(ctx, s.T(), 1, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: resetRun})
	s.Equal(1, countSignalsWithRequestID(h, reqID), "s1 delivered exactly once in the reset run")
	s.Equal(1, countSignalsWithRequestID(h, otherID), "the other losing-branch signal is reapplied once")
}
