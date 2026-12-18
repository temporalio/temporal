package xdc

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// Replicated client writes on header-less APIs (surface-client, decisions SURF-C-1..8). The client
// asks with the temporal-replication request metadata; the outcome comes back in the
// temporal-replication-status response header, errors as for a sync start.

type clientOpResult struct {
	status string
	err    error
}

// replCtx attaches the temporal-replication request metadata.
func replCtx(ctx context.Context, onUnavailable string, timeoutMs int64) context.Context {
	b, _ := json.Marshal(commonsr.Options{Mode: "sync", OnUnavailable: onUnavailable, TimeoutMs: timeoutMs})
	return metadata.AppendToOutgoingContext(ctx, commonsr.RequestHeaderName, string(b))
}

func statusOf(md metadata.MD) string {
	if v := md.Get(commonsr.ResponseStatusHeader); len(v) > 0 {
		return v[0]
	}
	return ""
}

// plainIdleWorkflow starts a workflow WITHOUT sync replication and completes its first workflow
// task: the run is open, not replicated (no barrier, sync_replicated=false), nothing in flight.
func (s *SyncReplicationTestSuite) plainIdleWorkflow(ctx context.Context, ns string, tq *taskqueuepb.TaskQueue, prefix string) (string, string) {
	wfID := prefix + uuid.NewString()
	resp, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:           ns,
		WorkflowId:          wfID,
		WorkflowType:        &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue:           tq,
		RequestId:           uuid.NewString(),
		WorkflowRunTimeout:  durationpb.New(5 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
		Identity:            "sync-replication-test",
	})
	s.Require().NoError(err)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)})
	// Let the async stream deliver the run to the passive before a test blocks it.
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, resp.GetRunId(), s.currentRun(ctx, 1, ns, wfID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(200*time.Millisecond)))
	return wfID, resp.GetRunId()
}

func (s *SyncReplicationTestSuite) replCancel(ctx context.Context, clusterIdx int, ns, wfID, runID, onUnavailable string, timeoutMs int64) clientOpResult {
	var md metadata.MD
	_, err := s.clusters[clusterIdx].FrontendClient().RequestCancelWorkflowExecution(replCtx(ctx, onUnavailable, timeoutMs),
		&workflowservice.RequestCancelWorkflowExecutionRequest{
			Namespace:         ns,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID},
			Identity:          "sync-replication-test",
			RequestId:         uuid.NewString(),
		}, grpc.Header(&md))
	return clientOpResult{status: statusOf(md), err: err}
}

func (s *SyncReplicationTestSuite) replTerminate(ctx context.Context, clusterIdx int, ns, wfID, runID, onUnavailable string, timeoutMs int64) clientOpResult {
	var md metadata.MD
	_, err := s.clusters[clusterIdx].FrontendClient().TerminateWorkflowExecution(replCtx(ctx, onUnavailable, timeoutMs),
		&workflowservice.TerminateWorkflowExecutionRequest{
			Namespace:         ns,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID},
			Reason:            "sync-replication-test",
			Identity:          "sync-replication-test",
		}, grpc.Header(&md))
	return clientOpResult{status: statusOf(md), err: err}
}

func (s *SyncReplicationTestSuite) statusOn(ctx context.Context, clusterIdx int, ns, wfID, runID string) enumspb.WorkflowExecutionStatus {
	ms := s.dbMutableState(ctx, clusterIdx, ns, wfID, runID)
	return ms.GetExecutionState().GetStatus()
}

// SURF-C-1: a replicated client cancel is CONFIRMED only once the passive has the cancel request
// (stream blocked: only the barrier pull can deliver it); while unconfirmed the workflow task that
// delivers it is held; a retry is idempotent and re-runs the barrier.
func (s *SyncReplicationTestSuite) TestClientOps_CancelConfirmedOnlyWhenOnPassive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-cancel-")
	s.blockReplicationForWorkflow(1, wfID)

	up := s.passiveDown(1, ns.ID, false)
	r := s.replCancel(ctx, 0, ns.Name, wfID, "", "fail", 500)
	s.True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	s.True(s.cancelRequestedOn(ctx, 0, ns.Name, wfID, runID), "committed on the active")
	s.False(s.cancelRequestedOn(ctx, 1, ns.Name, wfID, runID))
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 6*time.Second), "the workflow task that delivers the cancel is held while unconfirmed")
	up()

	retry := s.replCancel(ctx, 0, ns.Name, wfID, "", "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status, "a retry dedupes (cancel already requested) and confirms")
	s.True(s.cancelRequestedOn(ctx, 1, ns.Name, wfID, runID), "CONFIRMED ⇒ on the passive")
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)
	n := 0
	for _, e := range task.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED {
			n++
		}
	}
	s.Equal(1, n, "exactly one cancel request delivered")
}

// SURF-C-1/2: no header → exactly today's behavior (no status header, no barrier).
func (s *SyncReplicationTestSuite) TestClientOps_NoHeaderUnchanged() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-plain-")
	var md metadata.MD
	_, err := s.clusters[0].FrontendClient().TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}, Reason: "plain",
	}, grpc.Header(&md))
	s.Require().NoError(err)
	s.Empty(statusOf(md))
	ms := s.dbMutableState(ctx, 0, ns.Name, wfID, runID)
	s.False(ms.GetExecutionInfo().GetSyncReplicated(), "an unreplicated terminate does not mark the run")
	s.Empty(ms.GetExecutionInfo().GetReplicationBarriers())
}

// SURF-C-2: a replicated terminate is CONFIRMED only once the passive has the termination; while
// unconfirmed the close is held (visibility still Running: G20 close barrier); a retry of a
// terminate that already committed is idempotent (success, confirmed).
func (s *SyncReplicationTestSuite) TestClientOps_TerminateConfirmedAndIdempotent() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-term-")
	s.blockReplicationForWorkflow(1, wfID)

	up := s.passiveDown(1, ns.ID, false)
	r := s.replTerminate(ctx, 0, ns.Name, wfID, "", "fail", 500)
	s.True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.statusOn(ctx, 0, ns.Name, wfID, runID), "committed on the active")
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.statusOn(ctx, 1, ns.Name, wfID, runID))
	ms := s.dbMutableState(ctx, 0, ns.Name, wfID, runID)
	s.Contains(ms.GetExecutionInfo().GetReplicationBarriers(), commonsr.KeyClose, "the termination is a held close (G20)")
	time.Sleep(3 * time.Second) //nolint:forbidigo // give the (held) close visibility task a chance to run
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, wfID, runID),
		"visibility must not show the run closed before the termination is confirmed")
	up()

	retry := s.replTerminate(ctx, 0, ns.Name, wfID, "", "fail", 5000)
	s.Require().NoError(retry.err, "a replicated terminate of a terminated run is idempotent")
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.statusOn(ctx, 1, ns.Name, wfID, runID), "CONFIRMED ⇒ on the passive")
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.visStatus(ctx, 0, ns.Name, wfID, runID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

// SURF-C-2: a replicated terminate of a run that closed otherwise returns today's error (after
// confirming the close), not success.
func (s *SyncReplicationTestSuite) TestClientOps_TerminateCompletedRunErrors() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfc-term-done-" + uuid.NewString()
	start := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(start.err)
	s.respondWFT(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), completeWithResult("done"))
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.statusOn(ctx, 0, ns.Name, wfID, start.runID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(200*time.Millisecond)))
	r := s.replTerminate(ctx, 0, ns.Name, wfID, "", "fail", 5000)
	s.Require().Error(r.err)
	s.False(commonsr.IsUnconfirmedError(r.err) || commonsr.IsUnavailableError(r.err), "today's error: %v", r.err)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.statusOn(ctx, 1, ns.Name, wfID, start.runID),
		"the close the error reports is confirmed on the passive")
}

// Degraded passive: FAIL rejects before commit (nothing written); a retry of an already-applied
// write is not rejected (dedupe before degraded, G14); ASYNC applies and reports async_fallback.
func (s *SyncReplicationTestSuite) TestClientOps_DegradedRejectsBeforeCommit() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-degraded-")

	restore := s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)
	r := s.replCancel(ctx, 0, ns.Name, wfID, "", "fail", 2000)
	s.True(commonsr.IsUnavailableError(r.err), "%v", r.err)
	s.False(s.cancelRequestedOn(ctx, 0, ns.Name, wfID, runID), "rejected cancel not committed")
	r = s.replTerminate(ctx, 0, ns.Name, wfID, "", "fail", 2000)
	s.True(commonsr.IsUnavailableError(r.err), "%v", r.err)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.statusOn(ctx, 0, ns.Name, wfID, runID))

	async := s.replCancel(ctx, 0, ns.Name, wfID, "", "async", 2000)
	s.Require().NoError(async.err)
	s.Equal(commonsr.StatusAsyncFallback, async.status)
	s.True(s.cancelRequestedOn(ctx, 0, ns.Name, wfID, runID))

	dedupe := s.replCancel(ctx, 0, ns.Name, wfID, "", "fail", 5000)
	s.Require().NoError(dedupe.err, "a retry of an applied cancel is never rejected")
	s.Equal(commonsr.StatusConfirmed, dedupe.status)
	restore()
}

// Forced failover after a CONFIRMED terminate (stream blocked: B got it only via the barrier):
// the new active has the run terminated; nothing runs again.
func (s *SyncReplicationTestSuite) TestClientOps_TerminateSurvivesForcedFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-term-fo-")
	blocked := s.blockReplicationForWorkflow(1, wfID)
	r := s.replTerminate(ctx, 0, ns.Name, wfID, "", "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)

	s.failoverToNewActiveCluster(ctx, ns.Name)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.statusOn(ctx, 1, ns.Name, wfID, runID))
	s.Nil(s.pollWFT(ctx, 1, ns.Name, tq, 5*time.Second), "a confirmed-terminated run never runs again")
	again := s.replTerminate(ctx, 1, ns.Name, wfID, "", "fail", 5000)
	s.Require().NoError(again.err, "retry on the new active is idempotent")
	s.Equal(commonsr.StatusConfirmed, again.status)
	drainBlocked(blocked)
}

// SURF-C-8: CompleteActivity by task token with replication: CONFIRMED ⇒ the result is on the
// passive; while unconfirmed, the workflow task that reacts to the result is held.
func (s *SyncReplicationTestSuite) TestClientOps_ActivityCompletionByToken() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-act-")
	// Ask the workflow to schedule two (unreplicated) activities.
	s.signalWorkflowOn(ctx, 0, ns.Name, wfID, "go")
	t := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.respondWFT(ctx, 0, t, scheduleActivityCommand("a1", tq, 5*time.Minute), scheduleActivityCommand("a2", tq, 5*time.Minute))
	a1 := s.pollATEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	a2 := s.pollATEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.blockReplicationForWorkflow(1, wfID)

	complete := func(task *workflowservice.PollActivityTaskQueueResponse, onUnavailable string, timeoutMs int64) clientOpResult {
		var md metadata.MD
		_, err := s.clusters[0].FrontendClient().RespondActivityTaskCompleted(replCtx(ctx, onUnavailable, timeoutMs),
			&workflowservice.RespondActivityTaskCompletedRequest{Namespace: ns.Name, TaskToken: task.TaskToken, Identity: "completer"},
			grpc.Header(&md))
		return clientOpResult{status: statusOf(md), err: err}
	}
	pendingOn := func(clusterIdx int) int {
		return len(s.dbMutableState(ctx, clusterIdx, ns.Name, wfID, runID).GetActivityInfos())
	}

	r := complete(a1, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	s.Equal(1, pendingOn(1), "CONFIRMED ⇒ the result is on the passive")
	s.respondWFT(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second))

	up := s.passiveDown(1, ns.ID, false)
	r = complete(a2, "fail", 500)
	s.True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	s.Equal(0, pendingOn(0), "committed on the active")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 6*time.Second), "the reacting workflow task is held while unconfirmed")
	up()
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.True(hasEventType(task.GetHistory().GetEvents(), enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED))
	s.Equal(0, pendingOn(1), "released only after the passive has the result")
}

// SURF-C-3: a replicated reset is CONFIRMED only once the passive has the reset run as its
// current run; the reset run's first workflow task is held until then; a retry with the same
// request id dedupes to the same reset run.
func (s *SyncReplicationTestSuite) TestClientOps_ResetConfirmedAndHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-reset-")
	s.blockReplicationForWorkflow(1, wfID)
	reqID := uuid.NewString()
	reset := func(onUnavailable string, timeoutMs int64) (string, clientOpResult) {
		var md metadata.MD
		resp, err := s.clusters[0].FrontendClient().ResetWorkflowExecution(replCtx(ctx, onUnavailable, timeoutMs),
			&workflowservice.ResetWorkflowExecutionRequest{
				Namespace:                 ns.Name,
				WorkflowExecution:         &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID},
				Reason:                    "surfc",
				WorkflowTaskFinishEventId: 4, // after the first WFT started
				RequestId:                 reqID,
			}, grpc.Header(&md))
		return resp.GetRunId(), clientOpResult{status: statusOf(md), err: err}
	}

	up := s.passiveDown(1, ns.ID, false)
	_, r := reset("fail", 500)
	s.True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	newRun := s.currentRun(ctx, 0, ns.Name, wfID)
	s.NotEqual(runID, newRun, "reset committed on the active")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 6*time.Second), "the reset run's first workflow task is held while unconfirmed")
	up()

	got, retry := reset("fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.Equal(newRun, got, "the retry dedupes to the same reset run")
	s.Equal(newRun, s.currentRun(ctx, 1, ns.Name, wfID), "CONFIRMED ⇒ the reset run is current on the passive")
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.statusOn(ctx, 1, ns.Name, wfID, runID))
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)
	s.Equal(newRun, task.GetWorkflowExecution().GetRunId())
}

// SURF-C-5: a replicated options update (versioning override) is CONFIRMED only once on the passive.
func (s *SyncReplicationTestSuite) TestClientOps_UpdateOptionsConfirmed() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-opts-")
	s.blockReplicationForWorkflow(1, wfID)
	var md metadata.MD
	_, err := s.clusters[0].FrontendClient().UpdateWorkflowExecutionOptions(replCtx(ctx, "fail", 5000),
		&workflowservice.UpdateWorkflowExecutionOptionsRequest{
			Namespace:         ns.Name,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID},
			WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{
				VersioningOverride: &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true}},
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
		}, grpc.Header(&md))
	s.Require().NoError(err)
	s.Equal(commonsr.StatusConfirmed, statusOf(md))
	s.NotNil(s.dbMutableState(ctx, 1, ns.Name, wfID, runID).GetExecutionInfo().GetVersioningInfo().GetVersioningOverride(),
		"CONFIRMED ⇒ the override is on the passive")
}

// SURF-C-7: a replication-consistent describe answers only once everything it reflects is on the
// passive: an asynchronously replicated (unconfirmed) signal is pulled to the passive by the read.
func (s *SyncReplicationTestSuite) TestClientOps_DescribeConsistentRead() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-describe-")
	s.blockReplicationForWorkflow(1, wfID)
	s.signalWorkflowOn(ctx, 0, ns.Name, wfID, "plain") // async: never reaches B (stream blocked)
	s.EqualValues(0, s.signalCountOn(ctx, 1, ns.Name, wfID, runID))

	var md metadata.MD
	resp, err := s.clusters[0].FrontendClient().DescribeWorkflowExecution(replCtx(ctx, "fail", 5000),
		&workflowservice.DescribeWorkflowExecutionRequest{Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID}},
		grpc.Header(&md))
	s.Require().NoError(err)
	s.Equal(commonsr.StatusConfirmed, statusOf(md))
	s.Equal(runID, resp.GetWorkflowExecutionInfo().GetExecution().GetRunId())
	s.EqualValues(1, s.signalCountOn(ctx, 1, ns.Name, wfID, runID), "the read's state is on the passive")

	up := s.passiveDown(1, ns.ID, false)
	defer up()
	s.signalWorkflowOn(ctx, 0, ns.Name, wfID, "plain2")
	_, err = s.clusters[0].FrontendClient().DescribeWorkflowExecution(replCtx(ctx, "fail", 500),
		&workflowservice.DescribeWorkflowExecutionRequest{Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID}})
	s.True(commonsr.IsUnconfirmedError(err), "the read could reflect unreplicated state: %v", err)
}

// DC redirection: a replicated cancel sent to the passive's frontend is forwarded with its
// temporal-replication header and the status header comes back.
func (s *SyncReplicationRedirectionTestSuite) TestForwardedClientOpsCarryStatus() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, runID := s.plainIdleWorkflow(ctx, ns.Name, tq, "surfc-fwd-")
	s.blockReplicationForWorkflow(1, wfID)
	r := s.replCancel(ctx, 1, ns.Name, wfID, "", "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status, "forwarded write keeps its header and its status")
	s.True(s.cancelRequestedOn(ctx, 1, ns.Name, wfID, runID))
}

func hasEventType(events []*historypb.HistoryEvent, t enumspb.EventType) bool {
	for _, e := range events {
		if e.GetEventType() == t {
			return true
		}
	}
	return false
}
