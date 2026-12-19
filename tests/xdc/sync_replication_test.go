package xdc

import (
	"context"
	"errors"
	"testing"
	"time"

	"slices"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
)

// SyncReplicationTestSuite proves the sync replication ("sync + hold") protocol end to end on two
// in-process clusters: cluster 0 starts active, cluster 1 is the passive.
type SyncReplicationTestSuite struct {
	xdcBaseSuite
	// childrenSuite: this instance runs only the TestPC_* (phase 2 parent/child) tests, on several
	// history shards; the default instance skips them (see sync_replication_children_test.go).
	childrenSuite bool
}

func TestSyncReplicationTestSuite(t *testing.T) {
	t.Parallel()
	s := &SyncReplicationTestSuite{}
	s.enableTransitionHistory = true
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableSyncReplication.Key():           true,
		dynamicconfig.EnableSyncReplicationUpdates.Key():    true,
		dynamicconfig.SyncReplicationEnsureRPCTimeout.Key(): 2 * time.Second,
	}
	suite.Run(t, s)
}

func (s *SyncReplicationTestSuite) SetupSuite() {
	if s.childrenSuite {
		s.setupSuite(testcore.WithNumHistoryShards(childrenSuiteShards))
		return
	}
	s.setupSuite()
}
func (s *SyncReplicationTestSuite) SetupTest()     { s.setupTest(); s.skipOtherSuiteTests() }
func (s *SyncReplicationTestSuite) TearDownSuite() { s.tearDownSuite() }

// ---------------------------------------------------------------- helpers

type syncStartResult struct {
	runID  string
	status string
	err    error
}

func syncHeader(onUnavailable string, timeoutMs int64) *commonpb.Header {
	return &commonpb.Header{Fields: map[string]*commonpb.Payload{
		commonsr.HeaderKey: commonsr.NewHeaderPayload(commonsr.Options{Mode: "sync", OnUnavailable: onUnavailable, TimeoutMs: timeoutMs}),
	}}
}

func (s *SyncReplicationTestSuite) syncStart(ctx context.Context, clusterIdx int, ns, workflowID, requestID string, tq *taskqueuepb.TaskQueue, onUnavailable string, timeoutMs int64) syncStartResult {
	var md metadata.MD
	resp, err := s.clusters[clusterIdx].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:           ns,
		WorkflowId:          workflowID,
		WorkflowType:        &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue:           tq,
		RequestId:           requestID,
		WorkflowRunTimeout:  durationpb.New(5 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
		Identity:            "sync-replication-test",
		Header:              syncHeader(onUnavailable, timeoutMs),
	}, grpc.Header(&md))
	r := syncStartResult{err: err}
	if err == nil {
		r.runID = resp.GetRunId()
		if v := md.Get(commonsr.ResponseStatusHeader); len(v) > 0 {
			r.status = v[0]
		}
	}
	return r
}

// passiveDown makes the passive's EnsureReplicated fail (applyFirst: the passive handles the barrier,
// then the reply is lost). It uses the syncrepl.passive.ensure failpoint wrapper.
func (s *SyncReplicationTestSuite) passiveDown(passiveIdx int, nsID string, applyFirst bool) func() {
	key := syncreplication.PassiveEnsure.Before()
	if applyFirst {
		key = syncreplication.PassiveEnsure.After()
	}
	fp := injectFP(s, passiveIdx, nsID, key, failpointtest.MayNotFire())
	fp.Return(serviceerror.NewUnavailable("failpoint: passive down"))
	return fp.Disable
}

// injectFP injects a failpoint into one cluster's registry, scoped to a namespace.
func injectFP[F failpointtest.Injectable](s *SyncReplicationTestSuite, clusterIdx int, nsID string, key failpoint.KeyOf[F], opts ...failpointtest.Option) F {
	opts = append(slices.Clip(opts), failpointtest.Scoped(failpointscope.NamespaceID.Matches(namespace.ID(nsID))))
	return failpointtest.Inject(s.T(), testcore.FailpointRegistry(s.clusters[clusterIdx]), key, opts...)
}

func (s *SyncReplicationTestSuite) runOnCluster(ctx context.Context, clusterIdx int, nsID, workflowID, runID string) (exists bool, state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace:   s.nsName(ctx, nsID),
		Execution:   &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
		ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		var nf *serviceerror.NotFound
		s.Require().True(errors.As(err, &nf), "describe mutable state: %v", err)
		return false, 0, 0
	}
	ms := resp.GetDatabaseMutableState()
	return true, ms.GetExecutionState().GetState(), ms.GetExecutionState().GetStatus()
}

func (s *SyncReplicationTestSuite) nsName(ctx context.Context, nsID string) string {
	resp, err := s.clusters[0].FrontendClient().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Id: nsID})
	s.Require().NoError(err)
	return resp.GetNamespaceInfo().GetName()
}

func (s *SyncReplicationTestSuite) currentRun(ctx context.Context, clusterIdx int, ns, workflowID string) string {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		return ""
	}
	return resp.GetDatabaseMutableState().GetExecutionState().GetRunId()
}

// pollWFT polls a workflow task for up to wait; nil when nothing was dispatched.
func (s *SyncReplicationTestSuite) pollWFT(ctx context.Context, clusterIdx int, ns string, tq *taskqueuepb.TaskQueue, wait time.Duration) *workflowservice.PollWorkflowTaskQueueResponse {
	pctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	resp, err := s.clusters[clusterIdx].FrontendClient().PollWorkflowTaskQueue(pctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: ns, TaskQueue: tq, Identity: "sync-replication-test",
	})
	if err != nil || len(resp.GetTaskToken()) == 0 {
		return nil
	}
	return resp
}

func (s *SyncReplicationTestSuite) pollAT(ctx context.Context, clusterIdx int, ns string, tq *taskqueuepb.TaskQueue, wait time.Duration) *workflowservice.PollActivityTaskQueueResponse {
	pctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	resp, err := s.clusters[clusterIdx].FrontendClient().PollActivityTaskQueue(pctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: ns, TaskQueue: tq, Identity: "sync-replication-test",
	})
	if err != nil || len(resp.GetTaskToken()) == 0 {
		return nil
	}
	return resp
}

// pollWFTEventually polls repeatedly (held tasks are retried with backoff) until a task arrives.
func (s *SyncReplicationTestSuite) pollWFTEventually(ctx context.Context, clusterIdx int, ns string, tq *taskqueuepb.TaskQueue, within time.Duration) *workflowservice.PollWorkflowTaskQueueResponse {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if t := s.pollWFT(ctx, clusterIdx, ns, tq, 5*time.Second); t != nil {
			return t
		}
	}
	s.FailNow("workflow task was never dispatched")
	return nil
}

func (s *SyncReplicationTestSuite) pollATEventually(ctx context.Context, clusterIdx int, ns string, tq *taskqueuepb.TaskQueue, within time.Duration) *workflowservice.PollActivityTaskQueueResponse {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if t := s.pollAT(ctx, clusterIdx, ns, tq, 5*time.Second); t != nil {
			return t
		}
	}
	s.FailNow("activity task was never dispatched")
	return nil
}

func syncActivityCommand(activityID string, tq *taskqueuepb.TaskQueue, onUnavailable string, timeoutMs int64) *commandpb.Command {
	cmd := scheduleActivityCommand(activityID, tq, 5*time.Minute)
	cmd.GetScheduleActivityTaskCommandAttributes().Header = syncHeader(onUnavailable, timeoutMs)
	return cmd
}

// syncActivityCommandFailAfter opts in to fail-fast dispatch (failDispatchAfterMs).
func syncActivityCommandFailAfter(activityID string, tq *taskqueuepb.TaskQueue, timeoutMs, failDispatchAfterMs int64) *commandpb.Command {
	cmd := scheduleActivityCommand(activityID, tq, 5*time.Minute)
	cmd.GetScheduleActivityTaskCommandAttributes().Header = &commonpb.Header{Fields: map[string]*commonpb.Payload{
		commonsr.HeaderKey: commonsr.NewHeaderPayload(commonsr.Options{Mode: "sync", OnUnavailable: "fail", TimeoutMs: timeoutMs, FailDispatchAfterMs: failDispatchAfterMs}),
	}}
	return cmd
}

func (s *SyncReplicationTestSuite) newTQ() *taskqueuepb.TaskQueue {
	return &taskqueuepb.TaskQueue{Name: "sync-repl-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

// ---------------------------------------------------------------- tests

// A sync start is CONFIRMED only once the passive has the run: with the async stream blocked, the
// run can only have reached the passive through the barrier pull.
func (s *SyncReplicationTestSuite) TestSyncStartConfirmed() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-start-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)

	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusConfirmed, r.status)
	exists, state, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, r.runID)
	s.True(exists, "a CONFIRMED start must already exist on the passive")
	s.NotEqual(enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE, state)
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "confirmed start must dispatch its first workflow task")
}

// Passive degraded + FAIL: rejected before commit — nothing exists anywhere.
func (s *SyncReplicationTestSuite) TestDegradedFailRejectsBeforeCommit() {
	ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)()
	wfID := "sync-reject-" + uuid.NewString()

	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), s.newTQ(), "fail", 2000)
	s.Require().Error(r.err)
	s.True(commonsr.IsUnavailableError(r.err), "want ReplicationUnavailable, got %v", r.err)
	s.Equal("", s.currentRun(ctx, 0, ns.Name, wfID), "rejected start must not commit")
}

// Passive degraded + ASYNC: started with async replication and told so.
func (s *SyncReplicationTestSuite) TestDegradedAsyncFallsBack() {
	ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)()
	tq := s.newTQ()

	r := s.syncStart(ctx, 0, ns.Name, "sync-async-"+uuid.NewString(), uuid.NewString(), tq, "async", 2000)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusAsyncFallback, r.status)
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "async fallback start is not held")
}

// Degraded passive + FAIL, but the request id already has a run: dedupe wins over rejection (G14).
func (s *SyncReplicationTestSuite) TestDedupeBeforeDegradedRejection() {
	ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "sync-dedupe-degraded-"+uuid.NewString(), uuid.NewString()
	first := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(first.err)
	s.Equal(commonsr.StatusConfirmed, first.status)

	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)()
	retry := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err, "a retry of an existing run must never be rejected")
	s.Equal(first.runID, retry.runID)
	s.Equal(commonsr.StatusConfirmed, retry.status)
}

// The barrier times out (passive down): ReplicationUnconfirmed, the first workflow task stays held;
// a retry with the same request id dedupes and, once the passive is back, confirms the SAME run.
func (s *SyncReplicationTestSuite) TestUnconfirmedHoldsThenRetryDedupes() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "sync-unconfirmed-"+uuid.NewString(), uuid.NewString()
	blocked := s.blockReplicationForWorkflow(1, wfID)
	_ = blocked
	up := s.passiveDown(1, ns.ID, false)

	startedAt := time.Now()
	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 500)
	elapsed := time.Since(startedAt)
	s.Require().Error(r.err)
	s.True(commonsr.IsUnconfirmedError(r.err), "want ReplicationUnconfirmed, got %v", r.err)
	// F1: the server must not retry an unconfirmed start internally (each retry re-runs the barrier).
	s.Less(elapsed, 500*time.Millisecond+2500*time.Millisecond, "FAIL start against a down passive must return within timeout+epsilon, took %v", elapsed)
	committed := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEmpty(committed, "unconfirmed start is committed on the active")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 8*time.Second), "first workflow task must stay held while unconfirmed")

	// Retry while still down re-runs the barrier (never blind success).
	again := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 500)
	s.True(commonsr.IsUnconfirmedError(again.err), "dedupe path must re-run the barrier, got %v", again.err)

	up()
	retry := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(committed, retry.runID, "retry must dedupe to the committed run")
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute), "held workflow task is released after confirmation")
}

// The dedupe path re-runs the barrier: after a restart (cache lost) and with the passive down, a
// retry must not report CONFIRMED from memory... unless durably confirmed.
func (s *SyncReplicationTestSuite) TestDedupeReRunsBarrier() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "sync-rebarrier-"+uuid.NewString(), uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err))
	syncreplication.ResetConfirmedCacheForTest()
	again := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 300)
	s.True(commonsr.IsUnconfirmedError(again.err), "dedupe must re-run the barrier: %v", again.err)
	up()
	ok := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(ok.err)
	s.Equal(commonsr.StatusConfirmed, ok.status)
}

// ASYNC with the passive down: after the deadline the caller is told ASYNC_FALLBACK and the run
// proceeds (durable, monotonic release).
func (s *SyncReplicationTestSuite) TestAsyncFallbackAfterDeadline() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-async-deadline-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	defer s.passiveDown(1, ns.ID, false)()

	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "async", 500)
	s.Require().NoError(r.err)
	s.Equal(commonsr.StatusAsyncFallback, r.status)
	syncreplication.ResetConfirmedCacheForTest() // release must not depend on memory
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute), "ASYNC fallback releases the run")
}

// A replicated activity is not dispatched before the passive confirms its scheduling, and the
// workflow task that reacts to its result is held until the passive has the result.
func (s *SyncReplicationTestSuite) TestActivityDispatchAndCompletionHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-activity-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{
		syncActivityCommand("act-1", tq, "fail", 60_000),
	}})
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 8*time.Second), "replicated activity must not be dispatched before confirmation")
	up()
	at := s.pollATEventually(ctx, 0, ns.Name, tq, time.Minute)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, r.runID)
	s.True(exists)

	up = s.passiveDown(1, ns.ID, false)
	s.completeActivityTask(ctx, at)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 8*time.Second), "workflow task reacting to a replicated result must be held")
	up()
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute), "reacting workflow task released after confirmation")
}

// Opt-in fail-fast (failDispatchAfterMs): a replicated activity whose scheduling is still unconfirmed
// that long after scheduling is failed with a non-retryable ApplicationFailure of type
// ReplicationUnavailable recorded in history, never dispatched.
func (s *SyncReplicationTestSuite) TestActivityFailModeDeadline() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-activity-fail-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	s.blockReplicationForWorkflow(1, wfID)
	defer s.passiveDown(1, ns.ID, false)()
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{
		syncActivityCommandFailAfter("act-fail", tq, 500, 1000),
	}})
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 3*time.Second))
	await.Require(ctx, s.T(), func(t *await.T) {
		history := s.getWorkflowHistory(ctx, t, 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID})
		var failed bool
		for _, e := range history {
			if attrs := e.GetActivityTaskFailedEventAttributes(); attrs != nil {
				info := attrs.GetFailure().GetApplicationFailureInfo()
				require.Equal(t, commonsr.ActivityUnavailableFailureType, info.GetType())
				require.True(t, info.GetNonRetryable())
				failed = true
			}
			require.NotEqual(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, e.GetEventType(), "activity must never be dispatched")
		}
		require.True(t, failed, "activity must be failed with ReplicationUnavailable")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

// S1: forced failover while the start never reached the passive. The client was told
// "unconfirmed"; its retry (same request id) on the new active creates a fresh run; the old run
// never ran and loses (terminated on the old active, zombie on the new one).
func (s *SyncReplicationTestSuite) TestForcedFailoverStartNotOnPassive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "sync-s1-"+uuid.NewString(), uuid.NewString()
	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)

	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEmpty(x)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 5*time.Second), "X must be held")
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.Require().False(exists, "S1: the passive never got X")

	// Keep the passive "down" until the failover is done: otherwise X's held workflow task (the
	// retrier) would get X confirmed and this is no longer S1.
	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	retry := s.syncStart(ctx, 1, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.NotEqual(x, retry.runID, "S1: the new active creates a fresh run")
	s.NotNil(s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute))

	// Let X's replication through: it must lose everywhere.
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, retry.runID, s.currentRun(ctx, 0, ns.Name, wfID), "old active converges on Y")
		require.Equal(t, retry.runID, s.currentRun(ctx, 1, ns.Name, wfID))
		_, _, status := s.runOnCluster(ctx, 0, ns.ID, wfID, x)
		require.NotEqual(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, status, "X is closed on the old active")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}) {
		s.NotEqual(enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, e.GetEventType(), "X never ran")
	}
}

// S2: forced failover after the passive applied the start but the confirmation was lost. The retry
// on the new active dedupes to the SAME run and is CONFIRMED by the receiving-side release (G13),
// and the run's held workflow task is released on the new active.
func (s *SyncReplicationTestSuite) TestForcedFailoverStartOnPassive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "sync-s2-"+uuid.NewString(), uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, true) // apply, then "lose" the reply

	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.Require().True(exists, "S2: the passive has X")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 5*time.Second), "X held on the old active")

	up()
	s.failoverToNewActiveCluster(ctx, ns.Name)
	retry := s.syncStart(ctx, 1, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(x, retry.runID, "S2: dedupe to X")
	s.Equal(commonsr.StatusConfirmed, retry.status)
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.Equal(x, task.GetWorkflowExecution().GetRunId(), "X runs on the new active")
}

// G1: a NotFound from the source during the barrier pull is an error and never deletes the
// passive's copy.
func (s *SyncReplicationTestSuite) TestNotFoundNeverDeletes() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-notfound-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	_, err := s.clusters[0].AdminClient().DeleteWorkflowExecution(ctx, &adminservice.DeleteWorkflowExecutionRequest{
		Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	s.Require().NoError(err)

	resp, err := s.clusters[1].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId:         ns.ID,
		Execution:           &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID},
		ArchetypeId:         chasm.WorkflowArchetypeID,
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1000},
		RequesterCluster:    s.clusters[0].ClusterName(),
	})
	s.Require().NoError(err)
	s.Equal(enumsspb.ENSURE_REPLICATED_RESULT_ERROR, resp.GetResult())
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, r.runID)
	s.True(exists, "G1: the passive must keep its copy on a NotFound pull")
}

// G5: a cluster that is active for the namespace never pulls; it answers from local state.
func (s *SyncReplicationTestSuite) TestActiveReceiverNeverPulls() {
	ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	resp, err := s.clusters[0].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId:         ns.ID,
		Execution:           &commonpb.WorkflowExecution{WorkflowId: "missing-" + uuid.NewString(), RunId: uuid.NewString()},
		ArchetypeId:         chasm.WorkflowArchetypeID,
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
		RequesterCluster:    s.clusters[1].ClusterName(),
	})
	s.Require().NoError(err)
	s.Equal(enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, resp.GetResult())
}

// G15 / TLA F-3/F-4: two starters race on one workflow id across a forced failover. c1's start X
// is unconfirmed on the old active; after failover c2 starts Y on the new active (CONFIRMED). c1's
// retry must not be confirmed for X, X must never run, and both clusters converge on Y.
func (s *SyncReplicationTestSuite) TestTwoStartersRaceAcrossFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, req1, req2 := "sync-race-"+uuid.NewString(), uuid.NewString(), uuid.NewString()
	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)

	c1 := s.syncStart(ctx, 0, ns.Name, wfID, req1, tq, "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(c1.err), "%v", c1.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	c2 := s.syncStart(ctx, 1, ns.Name, wfID, req2, tq, "fail", 5000)
	s.Require().NoError(c2.err)
	s.Equal(commonsr.StatusConfirmed, c2.status)
	y := c2.runID
	s.NotEqual(x, y)

	// The old active (now passive) must have Y as its current run: confirmed means current there.
	s.Equal(y, s.currentRun(ctx, 0, ns.Name, wfID), "CONFIRMED Y must be current on the passive")

	c1retry := s.syncStart(ctx, 1, ns.Name, wfID, req1, tq, "fail", 2000)
	s.Require().Error(c1retry.err, "c1 must not be told X (or Y) was started for its request")
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	s.True(errors.As(c1retry.err, &already), "c1 learns the workflow id is taken: %v", c1retry.err)

	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, y, s.currentRun(ctx, 0, ns.Name, wfID))
		require.Equal(t, y, s.currentRun(ctx, 1, ns.Name, wfID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.Equal(y, task.GetWorkflowExecution().GetRunId(), "only Y runs")
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}) {
		s.NotEqual(enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, e.GetEventType(), "X never ran")
	}
}

// drainBlocked releases blocked replication tasks (current and future) in the background.
func drainBlocked(ch <-chan *blockedReplicationTask) {
	go func() {
		for t := range ch {
			t.run()
		}
	}()
}

// The held first workflow task is itself the retrier: once the passive is back, X gets confirmed
// and dispatched without any client retry (the client was told "unknown", not "failed").
func (s *SyncReplicationTestSuite) TestHeldTaskRetriesBarrierItself() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-self-retry-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 5*time.Second))
	syncreplication.ResetConfirmedCacheForTest() // simulate a restart: the retrier must not rely on memory
	up()
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.Equal(x, task.GetWorkflowExecution().GetRunId())
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.True(exists, "dispatched only after the passive has it")
}

// Phase 2: a replicated child is not created before the passive has the parent's initiation; the
// child's start is itself a sync start (it exists on the passive once started); and the parent's
// workflow task that reacts to the child's result is held until the passive has the result.
func (s *SyncReplicationTestSuite) TestChildStartAndCompletionHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, childID := "sync-parent-"+uuid.NewString(), "sync-child-"+uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, parentID, uuid.NewString(), parentTQ, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, 30*time.Second)

	s.blockReplicationForWorkflow(1, parentID)
	up := s.passiveDown(1, ns.ID, false)
	cmd := startChildWorkflowCommand(childID, childTQ, 5*time.Minute)
	cmd.GetStartChildWorkflowExecutionCommandAttributes().Header = syncHeader("fail", 60_000)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{cmd}})

	time.Sleep(6 * time.Second) //nolint:forbidigo // observe that nothing happens while held
	s.Equal("", s.currentRun(ctx, 0, ns.Name, childID), "child must not be created before the parent's initiation is confirmed")

	up()
	var childRun string
	await.Require(ctx, s.T(), func(t *await.T) {
		childRun = s.currentRun(ctx, 0, ns.Name, childID)
		require.NotEmpty(t, childRun, "child is started once confirmed")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
	s.True(exists, "the child's start is a sync start: it is on the passive")

	childTask := s.pollWFTEventually(ctx, 0, ns.Name, childTQ, time.Minute)
	parentStarted := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute) // reacts to ChildWorkflowExecutionStarted
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: parentStarted})

	up = s.passiveDown(1, ns.ID, false)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: childTask, Commands: []*commandpb.Command{completeWorkflowCommand()}})
	s.Nil(s.pollWFT(ctx, 0, ns.Name, parentTQ, 8*time.Second), "parent's reaction to the child's result is held")
	up()
	reaction := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, 2*time.Minute)
	s.Equal(parentID, reaction.GetWorkflowExecution().GetWorkflowId())
	var sawCompleted bool
	for _, e := range reaction.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED {
			sawCompleted = true
		}
	}
	s.True(sawCompleted, "the released task carries the child's result")
}

func (s *SyncReplicationTestSuite) syncSignalWithStart(ctx context.Context, clusterIdx int, ns, workflowID, requestID string, tq *taskqueuepb.TaskQueue, onUnavailable string, timeoutMs int64) syncStartResult {
	var md metadata.MD
	resp, err := s.clusters[clusterIdx].FrontendClient().SignalWithStartWorkflowExecution(ctx, &workflowservice.SignalWithStartWorkflowExecutionRequest{
		Namespace:           ns,
		WorkflowId:          workflowID,
		WorkflowType:        &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue:           tq,
		RequestId:           requestID,
		WorkflowRunTimeout:  durationpb.New(5 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
		SignalName:          "sws",
		Identity:            "sync-replication-test",
		Header:              syncHeader(onUnavailable, timeoutMs),
	}, grpc.Header(&md))
	r := syncStartResult{err: err}
	if err == nil {
		r.runID = resp.GetRunId()
		if v := md.Get(commonsr.ResponseStatusHeader); len(v) > 0 {
			r.status = v[0]
		}
	}
	return r
}

// SignalWithStart that creates a run is a sync start; one that signals an existing run reports
// async_fallback in ASYNC mode and is rejected NOT_ENABLED in FAIL mode when replicated signals are off
// (fail closed); degraded + FAIL is rejected.
func (s *SyncReplicationTestSuite) TestSignalWithStartSync() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-sws-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)

	created := s.syncSignalWithStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(created.err)
	s.Equal(commonsr.StatusConfirmed, created.status, "a SignalWithStart that creates the run is a sync start")
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, created.runID)
	s.True(exists, "only the barrier pull can have delivered it (stream blocked)")

	// Replicated signals are off in this suite: a FAIL-mode SignalWithStart that would only signal the
	// existing run fails CLOSED (SURF-C-SDK1, NOT_ENABLED, nothing applied); ASYNC falls back.
	failClosed := s.syncSignalWithStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.True(commonsr.IsNotEnabledError(failClosed.err), "%v", failClosed.err)
	signaled := s.syncSignalWithStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "async", 5000)
	s.Require().NoError(signaled.err)
	s.Equal(created.runID, signaled.runID)
	s.Equal(commonsr.StatusAsyncFallback, signaled.status, "signal to an existing run is not synchronously replicated")

	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationPassiveHealthy, false)()
	rejected := s.syncSignalWithStart(ctx, 0, ns.Name, "sync-sws-rejected-"+uuid.NewString(), uuid.NewString(), tq, "fail", 2000)
	s.True(commonsr.IsUnavailableError(rejected.err), "%v", rejected.err)
}

// Default (no failDispatchAfterMs): an unconfirmed replicated activity is HELD — past the old 30s
// deadline it is neither dispatched nor failed; once the passive is back it is dispatched exactly
// once and the workflow completes.
func (s *SyncReplicationTestSuite) TestActivityDefaultHoldsPastDeadline() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-activity-hold-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{
		syncActivityCommand("act-hold", tq, "fail", 30_000),
	}})
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 35*time.Second), "held past the old 30s deadline: not dispatched")
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}) {
		s.NotEqual(enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, e.GetEventType(), "default hold never fails the activity")
		s.NotEqual(enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, e.GetEventType())
	}
	up()
	at := s.pollATEventually(ctx, 0, ns.Name, tq, 3*time.Minute)
	s.completeActivityTask(ctx, at)
	done := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: done, Commands: []*commandpb.Command{completeWorkflowCommand()}})
	await.Require(ctx, s.T(), func(t *await.T) {
		_, _, status := s.runOnCluster(ctx, 0, ns.ID, wfID, r.runID)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, status)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	started := 0
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}) {
		if e.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED {
			started++
		}
	}
	s.Equal(1, started, "dispatched exactly once")
}

// F-E2E-3: a FAIL-mode sync start that resolves (USE_EXISTING) to a RUNNING run started without
// replication must never succeed with async_fallback: it barriers the run's current state.
func (s *SyncReplicationTestSuite) TestFailUseExistingOnUnreplicatedRun() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-useexisting-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	plain, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(5 * time.Minute),
	})
	s.Require().NoError(err)

	useExisting := func(timeoutMs int64) syncStartResult {
		var md metadata.MD
		resp, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: ns.Name, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
			TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(5 * time.Minute),
			WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
			Header:                   syncHeader("fail", timeoutMs),
		}, grpc.Header(&md))
		r := syncStartResult{err: err}
		if err == nil {
			r.runID = resp.GetRunId()
			if v := md.Get(commonsr.ResponseStatusHeader); len(v) > 0 {
				r.status = v[0]
			}
		}
		return r
	}

	up := s.passiveDown(1, ns.ID, false)
	down := useExisting(500)
	s.Require().Error(down.err, "FAIL mode never succeeds with a fallback status")
	s.True(commonsr.IsUnconfirmedError(down.err), "%v", down.err)
	up()

	ok := useExisting(5000)
	s.Require().NoError(ok.err)
	s.Equal(plain.GetRunId(), ok.runID)
	s.Equal(commonsr.StatusConfirmed, ok.status)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, ok.runID)
	s.True(exists, "CONFIRMED: the passive has the run (pulled by the barrier; stream blocked)")
}

// A held task survives far more attempts than the task DLQ's unexpected-error budget: the barrier
// "pending" result is an expected retry (never counted, never DLQ'd). With hold-by-default, a long
// passive outage must not turn into DLQ'd workflow/activity tasks.
func (s *SyncReplicationTestSuite) TestHeldTaskNotDLQdPastMaxAttempts() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.HistoryTaskDLQEnabled, true)()
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.HistoryTaskDLQUnexpectedErrorAttempts, 2)()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "sync-held-nodlq-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)

	// ~30s of holding = ~5 attempts with the 3s x1.5 backoff: well past the DLQ budget of 2.
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 30*time.Second), "held while the passive is down")
	up()
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 3*time.Minute)
	s.Equal(x, task.GetWorkflowExecution().GetRunId(), "dispatched after confirmation, not DLQ'd")
}

// G19 memberOnlyOK: once the passive's own view says it is no longer in the namespace's replica set,
// it never confirms — even for a transition it still has locally.
func (s *SyncReplicationTestSuite) TestRemovedMemberNeverConfirms() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	wfID := "sync-member-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), s.newTQ(), "fail", 5000)
	s.Require().NoError(r.err)
	ensure := func() enumsspb.EnsureReplicatedResult {
		resp, err := s.clusters[1].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
			NamespaceId: ns.ID, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}, ArchetypeId: chasm.WorkflowArchetypeID,
			VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
			RequesterCluster:    s.clusters[0].ClusterName(),
		})
		s.Require().NoError(err)
		return resp.GetResult()
	}
	s.Equal(enumsspb.ENSURE_REPLICATED_RESULT_OK, ensure(), "baseline: a member with the transition confirms")

	s.updateNamespaceClusters(ns.Name, 0, []*testcore.TestCluster{s.clusters[0]})
	await.Require(ctx, s.T(), func(t *await.T) {
		resp, err := s.clusters[1].FrontendClient().DescribeNamespace(t.Context(), &workflowservice.DescribeNamespaceRequest{Namespace: ns.Name})
		require.NoError(t, err)
		require.Len(t, resp.GetReplicationConfig().GetClusters(), 1, "B learned it was removed")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	s.waitForNamespaceCacheRefresh()
	s.NotEqual(enumsspb.ENSURE_REPLICATED_RESULT_OK, ensure(), "G19: a removed member never confirms, despite holding the transition")
}
