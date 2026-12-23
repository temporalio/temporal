package xdc

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace/nsregistry"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/rpc/grpcfaults"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

// ---------------------------------------------------------------- oracles

// requireConfirmedSafe is the ConfirmedTwoCopies / ConfirmedOnActive oracle for one confirmed start:
// the run exists on BOTH clusters and is not a zombie on either.
func (s *SyncReplicationTestSuite) requireConfirmedSafe(ctx context.Context, nsID, workflowID, runID string) {
	s.T().Helper()
	for idx := range s.clusters {
		exists, state, _ := s.runOnCluster(ctx, idx, nsID, workflowID, runID)
		s.Require().True(exists, "CONFIRMED run %s must exist on cluster %d", runID, idx)
		s.Require().NotEqual(enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE, state, "CONFIRMED run %s must not be a zombie on cluster %d", runID, idx)
	}
}

// wftStartsAtVersion counts WorkflowTaskStarted events written at a failover version (i.e. by the
// cluster that owned that version), as seen in clusterIdx's copy of the history. Events replicate,
// so counting all events in one cluster's copy does not say where the task ran.
func (s *SyncReplicationTestSuite) wftStartsAtVersion(ctx context.Context, clusterIdx int, ns, workflowID, runID string, version int64) int {
	n := 0
	resp, err := s.clusters[clusterIdx].FrontendClient().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
	})
	if err != nil {
		return 0
	}
	for _, e := range resp.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED && e.GetVersion() == version {
			n++
		}
	}
	return n
}

func (s *SyncReplicationTestSuite) wftStarts(ctx context.Context, clusterIdx int, ns, workflowID, runID string) int {
	n := 0
	resp, err := s.clusters[clusterIdx].FrontendClient().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
	})
	if err != nil {
		return 0
	}
	for _, e := range resp.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------- G15 (TLA "pullPassiveCurFirst")

// previousRunScenario reproduces the TLA counterexample: confirmed run X completes on A, X's
// completion is not yet on B (B still has X current and open), and a new sync start Y is made on A.
// Returns X, the result of Y's start, and the passive's view of X afterwards.
func (s *SyncReplicationTestSuite) previousRunScenario(ctx context.Context) (ns bufferedEventsNamespace, wfID, x string, y syncStartResult) {
	ns = s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID = "sync-prevrun-" + uuid.NewString()
	first := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(first.err)
	s.Require().Equal(commonsr.StatusConfirmed, first.status)
	x = first.runID
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	// From here on, nothing of this workflow id reaches B through the stream: only barrier pulls.
	s.blockReplicationForWorkflow(1, wfID)
	// G20: X's own close barrier would pull X's completion to B right away; refuse barriers for run X
	// only, so B still has X open when Y arrives (Y's start barrier is not affected).
	injectFP(s, 1, ns.ID, syncreplication.PassiveEnsure.Before(), failpointtest.MayNotFire()).
		Return(serviceerror.NewUnavailable("failpoint: X's close unconfirmed"),
			failpoint.When(func(r *historyservice.EnsureReplicatedRequest) bool { return r.GetExecution().GetRunId() == x }))
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: task, Commands: []*commandpb.Command{completeWorkflowCommand()}})
	_, _, status := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, status, "precondition: B still has X open")

	y = s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	return ns, wfID, x, y
}

// TestPreviousRunCompletionNotOvertaken: with pullPassiveCurFirst the passive first brings its own
// current run X up to date (completed), then applies Y — X stays a confirmed, completed,
// non-zombie run on both clusters.
func (s *SyncReplicationTestSuite) TestPreviousRunCompletionNotOvertaken() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns, wfID, x, y := s.previousRunScenario(ctx)
	s.Require().NoError(y.err)
	s.Equal(commonsr.StatusConfirmed, y.status)
	s.requireConfirmedSafe(ctx, ns.ID, wfID, x)
	s.requireConfirmedSafe(ctx, ns.ID, wfID, y.runID)
	_, _, status := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, status, "B learned X's completion before applying Y")
	s.Equal(y.runID, s.currentRun(ctx, 1, ns.Name, wfID))
}

// ---------------------------------------------------------------- existing failpoints

// (1) Ambiguous create on the active: the start commits, the handler sees a timeout. The retry with
// the same request id must dedupe to the same run and confirm it; no second run.
func (s *SyncReplicationTestSuite) TestFP_AmbiguousCreateOnActive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "fp-ambig-create-"+uuid.NewString(), uuid.NewString()
	injectFP(s, 0, ns.ID, faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution").After()).
		Return(&persistence.TimeoutError{Msg: "failpoint: ambiguous create"}, failpoint.Once)

	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().Error(r.err, "the handler saw the ambiguous write")
	var retry syncStartResult
	await.Require(ctx, s.T(), func(t *await.T) {
		retry = s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
		require.NoError(t, retry.err)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.requireConfirmedSafe(ctx, ns.ID, wfID, retry.runID)
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute))
	s.Equal(1, s.wftStarts(ctx, 0, ns.Name, wfID, retry.runID), "exactly one run, dispatched once")
}

// (1b) Ambiguous apply on the passive: B applied the pulled start but its write "timed out", so it
// answered ERROR. The next barrier attempt must be OK from B's fast path; never a second copy.
func (s *SyncReplicationTestSuite) TestFP_AmbiguousApplyOnPassive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "fp-ambig-apply-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	injectFP(s, 1, ns.ID, faultinjection.FailpointWrapper(config.ExecutionStoreName, "CreateWorkflowExecution").After()).
		Return(&persistence.TimeoutError{Msg: "failpoint: ambiguous apply"}, failpoint.Once)

	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 10_000)
	s.Require().NoError(r.err, "a later barrier attempt confirms what B already applied")
	s.Equal(commonsr.StatusConfirmed, r.status)
	s.requireConfirmedSafe(ctx, ns.ID, wfID, r.runID)
}

// (5) Lost ack on the real gRPC path: B handles EnsureReplicated, its admin response is replaced by
// Unavailable. FAIL start is unconfirmed; after a forced failover the retry on B dedupes to X.
func (s *SyncReplicationTestSuite) TestFP_LostAckGRPCThenFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "fp-lostack-"+uuid.NewString(), uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	lost := injectFP(s, 1, ns.ID, grpcfaults.UnaryCall.After(), testcore.OnEndpoint(adminservice.AdminService_EnsureReplicated_FullMethodName))
	lost.Return(serviceerror.NewUnavailable("failpoint: lost ack"))

	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 500)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.Require().True(exists, "B handled the barrier: it has X")

	s.failoverToNewActiveCluster(ctx, ns.Name)
	lost.Disable()
	retry := s.syncStart(ctx, 1, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(x, retry.runID)
	s.Equal(commonsr.StatusConfirmed, retry.status)
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, time.Minute)
	s.Equal(x, task.GetWorkflowExecution().GetRunId())
}

// (9) Shard ownership lost mid-wait: X is held (passive down); the shard is lost on a write and
// reacquired. The held task survives the shard move and is released only once B has X.
func (s *SyncReplicationTestSuite) TestFP_ShardOwnershipLostWhileHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "fp-sol-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "%v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)

	injectFP(s, 0, ns.ID, faultinjection.FailpointWrapper(config.ExecutionStoreName, "UpdateWorkflowExecution").Before()).
		Return(&persistence.ShardOwnershipLostError{Msg: "failpoint: shard moved"}, failpoint.Once)
	_, _ = s.clusters[0].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}, SignalName: "poke", RequestId: uuid.NewString(),
	})
	syncreplication.ResetConfirmedCacheForTest()
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 5*time.Second), "still held after the shard move")
	up()
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.Equal(x, task.GetWorkflowExecution().GetRunId())
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.True(exists)
}

// ---------------------------------------------------------------- new protocol-point failpoints

// (2) Model–code gap: B is blocked between pull and apply while it gets promoted. When it applies
// the old active's state after promotion, any CONFIRMED must still hold on the (new) active.
func (s *SyncReplicationTestSuite) TestFP_PromotedBetweenPullAndApply() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "fp-pullapply-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationEnsureRPCTimeout, time.Minute)()
	fp := injectFP(s, 1, ns.ID, syncreplication.PassiveBetweenPullAndApply)
	blocked := fp.Block()

	var res syncStartResult
	var wg sync.WaitGroup
	wg.Go(func() { res = s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 60_000) })
	s.Require().NoError(blocked(ctx))
	s.failoverToNewActiveCluster(ctx, ns.Name) // B promoted while holding A's artifact
	fp.Disable()
	wg.Wait()

	if res.err == nil && res.status == commonsr.StatusConfirmed {
		s.requireConfirmedSafe(ctx, ns.ID, wfID, res.runID)
		s.Equal(res.runID, s.currentRun(ctx, 1, ns.Name, wfID), "ConfirmedOnActive: the new active has it as current")
	}
}

// (4) S1 window: frozen after commit, before the first barrier round trip; failover happens. The
// old active can never confirm X (B is active and never pulls); the client is never told CONFIRMED.
func (s *SyncReplicationTestSuite) TestFP_AfterCommitBeforeEnsureFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "fp-s1-"+uuid.NewString(), uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	// The held first workflow task is a barrier retrier of its own: keep the passive down through the
	// window, otherwise it gets X onto B before the failover (legitimately CONFIRMED, not S1).
	up := s.passiveDown(1, ns.ID, false)
	fp := injectFP(s, 0, ns.ID, syncreplication.ActiveAfterCommitBeforeEnsure)
	blocked := fp.Block()

	var res syncStartResult
	var wg sync.WaitGroup
	wg.Go(func() { res = s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 2000) })
	s.Require().NoError(blocked(ctx))
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	fp.Disable()
	wg.Wait()
	s.Require().Error(res.err, "S1: X can't be confirmed once B is active without it")
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.False(exists, "G5: the promoted cluster never pulled X")

	retry := s.syncStart(ctx, 1, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err)
	s.NotEqual(x, retry.runID)
	s.Equal(0, s.wftStarts(ctx, 0, ns.Name, wfID, x), "X never ran")
}

// (6) Crash/deadline between "B confirmed" and "A recorded it", and between "barrier resolved" and
// "client told". Both resolve on retry to the same run, CONFIRMED.
func (s *SyncReplicationTestSuite) TestFP_AfterOKBeforeCacheAndBeforeReply() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "fp-okcache-"+uuid.NewString(), uuid.NewString()
	injectFP(s, 0, ns.ID, syncreplication.ActiveAfterOKBeforeCache).Return(errors.New("failpoint: crash before recording OK"), failpoint.Once)
	// DeadlineExceeded: a reply lost at the edge. (An Unavailable is retried inside the server, which
	// dedupes and confirms — also correct, but then the client never sees the loss.)
	injectFP(s, 0, ns.ID, syncreplication.ActiveBeforeReply).Return(serviceerror.NewDeadlineExceeded("failpoint: reply lost"), failpoint.Once)

	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().Error(r.err, "the reply was lost")
	retry := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.requireConfirmedSafe(ctx, ns.ID, wfID, retry.runID)
}

// (7) A released workflow task is frozen right before dispatch; meanwhile the namespace fails over.
// The run must run exactly once — on the new active.
func (s *SyncReplicationTestSuite) TestFP_GateBeforeDispatchFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "fp-dispatch-" + uuid.NewString()
	fp := injectFP(s, 0, ns.ID, syncreplication.GateBeforeDispatch)
	blocked := fp.Block()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().NoError(blocked(ctx))
	s.failoverToNewActiveCluster(ctx, ns.Name)
	fp.Disable()

	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, 2*time.Minute)
	s.Equal(r.runID, task.GetWorkflowExecution().GetRunId())
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 3*time.Second), "the old active never dispatches after failover")
}

// (8) Check-then-act in RecordWorkflowTaskStarted: confirmed out of lock, frozen before the in-
// transaction re-check, namespace fails over. No workflow task starts on the old active.
func (s *SyncReplicationTestSuite) TestFP_WFTBetweenPreGateAndRecord() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "fp-wftgate-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err))
	x := s.currentRun(ctx, 0, ns.Name, wfID)

	fp := injectFP(s, 0, ns.ID, syncreplication.WFTBetweenPreGateAndRecord, failpointtest.MayNotFire())
	blocked := fp.Block()
	up() // the held transfer task confirms and pushes; drop the cache so the record-started re-check must re-confirm
	syncreplication.ResetConfirmedCacheForTest()
	var task *workflowservice.PollWorkflowTaskQueueResponse
	var wg sync.WaitGroup
	wg.Go(func() { task = s.pollWFT(ctx, 0, ns.Name, tq, 40*time.Second) })
	bctx, bcancel := context.WithTimeout(ctx, 30*time.Second)
	if err := blocked(bctx); err == nil {
		s.failoverToNewActiveCluster(ctx, ns.Name)
		fp.Disable()
		wg.Wait()
		s.Nil(task, "no workflow task starts on the old active after failover")
		s.NotNil(s.pollWFTEventually(ctx, 1, ns.Name, tq, 2*time.Minute))
		s.Equal(0, s.wftStartsAtVersion(ctx, 1, ns.Name, wfID, x, 1), "no workflow task of X started at the old active's version")
	} else {
		fp.Disable() // the in-memory confirmation was re-established before the poll: the window wasn't hit
		wg.Wait()
	}
	bcancel()
}

// (10) Stale namespace view: B's namespace updates are frozen while the namespace fails over to B,
// so B still believes it is passive. A late barrier for X reaches B: it pulls and applies (allowed:
// its own view says passive). After B notices the promotion, X runs exactly once — on B.
func (s *SyncReplicationTestSuite) TestFP_StaleViewOnPromotedCluster() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "fp-staleview-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err))
	x := s.currentRun(ctx, 0, ns.Name, wfID)

	refresh := failpointtest.Inject(s.T(), testcore.FailpointRegistry(s.clusters[1]), nsregistry.RefreshPause)
	refreshBlocked := refresh.Block()
	_, err := s.clusters[0].FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: ns.Name, ReplicationConfig: replicationConfigActive(s.clusters[1].ClusterName()),
	})
	s.Require().NoError(err)
	s.Require().NoError(refreshBlocked(ctx), "B's namespace view is now frozen (stale: still passive)")
	up()

	resp, err := s.clusters[1].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId: ns.ID, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}, ArchetypeId: chasm.WorkflowArchetypeID,
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
		RequesterCluster:    s.clusters[0].ClusterName(),
	})
	s.Require().NoError(err)
	s.Equal(enumsspb.ENSURE_REPLICATED_RESULT_OK, resp.GetResult(), "stale (passive) view: B pulls X and confirms it")
	refresh.Disable()

	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, 2*time.Minute)
	s.Equal(x, task.GetWorkflowExecution().GetRunId(), "X runs on B once B notices the promotion")
	s.Equal(0, s.wftStartsAtVersion(ctx, 1, ns.Name, wfID, x, 1), "X never ran on the old active (no task started at A's version)")
}

// ---------------------------------------------------------------- planted bugs (negative controls)
// Each planted switch disables one design rule; the same oracle used above must catch it.

// G2: OK for a zombie. Oracle: "OK only for the current non-zombie run".
func (s *SyncReplicationTestSuite) TestPlanted_SkipZombieCheckIsCaught() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns, wfID, x, y := s.zombieOnPassive(ctx)
	_ = y
	req := &adminservice.EnsureReplicatedRequest{
		NamespaceId: ns.ID, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}, ArchetypeId: chasm.WorkflowArchetypeID,
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
		RequesterCluster:    s.clusters[1].ClusterName(),
	}
	resp, err := s.clusters[0].AdminClient().EnsureReplicated(ctx, req)
	s.Require().NoError(err)
	s.NotEqual(enumsspb.ENSURE_REPLICATED_RESULT_OK, resp.GetResult(), "baseline: a zombie is never OK")

	injectFP(s, 0, ns.ID, syncreplication.PlantedSkipZombieCheck).On()
	resp, err = s.clusters[0].AdminClient().EnsureReplicated(ctx, req)
	s.Require().NoError(err)
	s.Equal(enumsspb.ENSURE_REPLICATED_RESULT_OK, resp.GetResult(), "CAUGHT: planted G2 bug answers OK for a zombie")
}

// zombieOnPassive builds X as a zombie on cluster 0: X started on A unconfirmed (stream blocked),
// failover to B, Y started on B (confirmed => current on A, X terminated/zombie there).
func (s *SyncReplicationTestSuite) zombieOnPassive(ctx context.Context) (bufferedEventsNamespace, string, string, string) {
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "planted-zombie-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err))
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	y := s.syncStart(ctx, 1, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(y.err)
	s.Require().Equal(y.runID, s.currentRun(ctx, 0, ns.Name, wfID))
	return ns, wfID, x, y.runID
}

// G1: delete on NotFound. Oracle: TestNotFoundNeverDeletes' "the passive keeps its copy".
func (s *SyncReplicationTestSuite) TestPlanted_DeleteOnNotFoundIsCaught() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	wfID := "planted-nf-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), s.newTQ(), "fail", 5000)
	s.Require().NoError(r.err)
	_, err := s.clusters[0].AdminClient().DeleteWorkflowExecution(ctx, &adminservice.DeleteWorkflowExecutionRequest{
		Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	s.Require().NoError(err)
	injectFP(s, 1, ns.ID, syncreplication.PlantedDeleteOnNotFound).On()
	_, err = s.clusters[1].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId: ns.ID, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}, ArchetypeId: chasm.WorkflowArchetypeID,
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1000},
		RequesterCluster:    s.clusters[0].ClusterName(),
	})
	s.Require().NoError(err)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, r.runID)
	s.False(exists, "CAUGHT: planted G1 bug deleted the passive's copy of a CONFIRMED run")
}

// G5: pull while active. Oracle: TestActiveReceiverNeverPulls' NOT_ACTIVE.
func (s *SyncReplicationTestSuite) TestPlanted_PullWhenActiveIsCaught() {
	ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	injectFP(s, 0, ns.ID, syncreplication.PlantedPullWhenActive).On()
	// Isolate G5: the requester (cluster 1) is not active in cluster 0's view, so requesterActiveCheck
	// would refuse first; switch it off too.
	injectFP(s, 0, ns.ID, syncreplication.PlantedSkipRequesterActiveCheck).On()
	resp, err := s.clusters[0].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId: ns.ID, Execution: &commonpb.WorkflowExecution{WorkflowId: "missing-" + uuid.NewString(), RunId: uuid.NewString()},
		ArchetypeId:         chasm.WorkflowArchetypeID,
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
		RequesterCluster:    s.clusters[1].ClusterName(),
	})
	s.Require().NoError(err)
	s.NotEqual(enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, resp.GetResult(), "CAUGHT: planted G5 bug pulled while active")
}

// G4: dedupe without barrier. Oracle: ConfirmedTwoCopies (a CONFIRMED run must exist on B).
func (s *SyncReplicationTestSuite) TestPlanted_DedupeSkipsBarrierIsCaught() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "planted-dedupe-"+uuid.NewString(), uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	defer s.passiveDown(1, ns.ID, false)()
	r := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err))
	injectFP(s, 0, ns.ID, syncreplication.PlantedDedupeSkipsBarrier).On()
	again := s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 300)
	s.Require().NoError(again.err)
	s.Equal(commonsr.StatusConfirmed, again.status)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, again.runID)
	s.False(exists, "CAUGHT: planted G4 bug reported CONFIRMED for a run the passive doesn't have (ConfirmedTwoCopies)")
}

// Core hold: gate always releases. Oracle: "held while unconfirmed" (NoOrphanEffects).
func (s *SyncReplicationTestSuite) TestPlanted_GateAlwaysReleaseIsCaught() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "planted-gate-" + uuid.NewString()
	s.blockReplicationForWorkflow(1, wfID)
	defer s.passiveDown(1, ns.ID, false)()
	injectFP(s, 0, ns.ID, syncreplication.PlantedGateAlwaysRelease).On()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 300)
	s.Require().True(commonsr.IsUnconfirmedError(r.err))
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, task.GetWorkflowExecution().GetRunId())
	s.False(exists, "CAUGHT: planted hold bug dispatched a workflow task the passive doesn't have (NoOrphanEffects)")
}

// G15: narrow pull. Oracle: requireConfirmedSafe on the previous run (ConfirmedTwoCopies).
func (s *SyncReplicationTestSuite) TestPlanted_NarrowPullIsCaught() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	// The switch is checked on the passive (cluster 1) for the scenario's namespace; inject it once
	// the namespace exists, before the second start.
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "planted-narrow-" + uuid.NewString()
	first := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(first.err)
	x := first.runID
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.blockReplicationForWorkflow(1, wfID)
	// G20 would get X's close confirmed (pulled) on its own; keep X's close unconfirmed on B so the
	// G15 scenario (B's copy of X still open when Y arrives) stays reachable.
	xDown := injectFP(s, 1, ns.ID, syncreplication.PassiveEnsure.Before(), failpointtest.MayNotFire())
	xDown.Return(serviceerror.NewUnavailable("failpoint: X's close unconfirmed"),
		failpoint.When(func(r *historyservice.EnsureReplicatedRequest) bool { return r.GetExecution().GetRunId() == x }))
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: task, Commands: []*commandpb.Command{completeWorkflowCommand()}})
	injectFP(s, 1, ns.ID, syncreplication.PlantedNarrowPull).On()

	y := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(y.err)
	exists, state, status := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
	s.True(exists)
	caught := state == enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE || status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	s.True(caught, "CAUGHT: with the narrow pull, B zombified/terminated its stale copy of confirmed run X (state=%v status=%v)", state, status)
}

func replicationConfigActive(cluster string) *replicationpb.NamespaceReplicationConfig {
	return &replicationpb.NamespaceReplicationConfig{ActiveClusterName: cluster}
}

// activeOnlyConfirm: the passive's OK arrives, but the active is demoted before it replies. The
// demoted cluster must answer ReplicationUnconfirmed, never CONFIRMED; a retry on the new active
// resolves to the same run, CONFIRMED.
func (s *SyncReplicationTestSuite) TestFP_DemotedWhileWaitingNeverConfirms() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID, reqID := "fp-demoted-"+uuid.NewString(), uuid.NewString()
	defer s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationEnsureRPCTimeout, time.Minute)()
	fp := injectFP(s, 0, ns.ID, syncreplication.ActiveAfterOKBeforeCache)
	blocked := fp.Block()

	var res syncStartResult
	var wg sync.WaitGroup
	wg.Go(func() { res = s.syncStart(ctx, 0, ns.Name, wfID, reqID, tq, "fail", 60_000) })
	s.Require().NoError(blocked(ctx), "B confirmed; A is frozen before recording it")
	s.failoverToNewActiveCluster(ctx, ns.Name)
	fp.Disable()
	wg.Wait()
	s.Require().Error(res.err, "a demoted cluster never replies CONFIRMED")
	s.True(commonsr.IsUnconfirmedError(res.err), "%v", res.err)

	x := s.currentRun(ctx, 1, ns.Name, wfID)
	retry := s.syncStart(ctx, 1, ns.Name, wfID, reqID, tq, "fail", 5000)
	s.Require().NoError(retry.err)
	s.Equal(x, retry.runID, "the retry on the new active dedupes to the same run")
	s.Equal(commonsr.StatusConfirmed, retry.status)
	s.requireConfirmedSafe(ctx, ns.ID, wfID, x)
}
