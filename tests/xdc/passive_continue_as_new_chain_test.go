package xdc

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/tests/testcore"
)

type passiveContinueAsNewChainSuite struct {
	xdcBaseSuite
}

func TestPassiveContinueAsNewChainSuite(t *testing.T) {
	t.Parallel()
	suite.Run(t, new(passiveContinueAsNewChainSuite))
}

func (s *passiveContinueAsNewChainSuite) SetupSuite() {
	s.enableTransitionHistory = true
	s.setupSuite()
}

func (s *passiveContinueAsNewChainSuite) SetupTest() {
	s.setupTest()
}

func (s *passiveContinueAsNewChainSuite) TearDownSuite() {
	s.tearDownSuite()
}

// wedgedPassive is a passive cluster left in the 2026-12-24 s-a7009 incident state for chain
// P1 -> P2 -> P3 -> P4: P3 exists without a current record, P2 is a RUNNING stub built from its first
// event batch and is the current run, and P4 is missing. A closed child of P2 has asked for a resend of
// P2 at least once.
type wedgedPassive struct {
	ctx             context.Context
	active, passive *testcore.TestCluster
	nsName          string
	parentTV        *testvars.TestVars
	workflowID      string
	p2, p4          string
	describe        func(cluster *testcore.TestCluster, wid, rid string) (*persistencespb.WorkflowMutableState, error)
	forceReplicate  func(wid, rid string)
	// continueLatestRunAsNew makes a running P4 continue as new on the active cluster and returns the
	// new run's ID.
	continueLatestRunAsNew func() string
	// completeRun completes the given running run on the active cluster.
	completeRun func(runID string)
	capture     *metricstest.Capture
	applyErrors func() []string
	// latestRunDeliveries counts replication tasks for P4 that the passive executed, duplicates included,
	// not counting those that stored P4 for latestRunStoredNonCurrent.
	latestRunDeliveries func() int
}

// chainOptions shapes the chain that buildWedgedPassive runs on the active cluster.
type chainOptions struct {
	// latestRunRunning leaves P4 running and idle instead of completing it.
	latestRunRunning bool
	// latestRunStoredNonCurrent stores the completed P4 on the passive, with all of its state but no
	// current record, before P2 becomes current. See storeLatestRunNonCurrent.
	latestRunStoredNonCurrent bool
	// When holdLatestRun is set, the active cluster's first conversion of a P4 replication task closes
	// latestRunHeld, waits until holdLatestRun is closed, and then sends its result to latestRunConverted,
	// which needs a buffer of one.
	holdLatestRun, latestRunHeld chan struct{}
	latestRunConverted           chan *replicationspb.ReplicationTask
	// While gateLaterRuns is true, the active cluster drops every other replication task for P4 and
	// later runs and counts it in droppedLaterRunTasks, so the held P4 task is the only way they reach
	// the passive.
	gateLaterRuns        *atomic.Bool
	droppedLaterRunTasks *atomic.Int32
}

// TestOutOfOrderChainRunningStubBecomesCurrent reproduces the 2026-12-24 s-a7009 incident. The passive
// receives a continue-as-new chain out of order: first a closed run that has a successor, then an
// earlier run whose replication carries the next run's first event batch. The passive builds a
// RUNNING stub of that next run from only that batch and makes it current. Later applies of the stub's
// run carry its successor, which already exists on the passive. They skip creating it, so the stub
// converges. Without a latest-run request, the passive keeps the stub's run as current and lacks P4.
func (s *passiveContinueAsNewChainSuite) TestOutOfOrderChainRunningStubBecomesCurrent() {
	t := s.T()
	w := s.buildWedgedPassive(chainOptions{})
	w.forceReplicate(w.workflowID, w.p2)
	w.requireP2Converges(t)

	current, err := w.describe(w.passive, w.workflowID, "")
	require.NoError(t, err)
	require.Equal(t, w.p2, current.GetExecutionState().GetRunId())
	_, err = w.describe(w.passive, w.workflowID, w.p4)
	var notFound *serviceerror.NotFound
	require.ErrorAs(t, err, &notFound)
}

// TestOutOfOrderChainRequestsLatestRun checks that the passive asks the active cluster for the chain's
// latest run after an apply skips an existing successor, and that the latest run becomes current.
func (s *passiveContinueAsNewChainSuite) TestOutOfOrderChainRequestsLatestRun() {
	t := s.T()
	t.Cleanup(s.clusters[1].OverrideDynamicConfig(t, dynamicconfig.EnableLatestRunReplicationRequest, true))
	w := s.buildWedgedPassive(chainOptions{})
	w.forceReplicate(w.workflowID, w.p2)
	w.requireP2Converges(t)

	activeP4, err := w.describe(w.active, w.workflowID, w.p4)
	require.NoError(t, err)
	await.Require(w.ctx, t, func(t *await.T) {
		current, err := w.describe(w.passive, w.workflowID, "")
		t.Require().NoError(err)
		t.Require().Equal(w.p4, current.GetExecutionState().GetRunId())
		t.Require().Equal(activeP4.GetExecutionState().GetStatus(), current.GetExecutionState().GetStatus())
		t.Require().Equal(activeP4.GetNextEventId(), current.GetNextEventId())
	}, replicationWaitTime, replicationCheckInterval)
	require.NotEmpty(t, w.capture.SnapshotMetric(metrics.LatestRunReplicationRequestAttempts.Name()))
	require.Empty(t, w.capture.SnapshotMetric(metrics.LatestRunReplicationRequestFailures.Name()))
}

// TestOutOfOrderLiveChainRequestsLatestRun covers a chain whose latest run is still running and idle on
// the active cluster, so no further replication of it is generated. After the latest-run request, the
// passive holds that run as current and running, so after a failover a start with the same workflow ID
// is rejected.
func (s *passiveContinueAsNewChainSuite) TestOutOfOrderLiveChainRequestsLatestRun() {
	t := s.T()
	t.Cleanup(s.clusters[1].OverrideDynamicConfig(t, dynamicconfig.EnableLatestRunReplicationRequest, true))
	w := s.buildWedgedPassive(chainOptions{latestRunRunning: true})
	w.forceReplicate(w.workflowID, w.p2)
	w.requireP2Converges(t)

	activeP4, err := w.describe(w.active, w.workflowID, w.p4)
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, activeP4.GetExecutionState().GetStatus())
	await.Require(w.ctx, t, func(t *await.T) {
		current, err := w.describe(w.passive, w.workflowID, "")
		t.Require().NoError(err)
		t.Require().Equal(w.p4, current.GetExecutionState().GetRunId())
		t.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, current.GetExecutionState().GetStatus())
		t.Require().Equal(activeP4.GetNextEventId(), current.GetNextEventId())
	}, replicationWaitTime, replicationCheckInterval)

	s.failover(w.nsName, 0, w.passive.ClusterName(), 2)
	_, err = w.passive.FrontendClient().StartWorkflowExecution(w.ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:    w.nsName,
		RequestId:    uuid.NewString(),
		WorkflowId:   w.workflowID,
		WorkflowType: w.parentTV.WorkflowType(),
		TaskQueue:    w.parentTV.TaskQueue(),
	})
	var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
	require.ErrorAs(t, err, &alreadyStarted)
	require.Equal(t, w.p4, alreadyStarted.RunId)
}

// TestOutOfOrderLiveChainContinuesAsNewDuringRequest covers P4 continuing as new to P5 after the active
// cluster generated the latest-run task for P4 but before it converted and sent the task. Every other
// replication task for P4 and P5 is dropped until the held task has applied, so only the held task can
// bring P5 to the passive. The passive receives the closed P4 with P5's first event batch and builds
// P5 from that batch as the current run. P5's own replication then brings P5's final state.
func (s *passiveContinueAsNewChainSuite) TestOutOfOrderLiveChainContinuesAsNewDuringRequest() {
	t := s.T()
	t.Cleanup(s.clusters[1].OverrideDynamicConfig(t, dynamicconfig.EnableLatestRunReplicationRequest, true))
	hold, held, converted := make(chan struct{}), make(chan struct{}), make(chan *replicationspb.ReplicationTask, 1)
	release := sync.OnceFunc(func() { close(hold) })
	t.Cleanup(release)
	var gateLaterRuns atomic.Bool
	var droppedLaterRunTasks atomic.Int32
	gateLaterRuns.Store(true)
	w := s.buildWedgedPassive(chainOptions{
		latestRunRunning:     true,
		holdLatestRun:        hold,
		latestRunHeld:        held,
		latestRunConverted:   converted,
		gateLaterRuns:        &gateLaterRuns,
		droppedLaterRunTasks: &droppedLaterRunTasks,
	})
	w.forceReplicate(w.workflowID, w.p2)
	select {
	case <-held:
	case <-w.ctx.Done():
		t.Fatal("the active cluster never converted a P4 replication task")
	}

	p5 := w.continueLatestRunAsNew()
	release()
	select {
	case task := <-converted:
		// The held task was converted after P4 continued as new, so it carries P5's first event batch.
		artifact := task.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
		require.Equal(t, p5, artifact.GetNewRunInfo().GetRunId())
	case <-w.ctx.Done():
		t.Fatal("the held P4 replication task was never converted")
	}
	w.requireP2Converges(t)

	// Only the held task has reached the passive: P4 is closed there and P5 holds just its first batch.
	activeP5, err := w.describe(w.active, w.workflowID, p5)
	require.NoError(t, err)
	await.Require(w.ctx, t, func(t *await.T) {
		t.Require().Positive(droppedLaterRunTasks.Load(), "the live replication of P4's continue-as-new was not dropped yet")
		current, err := w.describe(w.passive, w.workflowID, "")
		t.Require().NoError(err)
		t.Require().Equal(p5, current.GetExecutionState().GetRunId())
		t.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, current.GetExecutionState().GetStatus())
		t.Require().LessOrEqual(current.GetNextEventId(), activeP5.GetNextEventId())
		passiveP4, err := w.describe(w.passive, w.workflowID, w.p4)
		t.Require().NoError(err)
		t.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, passiveP4.GetExecutionState().GetStatus())
	}, replicationWaitTime, replicationCheckInterval)

	// Release P5's own replication and complete P5; its final state reaches the passive.
	gateLaterRuns.Store(false)
	w.completeRun(p5)
	activeP5, err = w.describe(w.active, w.workflowID, p5)
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, activeP5.GetExecutionState().GetStatus())
	await.Require(w.ctx, t, func(t *await.T) {
		current, err := w.describe(w.passive, w.workflowID, "")
		t.Require().NoError(err)
		t.Require().Equal(p5, current.GetExecutionState().GetRunId())
		t.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, current.GetExecutionState().GetStatus())
		t.Require().Equal(activeP5.GetNextEventId(), current.GetNextEventId())
	}, replicationWaitTime, replicationCheckInterval)
}

// TestOutOfOrderChainWithStoredLatestRunKeepsStubRunCurrent covers a passive that already holds the
// completed P4, with all of its state, as a non-current run when P2 becomes current. P2 converges and the
// latest-run request runs, but P4's replication is a duplicate, so nothing moves the current record:
// P2 stays the current run. This is a known gap of the request (fix-design.md, Decision 1). When the
// request learns to move the current record to a stored newer run, this test should expect P4.
func (s *passiveContinueAsNewChainSuite) TestOutOfOrderChainWithStoredLatestRunKeepsStubRunCurrent() {
	t := s.T()
	t.Cleanup(s.clusters[1].OverrideDynamicConfig(t, dynamicconfig.EnableLatestRunReplicationRequest, true))
	w := s.buildWedgedPassive(chainOptions{latestRunStoredNonCurrent: true})
	w.forceReplicate(w.workflowID, w.p2)
	w.requireP2Converges(t)
	await.Require(w.ctx, t, func(t *await.T) {
		t.Require().NotEmpty(w.capture.SnapshotMetric(metrics.LatestRunReplicationRequestAttempts.Name()))
		t.Require().Positive(w.latestRunDeliveries(), "the requested P4 replication has not reached the passive")
	}, replicationWaitTime, replicationCheckInterval)
	require.Empty(t, w.capture.SnapshotMetric(metrics.LatestRunReplicationRequestFailures.Name()))

	current, err := w.describe(w.passive, w.workflowID, "")
	require.NoError(t, err)
	require.Equal(t, w.p2, current.GetExecutionState().GetRunId())
	activeP4, err := w.describe(w.active, w.workflowID, w.p4)
	require.NoError(t, err)
	passiveP4, err := w.describe(w.passive, w.workflowID, w.p4)
	require.NoError(t, err)
	require.Equal(t, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, passiveP4.GetExecutionState().GetState())
	require.Equal(t, activeP4.GetExecutionState().GetStatus(), passiveP4.GetExecutionState().GetStatus())
	require.Equal(t, activeP4.GetNextEventId(), passiveP4.GetNextEventId())
}

// TestWedgedPassiveRecoversAfterLatestRunReplicated checks the production mitigation on code without a
// fix: force-replicating the chain's latest run makes it current and suppresses the stub, after which
// the stub's run is no longer current and applies through the zombie path, which skips the existing
// successor.
func (s *passiveContinueAsNewChainSuite) TestWedgedPassiveRecoversAfterLatestRunReplicated() {
	t := s.T()
	w := s.buildWedgedPassive(chainOptions{})
	w.forceReplicate(w.workflowID, w.p4)
	await.Require(w.ctx, t, func(t *await.T) {
		current, err := w.describe(w.passive, w.workflowID, "")
		t.Require().NoError(err)
		t.Require().Equal(w.p4, current.GetExecutionState().GetRunId())
		stub, err := w.describe(w.passive, w.workflowID, w.p2)
		t.Require().NoError(err)
		t.Require().NotEqual(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, stub.GetExecutionState().GetState())
	}, replicationWaitTime, replicationCheckInterval)
	w.forceReplicate(w.workflowID, w.p2)
	w.requireP2Converges(t)
	current, err := w.describe(w.passive, w.workflowID, "")
	require.NoError(t, err)
	require.Equal(t, w.p4, current.GetExecutionState().GetRunId())
}

// buildWedgedPassive runs the chain on the active cluster and leaves the passive in the incident state.
func (s *passiveContinueAsNewChainSuite) buildWedgedPassive(opts chainOptions) *wedgedPassive {
	t := s.T()
	ctx := testcore.NewContext(t.Context())
	active, passive := s.clusters[0], s.clusters[1]

	nsName := s.createNamespaceInCluster0(true)
	describeNS, err := active.FrontendClient().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: nsName})
	require.NoError(t, err)
	nsID := describeNS.GetNamespaceInfo().GetId()

	parentTV := testvars.New(t).WithTaskQueueNumber(1)
	childTV := testvars.New(t).WithWorkflowIDNumber(2).WithTaskQueueNumber(2)
	workflowID := parentTV.WorkflowID()
	poller := taskpoller.New(t, active.FrontendClient(), nsName)

	continueAsNew := []*commandpb.Command{{
		CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
			ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
				WorkflowType: parentTV.WorkflowType(), TaskQueue: parentTV.TaskQueue(),
			},
		},
	}}
	complete := []*commandpb.Command{{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	}}
	startChild := []*commandpb.Command{{
		CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
			StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
				WorkflowId: childTV.WorkflowID(), WorkflowType: childTV.WorkflowType(),
				TaskQueue: childTV.TaskQueue(), ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
			},
		},
	}}
	// handle polls one workflow task from tv's task queue, answers it, and returns the task's run ID.
	handle := func(tv *testvars.TestVars, commands func(*workflowservice.PollWorkflowTaskQueueResponse) []*commandpb.Command) string {
		t.Helper()
		var runID string
		_, err := poller.PollAndHandleWorkflowTask(tv, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			runID = task.GetWorkflowExecution().GetRunId()
			return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: commands(task)}, nil
		})
		require.NoError(t, err)
		return runID
	}
	fixed := func(commands []*commandpb.Command) func(*workflowservice.PollWorkflowTaskQueueResponse) []*commandpb.Command {
		return func(*workflowservice.PollWorkflowTaskQueueResponse) []*commandpb.Command { return commands }
	}

	// Run P1 -> P2 -> P3 -> P4 on the active cluster only. P2 starts child C and continues as new after
	// recording C's completion, as the incident's parent did at events 42 and 188.
	start, err := active.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: nsName, RequestId: parentTV.RequestID(), WorkflowId: workflowID,
		WorkflowType: parentTV.WorkflowType(), TaskQueue: parentTV.TaskQueue(),
	})
	require.NoError(t, err)
	p1 := start.GetRunId()
	require.Equal(t, p1, handle(parentTV, fixed(continueAsNew)))
	p2 := handle(parentTV, fixed(startChild))
	childRunID := handle(childTV, fixed(complete))
	for {
		hasChildCompleted := false
		runID := handle(parentTV, func(task *workflowservice.PollWorkflowTaskQueueResponse) []*commandpb.Command {
			hasChildCompleted = slices.ContainsFunc(task.GetHistory().GetEvents(), func(event *historypb.HistoryEvent) bool {
				return event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED
			})
			if hasChildCompleted {
				return continueAsNew
			}
			return nil
		})
		require.Equal(t, p2, runID)
		if hasChildCompleted {
			break
		}
	}
	p3 := handle(parentTV, fixed(continueAsNew))
	p4Commands := complete
	if opts.latestRunRunning {
		p4Commands = nil
	}
	p4 := handle(parentTV, fixed(p4Commands))
	require.Len(t, map[string]struct{}{p1: {}, p2: {}, p3: {}, p4: {}}, 4)
	t.Logf("chain on active: P1=%s P2=%s P3=%s P4=%s, child run=%s", p1, p2, p3, p4, childRunID)

	describe := func(cluster *testcore.TestCluster, wid, rid string) (*persistencespb.WorkflowMutableState, error) {
		resp, err := cluster.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: nsName, Archetype: chasm.WorkflowArchetype,
			Execution: &commonpb.WorkflowExecution{WorkflowId: wid, RunId: rid},
		})
		return resp.GetDatabaseMutableState(), err
	}
	requireMissing := func(t require.TestingT, cluster *testcore.TestCluster, wid, rid string) {
		_, err := describe(cluster, wid, rid)
		var notFound *serviceerror.NotFound
		require.ErrorAs(t, err, &notFound, "expected %s/%q to be missing", wid, rid)
	}

	// Add the passive only after the chain is closed, so nothing of it is live-replicated.
	s.waitForClusterSynced()
	s.updateNamespaceClusters(nsName, 0, s.clusters)
	for _, rid := range []string{"", p1, p2, p3, p4} {
		requireMissing(t, passive, workflowID, rid)
	}
	requireMissing(t, passive, childTV.WorkflowID(), childRunID)

	// Shape artifacts on the active to match what the incident's passive received:
	//   - P3 arrives without its successor P4 (s-a7009 had 50bb23df but never db6de1bf).
	//   - The child's close is not marked acked, so the passive verifies it against its parent.
	isEarlierRun := func(runID string) bool { return runID == p1 || runID == p2 || runID == p3 }
	var holdOnce, firstP3Artifact sync.Once
	t.Cleanup(active.InjectHook(t, testhooks.NewHook(
		testhooks.HistoryReplicationTaskConversionInterceptor,
		func(task tasks.Task, convert func() (*replicationspb.ReplicationTask, error)) (*replicationspb.ReplicationTask, error) {
			if opts.holdLatestRun != nil && task.GetWorkflowID() == workflowID && task.GetRunID() == p4 {
				isHeldTask := false
				holdOnce.Do(func() {
					close(opts.latestRunHeld)
					<-opts.holdLatestRun
					isHeldTask = true
				})
				if isHeldTask {
					result, err := convert()
					opts.latestRunConverted <- result
					return result, err
				}
			}
			if opts.gateLaterRuns != nil && opts.gateLaterRuns.Load() &&
				task.GetWorkflowID() == workflowID && !isEarlierRun(task.GetRunID()) {
				opts.droppedLaterRunTasks.Add(1)
				return nil, nil
			}
			result, err := convert()
			artifact := result.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
			if err != nil || artifact == nil {
				return result, err
			}
			switch {
			case task.GetWorkflowID() == workflowID && task.GetRunID() == p3:
				if !opts.latestRunStoredNonCurrent {
					artifact.NewRunInfo = nil
					break
				}
				// See storeLatestRunNonCurrent: only P3's first artifact loses its successor, and it also
				// loses its transition history.
				firstP3Artifact.Do(func() {
					artifact.NewRunInfo = nil
					artifact.GetSyncWorkflowStateSnapshotAttributes().GetState().GetExecutionInfo().TransitionHistory = nil
				})
			case task.GetWorkflowID() == childTV.WorkflowID():
				artifact.IsCloseTransferTaskAcked = false
			default:
			}
			return result, err
		},
	), namespace.ID(nsID)))

	// Record replication apply errors for the parent workflow on the passive, and count P4 tasks the
	// passive executed, duplicates included.
	var applyErrorsMu sync.Mutex
	var applyErrors []string
	var latestRunDeliveries atomic.Int32
	t.Cleanup(passive.InjectHook(t, testhooks.NewHook(
		testhooks.HistoryReplicationTaskInterceptor,
		func(task *replicationspb.ReplicationTask, execute func() error) error {
			err := execute()
			wid, rid := task.GetSyncVersionedTransitionTaskAttributes().GetWorkflowId(), task.GetSyncVersionedTransitionTaskAttributes().GetRunId()
			if verify := task.GetVerifyVersionedTransitionTaskAttributes(); verify != nil {
				wid, rid = verify.GetWorkflowId(), verify.GetRunId()
			}
			if err != nil && wid == workflowID {
				applyErrorsMu.Lock()
				applyErrors = append(applyErrors, rid+": "+err.Error())
				applyErrorsMu.Unlock()
			}
			if wid == workflowID && rid == p4 {
				latestRunDeliveries.Add(1)
			}
			return err
		},
	), testhooks.GlobalScope))

	captureHandler, ok := passive.Host().GetMetricsHandler().(*metricstest.CaptureHandler)
	require.True(t, ok, "passive metrics handler does not support capture")
	capture := captureHandler.StartCapture()
	t.Cleanup(func() { captureHandler.StopCapture(capture) })

	forceReplicate := func(wid, rid string) {
		t.Helper()
		_, err := active.HistoryClient().GenerateLastHistoryReplicationTasks(ctx, &historyservice.GenerateLastHistoryReplicationTasksRequest{
			NamespaceId: nsID,
			Execution:   &commonpb.WorkflowExecution{WorkflowId: wid, RunId: rid},
			ArchetypeId: chasm.WorkflowArchetypeID,
		})
		require.NoError(t, err)
	}

	// Step 1: the successor P3 lands first. It is closed and has a successor, so it is stored without
	// a current record.
	forceReplicate(workflowID, p3)
	await.Require(ctx, t, func(t *await.T) {
		ms, err := describe(passive, workflowID, p3)
		t.Require().NoError(err)
		t.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, ms.GetExecutionState().GetStatus())
	}, replicationWaitTime, replicationCheckInterval)
	requireMissing(t, passive, workflowID, "")
	requireMissing(t, passive, workflowID, p4)
	var storedLatestRunDeliveries int32
	if opts.latestRunStoredNonCurrent {
		storeLatestRunNonCurrent(ctx, t, describe, forceReplicate, active, passive, workflowID, p3, p4)
		requireMissing(t, passive, workflowID, "")
		storedLatestRunDeliveries = latestRunDeliveries.Load()
	}

	// Step 2: the earlier run P1 lands with P2's first event batch. The passive builds a RUNNING stub
	// for P2 and, with no current record, makes it current.
	forceReplicate(workflowID, p1)
	await.Require(ctx, t, func(t *await.T) {
		ms, err := describe(passive, workflowID, p2)
		t.Require().NoError(err)
		t.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, ms.GetExecutionState().GetStatus())
		// Only the first event batch is present (the incident's stub had events 1-2).
		t.Require().LessOrEqual(ms.GetNextEventId(), int64(3))
		current, err := describe(passive, workflowID, "")
		t.Require().NoError(err)
		t.Require().Equal(p2, current.GetExecutionState().GetRunId())
	}, replicationWaitTime, replicationCheckInterval)
	stub, err := describe(passive, workflowID, p2)
	require.NoError(t, err)
	t.Logf("passive now has the incident state: P2 is a RUNNING stub (nextEventId=%d) and the current run; P3 exists non-current", stub.GetNextEventId())

	// Step 3: the child lands closed; its standby close verification asks for a resend of P2.
	t.Cleanup(passive.OverrideDynamicConfig(t, dynamicconfig.MaxLocalParentWorkflowVerificationDuration, 0))
	forceReplicate(childTV.WorkflowID(), childRunID)
	await.Require(ctx, t, func(t *await.T) {
		t.Require().NotEmpty(capture.SnapshotMetric(metrics.ParentWorkflowResendAttempts.Name()), "no parent resend attempt on the passive yet")
	}, replicationWaitTime, replicationCheckInterval)

	continueLatestRunAsNew := func() string {
		t.Helper()
		_, err := active.FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
			Namespace:         nsName,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: p4},
			SignalName:        "continue-as-new",
			Identity:          "test",
		})
		require.NoError(t, err)
		require.Equal(t, p4, handle(parentTV, fixed(continueAsNew)))
		current, err := describe(active, workflowID, "")
		require.NoError(t, err)
		require.NotEqual(t, p4, current.GetExecutionState().GetRunId())
		return current.GetExecutionState().GetRunId()
	}
	completeRun := func(runID string) {
		t.Helper()
		require.Equal(t, runID, handle(parentTV, fixed(complete)))
	}

	return &wedgedPassive{
		ctx: ctx, active: active, passive: passive, nsName: nsName, parentTV: parentTV, workflowID: workflowID, p2: p2, p4: p4,
		describe: describe, forceReplicate: forceReplicate, continueLatestRunAsNew: continueLatestRunAsNew,
		completeRun: completeRun, capture: capture,
		applyErrors: func() []string {
			applyErrorsMu.Lock()
			defer applyErrorsMu.Unlock()
			return slices.Clone(applyErrors)
		},
		latestRunDeliveries: func() int { return int(latestRunDeliveries.Load() - storedLatestRunDeliveries) },
	}
}

// storeLatestRunNonCurrent stores the completed P4 on the passive, with all of its state, without a
// current record: the passive has no current record for the workflow. P3's first artifact arrived without its
// transition history, which stands in for a run stored without one (for example by event-based
// replication), so P3's next artifact is applied as an update instead of being dropped as a duplicate.
// That update carries P4's first event batch. With no current record, P3 is updated bypass-current and
// P4 is created as a zombie. P4's own replication then brings its full state, still bypass-current, so
// P4 ends closed but not current.
func storeLatestRunNonCurrent(
	ctx context.Context,
	t *testing.T,
	describe func(cluster *testcore.TestCluster, wid, rid string) (*persistencespb.WorkflowMutableState, error),
	forceReplicate func(wid, rid string),
	active, passive *testcore.TestCluster,
	workflowID, p3, p4 string,
) {
	t.Helper()
	forceReplicate(workflowID, p3)
	await.Require(ctx, t, func(t *await.T) {
		ms, err := describe(passive, workflowID, p4)
		t.Require().NoError(err)
		t.Require().Equal(enumsspb.WORKFLOW_EXECUTION_STATE_ZOMBIE, ms.GetExecutionState().GetState())
	}, replicationWaitTime, replicationCheckInterval)
	forceReplicate(workflowID, p4)
	activeP4, err := describe(active, workflowID, p4)
	require.NoError(t, err)
	await.Require(ctx, t, func(t *await.T) {
		ms, err := describe(passive, workflowID, p4)
		t.Require().NoError(err)
		t.Require().Equal(enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, ms.GetExecutionState().GetState())
		t.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, ms.GetExecutionState().GetStatus())
		t.Require().Equal(activeP4.GetNextEventId(), ms.GetNextEventId())
	}, replicationWaitTime, replicationCheckInterval)
}

// requireP2Converges waits for P2 on the passive to match the active's P2.
func (w *wedgedPassive) requireP2Converges(t *testing.T) {
	t.Helper()
	activeP2, err := w.describe(w.active, w.workflowID, w.p2)
	require.NoError(t, err)
	await.Require(w.ctx, t, func(t *await.T) {
		passiveP2, err := w.describe(w.passive, w.workflowID, w.p2)
		t.Require().NoError(err)
		applyErrors := w.applyErrors()
		t.Require().Truef(
			passiveP2.GetExecutionState().GetStatus() == activeP2.GetExecutionState().GetStatus() &&
				passiveP2.GetNextEventId() == activeP2.GetNextEventId(),
			"P2 never converged on the passive: active status=%s nextEventId=%d, passive status=%s nextEventId=%d\n"+
				"parent resend failures on passive: %d\nparent replication apply errors on passive (%d), first: %s",
			activeP2.GetExecutionState().GetStatus(), activeP2.GetNextEventId(),
			passiveP2.GetExecutionState().GetStatus(), passiveP2.GetNextEventId(),
			len(w.capture.SnapshotMetric(metrics.ParentWorkflowResendFailures.Name())),
			len(applyErrors), firstOr(applyErrors, "<none>"),
		)
	}, replicationWaitTime, replicationCheckInterval)
}

func firstOr(values []string, fallback string) string {
	if len(values) == 0 {
		return fallback
	}
	return values[0]
}
