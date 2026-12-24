package xdc

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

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
	workflowID      string
	p2, p4          string
	describe        func(cluster *testcore.TestCluster, wid, rid string) (*persistencespb.WorkflowMutableState, error)
	forceReplicate  func(wid, rid string)
	capture         *metricstest.Capture
	applyErrors     func() []string
}

// TestOutOfOrderChainRunningStubBecomesCurrent reproduces the 2026-12-24 s-a7009 incident. The passive
// receives a continue-as-new chain out of order: first a closed run that has a successor, then an
// earlier run whose replication carries the next run's first event batch. The passive builds a
// RUNNING stub of that next run from only that batch and makes it current. Every later apply of the
// stub's run must also create its successor, which already exists on the passive, so the apply never
// succeeds and a child's standby close verification can never complete.
func (s *passiveContinueAsNewChainSuite) TestOutOfOrderChainRunningStubBecomesCurrent() {
	w := s.buildWedgedPassive()
	w.forceReplicate(w.workflowID, w.p2)
	w.requireP2Converges(s.T())
}

// TestWedgedPassiveRecoversAfterLatestRunReplicated checks the production mitigation on code without a
// fix: force-replicating the chain's latest run makes it current and suppresses the stub, after which
// the stub's run is no longer current and applies through the zombie path, which skips the existing
// successor.
func (s *passiveContinueAsNewChainSuite) TestWedgedPassiveRecoversAfterLatestRunReplicated() {
	t := s.T()
	w := s.buildWedgedPassive()
	w.forceReplicate(w.workflowID, w.p4)
	await.Require(w.ctx, t, func(t *await.T) {
		current, err := w.describe(w.passive, w.workflowID, "")
		t.Require().NoError(err)
		t.Require().Equal(w.p4, current.GetExecutionState().GetRunId())
		stub, err := w.describe(w.passive, w.workflowID, w.p2)
		t.Require().NoError(err)
		t.Require().NotEqual(enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, stub.GetExecutionState().GetState())
	}, replicationAwait)
	w.forceReplicate(w.workflowID, w.p2)
	w.requireP2Converges(t)
	current, err := w.describe(w.passive, w.workflowID, "")
	require.NoError(t, err)
	require.Equal(t, w.p4, current.GetExecutionState().GetRunId())
}

func (s *passiveContinueAsNewChainSuite) buildWedgedPassive() *wedgedPassive {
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
				Namespace: nsName, WorkflowId: childTV.WorkflowID(), WorkflowType: childTV.WorkflowType(),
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
	p4 := handle(parentTV, fixed(complete))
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
	t.Cleanup(active.InjectHook(t, testhooks.NewHook(
		testhooks.HistoryReplicationTaskConversionInterceptor,
		func(task tasks.Task, convert func() (*replicationspb.ReplicationTask, error)) (*replicationspb.ReplicationTask, error) {
			result, err := convert()
			artifact := result.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
			if err != nil || artifact == nil {
				return result, err
			}
			switch {
			case task.GetWorkflowID() == workflowID && task.GetRunID() == p3:
				artifact.NewRunInfo = nil
			case task.GetWorkflowID() == childTV.WorkflowID():
				artifact.IsCloseTransferTaskAcked = false
			}
			return result, err
		},
	), namespace.ID(nsID)))

	// Record replication apply errors for the parent workflow on the passive.
	var applyErrorsMu sync.Mutex
	var applyErrors []string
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
	}, replicationAwait)
	requireMissing(t, passive, workflowID, "")
	requireMissing(t, passive, workflowID, p4)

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
	}, replicationAwait)
	stub, err := describe(passive, workflowID, p2)
	require.NoError(t, err)
	t.Logf("passive now has the incident state: P2 is a RUNNING stub (nextEventId=%d) and the current run; P3 exists non-current", stub.GetNextEventId())

	// Step 3: the child lands closed; its standby close verification asks for a resend of P2.
	t.Cleanup(passive.OverrideDynamicConfig(t, dynamicconfig.MaxLocalParentWorkflowVerificationDuration, 0))
	forceReplicate(childTV.WorkflowID(), childRunID)
	await.Require(ctx, t, func(t *await.T) {
		t.Require().NotEmpty(capture.SnapshotMetric(metrics.ParentWorkflowResendAttempts.Name()), "no parent resend attempt on the passive yet")
	}, replicationAwait)

	return &wedgedPassive{
		ctx: ctx, active: active, passive: passive, workflowID: workflowID, p2: p2, p4: p4,
		describe: describe, forceReplicate: forceReplicate, capture: capture,
		applyErrors: func() []string {
			applyErrorsMu.Lock()
			defer applyErrorsMu.Unlock()
			return slices.Clone(applyErrors)
		},
	}
}

// requireP2Converges waits for P2 on the passive to match the active's P2.
func (w *wedgedPassive) requireP2Converges(t *testing.T) {
	t.Helper()
	activeP2, err := w.describe(w.active, w.workflowID, w.p2)
	require.NoError(t, err)
	var passiveP2 *persistencespb.WorkflowMutableState
	for deadline := time.Now().Add(replicationWaitTime); ; time.Sleep(replicationCheckInterval) {
		passiveP2, err = w.describe(w.passive, w.workflowID, w.p2)
		require.NoError(t, err)
		if passiveP2.GetExecutionState().GetStatus() == activeP2.GetExecutionState().GetStatus() &&
			passiveP2.GetNextEventId() == activeP2.GetNextEventId() {
			return
		}
		if time.Now().After(deadline) {
			break
		}
	}
	applyErrors := w.applyErrors()
	t.Fatalf("P2 never converged on the passive: active status=%s nextEventId=%d, passive status=%s nextEventId=%d\n"+
		"parent resend failures on passive: %d\nparent replication apply errors on passive (%d), first: %s",
		activeP2.GetExecutionState().GetStatus(), activeP2.GetNextEventId(),
		passiveP2.GetExecutionState().GetStatus(), passiveP2.GetNextEventId(),
		len(w.capture.SnapshotMetric(metrics.ParentWorkflowResendFailures.Name())),
		len(applyErrors), firstOr(applyErrors, "<none>"))
}

func firstOr(values []string, fallback string) string {
	if len(values) == 0 {
		return fallback
	}
	return values[0]
}
