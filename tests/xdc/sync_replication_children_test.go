package xdc

// Ported from michaely/syncrepl-children (d0804939af, 716cd1d6ba) with the helpers they need. The
// children branch owns this file: on its rebase, keep its version (a superset).

import (
	"context"
	"fmt"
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
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/payloads"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
)

const childrenSuiteShards = 4

func (s *SyncReplicationTestSuite) pcRespond(ctx context.Context, clusterIdx int, task *workflowservice.PollWorkflowTaskQueueResponse, cmds ...*commandpb.Command) {
	_, err := s.clusters[clusterIdx].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: task.GetTaskToken(), Identity: "sync-replication-children-test", Commands: cmds,
	})
	s.Require().NoError(err)
}

func pcStartChild(childID string, tq *taskqueuepb.TaskQueue, policy enumspb.ParentClosePolicy, header *commonpb.Header) *commandpb.Command {
	cmd := startChildWorkflowCommand(childID, tq, 10*time.Minute)
	cmd.GetStartChildWorkflowExecutionCommandAttributes().ParentClosePolicy = policy
	cmd.GetStartChildWorkflowExecutionCommandAttributes().Header = header
	return cmd
}

func pcComplete(result string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: payloads.EncodeString(result)},
		},
	}
}
func pcCount(events []*historypb.HistoryEvent, t enumspb.EventType) int {
	n := 0
	for _, e := range events {
		if e.GetEventType() == t {
			n++
		}
	}
	return n
}

// pcIDOnShard returns a workflow id with the given prefix that maps to a shard other than avoidShard
// (or to any shard if avoidShard <= 0), and its shard.
func pcIDOnShard(nsID, prefix string, avoidShard int32) (string, int32) {
	for i := 0; ; i++ {
		id := fmt.Sprintf("%s-%d-%s", prefix, i, uuid.NewString()[:8])
		shard := common.WorkflowIDToHistoryShard(nsID, id, childrenSuiteShards)
		if avoidShard <= 0 || shard != avoidShard {
			return id, shard
		}
	}
}

func (s *SyncReplicationTestSuite) pcHistory(ctx context.Context, clusterIdx int, ns, wfID, runID string) []*historypb.HistoryEvent {
	return s.getWorkflowHistory(ctx, s.T(), clusterIdx, ns, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID})
}

// pcStartParent sync-starts a parent on A and returns its run and its first workflow task.
func (s *SyncReplicationTestSuite) pcStartParent(ctx context.Context, ns bufferedEventsNamespace, parentID string, tq *taskqueuepb.TaskQueue) (string, *workflowservice.PollWorkflowTaskQueueResponse) {
	r := s.syncStart(ctx, 0, ns.Name, parentID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	s.Require().Equal(commonsr.StatusConfirmed, r.status)
	return r.runID, s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
}

// pcAwaitChild waits for the child to exist on clusterIdx and returns its current run.
func (s *SyncReplicationTestSuite) pcAwaitChild(ctx context.Context, clusterIdx int, ns, childID string, within time.Duration) string {
	var run string
	await.Require(ctx, s.T(), func(t *await.T) {
		run = s.currentRun(ctx, clusterIdx, ns, childID)
		require.NotEmpty(t, run, "child %s on cluster %d", childID, clusterIdx)
	}, await.Options(await.Timeout(within), await.PollFixed(time.Second)))
	return run
}

// pcAwaitSynced waits until B has every event A has for the run.
func (s *SyncReplicationTestSuite) pcAwaitSynced(ctx context.Context, ns, wfID, runID string) {
	await.Require(ctx, s.T(), func(t *await.T) {
		a := s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID})
		b := s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID})
		require.Len(t, b, len(a))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

// ---------------------------------------------------------------- tests

// dispatchVersionCheck (TLA) split-brain scenario on real clusters: A's namespace POLLING is frozen
// (A would still believe it is active) and B is promoted; B's parent initiates a replicated child.
// Finding: OSS cannot reach the TLA trace's state "stale A holds B's tagged transition": the stream
// receiver refuses to apply a transition whose failover version is above its cached namespace view
// until it has eagerly re-synced the namespace from the source (replication/executable_task.go
// GetNamespaceInfo -> EagerNamespaceRefresher, which bypasses the poll). So A learns of the failover
// before it ever holds B's initiation, and acts as a passive. This test guards that mitigation: A
// never creates a child of its own (every child run on A is B's, started at B's version), and both
// converge on one child. dispatchVersionCheck itself (defense in depth, for when the view is stale
// pcChildEnsureDown makes clusterIdx's passive EnsureReplicated fail ONLY for workflow id wfID.
func (s *SyncReplicationTestSuite) pcChildEnsureDown(clusterIdx int, nsID, wfID string) func() {
	fp := injectFP(s, clusterIdx, nsID, syncreplication.PassiveEnsure.Before(), failpointtest.MayNotFire())
	fp.Return(serviceerror.NewUnavailable("failpoint: passive down for "+wfID),
		failpoint.When(func(r *historyservice.EnsureReplicatedRequest) bool { return r.GetExecution().GetWorkflowId() == wfID }))
	return fp.Disable
}

// Live finding (harness pc-partition-force-failover seed 3): the old active A creates child run X
// (sync start never confirmed); after a failover the new active B creates run Y for the same
// initiation, also not yet confirmed; X then loses conflict resolution (terminated "due to version
// conflict") and X's replicated close task runs on B. Before the fix the parent recorded "child X
// started + terminated" (and failed) while Y was orphaned. Now X is never delivered; the parent binds
// to Y once Y is confirmed, and Y runs.
func (s *SyncReplicationTestSuite) TestPC_LosingChildRunNeverDeliveredToParent() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 7*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, parentShard := pcIDOnShard(ns.ID, "pc-loser-parent", 0)
	childID, _ := pcIDOnShard(ns.ID, "pc-loser-child", parentShard)
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)

	// X: created on A, its own sync start never confirmed (B refuses only the child), never streamed to B.
	xToB := s.blockReplicationForWorkflow(1, childID)
	bDown := s.pcChildEnsureDown(1, ns.ID, childID)
	s.pcRespond(ctx, 0, first, pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_TERMINATE, syncHeader("fail", 60_000)))
	x := s.pcAwaitChild(ctx, 0, ns.Name, childID, time.Minute)
	s.pcAwaitSynced(ctx, ns.Name, parentID, parentRun) // B has the (confirmed) initiation
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, childID, x)
	s.Require().False(exists, "X never reached B")

	// Failover; A (now passive) refuses to confirm the child, so B's run Y stays unconfirmed and the
	// parent cannot record it yet.
	aDown := s.pcChildEnsureDown(0, ns.ID, childID)
	s.failoverToNewActiveCluster(ctx, ns.Name)
	bDown()
	y := s.pcAwaitChild(ctx, 1, ns.Name, childID, 2*time.Minute)
	s.Require().NotEqual(x, y, "B created its own child run for the same initiation")
	// Y streams to A: X loses conflict resolution there.
	await.Require(ctx, s.T(), func(t *await.T) {
		_, _, st := s.runOnCluster(ctx, 0, ns.ID, childID, x)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, st, "X terminated by version conflict on A")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	// X (created + terminated) now reaches B and its close task runs there.
	drainBlocked(xToB)
	await.Require(ctx, s.T(), func(t *await.T) {
		ok, _, st := s.runOnCluster(ctx, 1, ns.ID, childID, x)
		require.True(t, ok)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, st)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		h := s.pcHistory(ctx, 1, ns.Name, parentID, parentRun)
		s.Zero(pcCount(h, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED), "the losing run X must never be delivered to the parent")
		s.Zero(pcCount(h, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED))
		time.Sleep(time.Second) //nolint:forbidigo // observe the parent while X's close task runs on B
	}

	// A confirms Y: the parent binds to Y and Y runs.
	aDown()
	await.Require(ctx, s.T(), func(t *await.T) {
		h := s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
		var started string
		for _, e := range h {
			if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
				started = a.GetWorkflowExecution().GetRunId()
			}
		}
		require.Equal(t, y, started, "the parent is bound to the winning run Y")
	}, await.Options(await.Timeout(3*time.Minute), await.PollFixed(time.Second)))
	task := s.pollWFTEventually(ctx, 1, ns.Name, childTQ, 2*time.Minute)
	s.Equal(y, task.GetWorkflowExecution().GetRunId(), "Y is not orphaned: it gets its first workflow task")
}

// Live finding (harness pc-partition-force-failover seed 6): the parent closed on A and the close
// replicated to B; A applied the TERMINATE policy to the child locally, but that termination never
// reached B (partition) before a forced failover. B had already finished its standby close task
// (standby verified only the parent notification), so nobody applied the policy and the child ran
// forever. Now B's standby close task stays pending until the policy's effect is visible on B, and
// after the failover it runs as active and terminates the child.
func (s *SyncReplicationTestSuite) TestPC_ParentClosePolicyNotLostAcrossFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 7*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, parentShard := pcIDOnShard(ns.ID, "pc-lost-policy-parent", 0)
	childID, _ := pcIDOnShard(ns.ID, "pc-lost-policy-child", parentShard)
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)
	s.pcRespond(ctx, 0, first, pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_TERMINATE, syncHeader("fail", 60_000)))
	childRun := s.pcAwaitChild(ctx, 0, ns.Name, childID, time.Minute)
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, childTQ, time.Minute))
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute))
	s.pcAwaitSynced(ctx, ns.Name, parentID, parentRun)
	s.pcAwaitSynced(ctx, ns.Name, childID, childRun)

	// The child's termination on A will not reach B: neither by the stream nor by the child's G20 close
	// barrier (which would otherwise pull it to B).
	s.blockReplicationForWorkflow(1, childID)
	childUp := s.pcChildEnsureDown(1, ns.ID, childID)
	defer childUp()
	s.signalWorkflow(ctx, workflowSignal{Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: parentID}, SignalName: "close"})
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute), pcComplete("parent"))
	await.Require(ctx, s.T(), func(t *await.T) {
		_, _, st := s.runOnCluster(ctx, 0, ns.ID, childID, childRun)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, st, "A applied the policy locally")
		_, _, pst := s.runOnCluster(ctx, 1, ns.ID, parentID, parentRun)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, pst, "B has the parent's close")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	_, _, st := s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
	s.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, st, "B never saw A's termination")
	time.Sleep(10 * time.Second) //nolint:forbidigo // give B's standby close task time to run (it must stay pending)

	s.failoverToNewActiveCluster(ctx, ns.Name)
	await.Require(ctx, s.T(), func(t *await.T) {
		_, _, st := s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, st, "the new active applies the parent close policy")
	}, await.Options(await.Timeout(3*time.Minute), await.PollFixed(2*time.Second)))
}
