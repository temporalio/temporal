package xdc

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace/nsregistry"
	"go.temporal.io/server/common/payloads"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/history/syncreplication"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Phase 2 parent/child under sync replication. These tests run in their own instance of
// SyncReplicationTestSuite with several history shards, so a parent and its children can live on
// different shards (each test asserts the placement it needs).

const childrenSuiteShards = 4

func TestSyncReplicationChildrenTestSuite(t *testing.T) {
	t.Parallel()
	s := &SyncReplicationTestSuite{childrenSuite: true}
	s.enableTransitionHistory = true
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableSyncReplication.Key():           true,
		dynamicconfig.SyncReplicationEnsureRPCTimeout.Key(): 2 * time.Second,
	}
	suite.Run(t, s)
}

// skipOtherSuiteTests: the children instance runs only TestPC_*; the default instance skips them.
func (s *SyncReplicationTestSuite) skipOtherSuiteTests() {
	name := s.T().Name()
	isPC := strings.Contains(name, "/TestPC_")
	if isPC != s.childrenSuite {
		s.T().Skip("runs in the other SyncReplication suite instance")
	}
}

// ---------------------------------------------------------------- helpers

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

func pcContinueAsNew(tq *taskqueuepb.TaskQueue) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
			ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
				WorkflowType:        &commonpb.WorkflowType{Name: "buffered-child"},
				TaskQueue:           tq,
				WorkflowRunTimeout:  durationpb.New(10 * time.Minute),
				WorkflowTaskTimeout: durationpb.New(30 * time.Second),
			},
		},
	}
}

func pcDecode(p *commonpb.Payloads) string {
	var v string
	if err := payloads.Decode(p, &v); err != nil {
		return "<undecodable>"
	}
	return v
}

// pcChildResults maps child workflow id → results recorded by the parent (ChildWorkflowExecutionCompleted).
func pcChildResults(events []*historypb.HistoryEvent) map[string][]string {
	out := map[string][]string{}
	for _, e := range events {
		if a := e.GetChildWorkflowExecutionCompletedEventAttributes(); a != nil {
			id := a.GetWorkflowExecution().GetWorkflowId()
			out[id] = append(out[id], pcDecode(a.GetResult()))
		}
	}
	return out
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
// anyway) is covered by TestProcessStartChildExecution_SyncReplicatedStaleVersionNotStarted.
func (s *SyncReplicationTestSuite) TestPC_FrozenNamespaceViewNeverStartsChild() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, childID := "pc-stale-parent-"+uuid.NewString(), "pc-stale-child-"+uuid.NewString()
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)
	s.pcRespond(ctx, 0, first) // parent waits for a signal
	s.pcAwaitSynced(ctx, ns.Name, parentID, parentRun)

	blockedChildToA := s.blockReplicationForWorkflow(0, childID)
	// Freeze A's view BEFORE the failover is written (a refresh already past the failpoint would
	// otherwise pick it up): wait until A's refresh loop is held, then fail over.
	refresh := failpointtest.Inject(s.T(), testcore.FailpointRegistry(s.clusters[0]), nsregistry.RefreshPause)
	refreshBlocked := refresh.Block()
	s.Require().NoError(refreshBlocked(ctx), "A's namespace refresh is held")
	time.Sleep(2 * testcore.NamespaceCacheRefreshInterval) //nolint:forbidigo // let every registry on A reach the held refresh
	_, err := s.clusters[0].FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: ns.Name, ReplicationConfig: replicationConfigActive(s.clusters[1].ClusterName()),
	})
	s.Require().NoError(err)

	// B is the real active now: a signal there wakes the parent on B.
	await.Require(ctx, s.T(), func(t *await.T) {
		_, err := s.clusters[1].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
			Namespace: ns.Name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: parentID}, SignalName: "go",
			RequestId: "pc-stale-signal", Identity: "sync-replication-children-test",
		})
		require.NoError(t, err)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	onB := s.pollWFTEventually(ctx, 1, ns.Name, parentTQ, time.Minute)
	s.pcRespond(ctx, 1, onB, pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_TERMINATE, syncHeader("fail", 60_000)))

	// A receives B's initiation through the stream (the transition the stale gate could release).
	await.Require(ctx, s.T(), func(t *await.T) {
		h := s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
		require.Equal(t, 1, pcCount(h, enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED), "A has B's initiation")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if run := s.currentRun(ctx, 0, ns.Name, childID); run != "" {
			for _, e := range s.pcHistory(ctx, 0, ns.Name, childID, run) {
				if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
					s.Equal(int64(2), e.GetVersion(), "A must never create a child of its own (only B's, at B's version)")
				}
			}
		}
		time.Sleep(2 * time.Second) //nolint:forbidigo // observe A while its poll refresh is frozen
	}

	// Heal the view: A becomes standby, the child replicates from B, both agree on one run.
	refresh.Disable()
	drainBlocked(blockedChildToA)
	childOnB := s.pcAwaitChild(ctx, 1, ns.Name, childID, 2*time.Minute)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, childOnB, s.currentRun(ctx, 0, ns.Name, childID), "A converges on B's child")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
	for _, e := range s.pcHistory(ctx, 0, ns.Name, childID, childOnB) {
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			s.Equal(int64(2), e.GetVersion(), "the only child is B's (started at B's failover version)")
		}
	}
}

// Decision PC-1: a StartChildWorkflow command WITHOUT the replication header, issued by a sync-started
// parent, is replicated by default (child start held until the parent's initiation is confirmed, the
// child exists on the passive). With the flag off the child is started asynchronously.
func (s *SyncReplicationTestSuite) TestPC_ChildInheritsParentReplication() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, childID := "pc-inherit-parent-"+uuid.NewString(), "pc-inherit-child-"+uuid.NewString()
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)

	s.blockReplicationForWorkflow(1, parentID)
	up := s.passiveDown(1, ns.ID, false)
	s.pcRespond(ctx, 0, first, pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_ABANDON, nil))
	time.Sleep(6 * time.Second) //nolint:forbidigo // observe that nothing happens while held
	s.Equal("", s.currentRun(ctx, 0, ns.Name, childID), "inherited replication: child held until the initiation is confirmed")
	var header *commonpb.Header
	for _, e := range s.pcHistory(ctx, 0, ns.Name, parentID, parentRun) {
		if a := e.GetStartChildWorkflowExecutionInitiatedEventAttributes(); a != nil {
			header = a.GetHeader()
		}
	}
	opts, sync, err := commonsr.FromHeader(header)
	s.Require().NoError(err)
	s.True(sync, "the inherited replication header is recorded in the initiated event")
	s.Equal("fail", opts.OnUnavailable)
	up()
	childRun := s.pcAwaitChild(ctx, 0, ns.Name, childID, 2*time.Minute)
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
	s.True(exists, "inherited: the child's start is a sync start")

	// Flag off: the same command starts the child right away even with the passive down.
	for _, c := range s.clusters {
		s.T().Cleanup(c.OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationChildInheritsParent, false))
	}
	ns2 := s.createBufferedEventsNamespace(ctx)
	parent2, child2 := "pc-inherit-off-parent-"+uuid.NewString(), "pc-inherit-off-child-"+uuid.NewString()
	_, first2 := s.pcStartParent(ctx, ns2, parent2, parentTQ)
	up2 := s.passiveDown(1, ns2.ID, false)
	defer up2()
	s.pcRespond(ctx, 0, first2, pcStartChild(child2, childTQ, enumspb.PARENT_CLOSE_POLICY_ABANDON, nil))
	s.pcAwaitChild(ctx, 0, ns2.Name, child2, 30*time.Second)
}

// Parent and child on DIFFERENT shards; forced failover between the child's close and the parent's
// notification. The child's close is held (G20) so the parent on A is never notified; after the
// failover the child re-decides on B and the parent records exactly B's result, on both clusters.
func (s *SyncReplicationTestSuite) TestPC_CrossShardChildCloseThenFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 7*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, parentShard := pcIDOnShard(ns.ID, "pc-xshard-parent", 0)
	childID, childShard := pcIDOnShard(ns.ID, "pc-xshard-child", parentShard)
	s.NotEqual(parentShard, childShard)
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)
	s.pcRespond(ctx, 0, first, pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_TERMINATE, syncHeader("fail", 60_000)))
	childRun := s.pcAwaitChild(ctx, 0, ns.Name, childID, time.Minute)
	started := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute)
	s.pcRespond(ctx, 0, started)
	s.pcAwaitSynced(ctx, ns.Name, parentID, parentRun)

	blocked := s.blockReplicationForWorkflow(1, childID)
	up := s.passiveDown(1, ns.ID, false)
	childTask := s.pollWFTEventually(ctx, 0, ns.Name, childTQ, time.Minute)
	s.pcRespond(ctx, 0, childTask, pcComplete("from-A"))
	_, _, st := s.runOnCluster(ctx, 0, ns.ID, childID, childRun)
	s.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, st)
	time.Sleep(10 * time.Second) //nolint:forbidigo // the unconfirmed close must not reach the parent's shard
	s.Empty(pcChildResults(s.pcHistory(ctx, 0, ns.Name, parentID, parentRun)), "cross-shard parent never notified of an unconfirmed close")

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	childB := s.pollWFTEventually(ctx, 1, ns.Name, childTQ, 2*time.Minute)
	s.Equal(childRun, childB.GetWorkflowExecution().GetRunId())
	s.pcRespond(ctx, 1, childB, pcComplete("from-B"))
	reaction := s.pollWFTEventually(ctx, 1, ns.Name, parentTQ, 2*time.Minute)
	s.Equal(map[string][]string{childID: {"from-B"}}, pcChildResults(reaction.GetHistory().GetEvents()))
	s.pcRespond(ctx, 1, reaction, pcComplete("parent-done"))

	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		for _, c := range []int{0, 1} {
			h := s.getWorkflowHistory(ctx, t.AssertionT(), c, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
			require.Equal(t, map[string][]string{childID: {"from-B"}}, pcChildResults(h), "cluster %d: exactly B's result, once", c)
			require.Equal(t, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, h[len(h)-1].GetEventType())
		}
	}, await.Options(await.Timeout(3*time.Minute), await.PollFixed(2*time.Second)))
}

// Parent close policy TERMINATE and REQUEST_CANCEL with a forced failover while the parent's close is
// unconfirmed. Default (PC-2 = wait): A applies no policy action for the unconfirmed close; the parent
// re-decides on B and B applies each action exactly once; both clusters converge on one action each.
func (s *SyncReplicationTestSuite) TestPC_ParentClosePolicyHeldAcrossFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 8*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, parentShard := pcIDOnShard(ns.ID, "pc-pcp-parent", 0)
	termID, _ := pcIDOnShard(ns.ID, "pc-pcp-term", parentShard)
	cancelID, _ := pcIDOnShard(ns.ID, "pc-pcp-cancel", parentShard)
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)
	s.pcRespond(ctx, 0, first,
		pcStartChild(termID, childTQ, enumspb.PARENT_CLOSE_POLICY_TERMINATE, syncHeader("fail", 60_000)),
		pcStartChild(cancelID, childTQ, enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL, syncHeader("fail", 60_000)))
	termRun := s.pcAwaitChild(ctx, 0, ns.Name, termID, time.Minute)
	cancelRun := s.pcAwaitChild(ctx, 0, ns.Name, cancelID, time.Minute)
	// The children's first workflow tasks (keep them open: the children stay running).
	for range 2 {
		s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, childTQ, time.Minute))
	}
	var parentTask *workflowservice.PollWorkflowTaskQueueResponse
	await.Require(ctx, s.T(), func(t *await.T) {
		h := s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
		require.Equal(t, 2, pcCount(h, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	parentTask = s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute)
	s.pcRespond(ctx, 0, parentTask)
	s.pcAwaitSynced(ctx, ns.Name, parentID, parentRun)
	s.pcAwaitSynced(ctx, ns.Name, termID, termRun)
	s.pcAwaitSynced(ctx, ns.Name, cancelID, cancelRun)

	// Partition, then the parent closes on A (signal → WFT → complete).
	blocked := s.blockReplicationForWorkflow(1, parentID)
	up := s.passiveDown(1, ns.ID, false)
	s.signalWorkflow(ctx, workflowSignal{Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: parentID}, SignalName: "close"})
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute), pcComplete("parent-on-A"))
	_, _, st := s.runOnCluster(ctx, 0, ns.ID, parentID, parentRun)
	s.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, st)
	time.Sleep(10 * time.Second) //nolint:forbidigo // observe: no policy action for an unconfirmed close
	_, _, termSt := s.runOnCluster(ctx, 0, ns.ID, termID, termRun)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, termSt, "TERMINATE not applied before the parent's close is confirmed")
	s.Zero(pcCount(s.pcHistory(ctx, 0, ns.Name, cancelID, cancelRun), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED),
		"REQUEST_CANCEL not applied before the parent's close is confirmed")

	// Forced failover: B never had the parent's close; the parent runs on and closes again on B.
	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	s.signalWorkflowOn(ctx, 1, ns.Name, parentID, "close-on-B")
	s.pcRespond(ctx, 1, s.pollWFTEventually(ctx, 1, ns.Name, parentTQ, 2*time.Minute), pcComplete("parent-on-B"))
	await.Require(ctx, s.T(), func(t *await.T) {
		_, _, st := s.runOnCluster(ctx, 1, ns.ID, termID, termRun)
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, st, "B applies TERMINATE")
		h := s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, &commonpb.WorkflowExecution{WorkflowId: cancelID, RunId: cancelRun})
		require.Equal(t, 1, pcCount(h, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED), "B applies REQUEST_CANCEL")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))

	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		for _, c := range []int{0, 1} {
			th := s.getWorkflowHistory(ctx, t.AssertionT(), c, ns.Name, &commonpb.WorkflowExecution{WorkflowId: termID, RunId: termRun})
			require.Equal(t, 1, pcCount(th, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED), "cluster %d: terminated exactly once", c)
			ch := s.getWorkflowHistory(ctx, t.AssertionT(), c, ns.Name, &commonpb.WorkflowExecution{WorkflowId: cancelID, RunId: cancelRun})
			require.Equal(t, 1, pcCount(ch, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED), "cluster %d: cancel requested exactly once", c)
			ph := s.getWorkflowHistory(ctx, t.AssertionT(), c, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
			require.Equal(t, "parent-on-B", pcDecode(ph[len(ph)-1].GetWorkflowExecutionCompletedEventAttributes().GetResult()))
		}
	}, await.Options(await.Timeout(3*time.Minute), await.PollFixed(2*time.Second)))
}

// Child continue-as-new: a replicated child's CAN close is held and its next run inherits replication;
// the parent is notified once, by the last run, with that run's result.
func (s *SyncReplicationTestSuite) TestPC_ChildContinueAsNew() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, parentShard := pcIDOnShard(ns.ID, "pc-can-parent", 0)
	childID, _ := pcIDOnShard(ns.ID, "pc-can-child", parentShard)
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)
	s.pcRespond(ctx, 0, first, pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_TERMINATE, syncHeader("fail", 60_000)))
	run1 := s.pcAwaitChild(ctx, 0, ns.Name, childID, time.Minute)
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute))

	blocked := s.blockReplicationForWorkflow(1, childID)
	up := s.passiveDown(1, ns.ID, false)
	t1 := s.pollWFTEventually(ctx, 0, ns.Name, childTQ, time.Minute)
	s.Equal(run1, t1.GetWorkflowExecution().GetRunId())
	s.pcRespond(ctx, 0, t1, pcContinueAsNew(childTQ))
	run2 := s.currentRun(ctx, 0, ns.Name, childID)
	s.NotEqual(run1, run2)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, childTQ, 8*time.Second), "the child's next run is held until its CAN is confirmed")
	s.Empty(pcChildResults(s.pcHistory(ctx, 0, ns.Name, parentID, parentRun)), "CAN is not a completion for the parent")
	up()
	drainBlocked(blocked)
	t2 := s.pollWFTEventually(ctx, 0, ns.Name, childTQ, 2*time.Minute)
	s.Equal(run2, t2.GetWorkflowExecution().GetRunId())
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, childID, run2)
	s.True(exists, "next run dispatched only once B has it")
	s.pcRespond(ctx, 0, t2, pcComplete("run2"))
	reaction := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, 2*time.Minute)
	s.Equal(map[string][]string{childID: {"run2"}}, pcChildResults(reaction.GetHistory().GetEvents()))
}

// Fan-out of N replicated children with a forced failover mid-fan-out: the first batch is started and
// confirmed; the second batch is initiated on A while the passive cannot confirm (held, never created).
// After the failover the parent re-decides the second batch on B. Every child exists exactly once (no
// orphan created by A, no duplicate), and the parent records each child's result exactly once.
func (s *SyncReplicationTestSuite) TestPC_FanOutFailoverMidFanOut() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 9*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID := "pc-fan-parent-" + uuid.NewString()
	const perBatch = 3
	ids := make([]string, 2*perBatch)
	for i := range ids {
		ids[i] = fmt.Sprintf("pc-fan-child-%d-%s", i, uuid.NewString()[:8])
	}
	starts := func(batch []string) []*commandpb.Command {
		var out []*commandpb.Command
		for _, id := range batch {
			out = append(out, pcStartChild(id, childTQ, enumspb.PARENT_CLOSE_POLICY_ABANDON, syncHeader("fail", 60_000)))
		}
		return out
	}
	parentRun, first := s.pcStartParent(ctx, ns, parentID, parentTQ)
	s.pcRespond(ctx, 0, first, starts(ids[:perBatch])...)
	for _, id := range ids[:perBatch] {
		s.pcAwaitChild(ctx, 0, ns.Name, id, time.Minute)
	}
	await.Require(ctx, s.T(), func(t *await.T) {
		h := s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
		require.Equal(t, perBatch, pcCount(h, enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute))
	s.pcAwaitSynced(ctx, ns.Name, parentID, parentRun)

	// Mid-fan-out: batch 2 initiated on A while the passive can't confirm.
	blocked := s.blockReplicationForWorkflow(1, parentID)
	up := s.passiveDown(1, ns.ID, false)
	s.signalWorkflow(ctx, workflowSignal{Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: parentID}, SignalName: "batch2"})
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute), starts(ids[perBatch:])...)
	time.Sleep(6 * time.Second) //nolint:forbidigo // observe: batch 2 is held
	for _, id := range ids[perBatch:] {
		s.Equal("", s.currentRun(ctx, 0, ns.Name, id), "batch-2 child must not be created before its initiation is confirmed")
	}

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	// On B the parent never initiated batch 2; it re-decides (here: the same ids) on its next task.
	s.signalWorkflowOn(ctx, 1, ns.Name, parentID, "batch2-on-B")
	s.pcRespond(ctx, 1, s.pollWFTEventually(ctx, 1, ns.Name, parentTQ, 2*time.Minute), starts(ids[perBatch:])...)
	// Complete every child on B with its own id as the result.
	done := map[string]bool{}
	deadline := time.Now().Add(4 * time.Minute)
	for len(done) < len(ids) && time.Now().Before(deadline) {
		task := s.pollWFT(ctx, 1, ns.Name, childTQ, 5*time.Second)
		if task == nil {
			continue
		}
		id := task.GetWorkflowExecution().GetWorkflowId()
		s.pcRespond(ctx, 1, task, pcComplete(id))
		done[id] = true
	}
	s.Len(done, len(ids), "every child ran on B")
	drainBlocked(blocked)

	want := map[string][]string{}
	for _, id := range ids {
		want[id] = []string{id}
	}
	await.Require(ctx, s.T(), func(t *await.T) {
		// Drain parent tasks on B so the parent records every completion.
		if task := s.pollWFT(ctx, 1, ns.Name, parentTQ, 2*time.Second); task != nil {
			s.pcRespond(ctx, 1, task)
		}
		for _, c := range []int{0, 1} {
			h := s.getWorkflowHistory(ctx, t.AssertionT(), c, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
			require.Equal(t, want, pcChildResults(h), "cluster %d: each child's result recorded exactly once", c)
			require.Equal(t, len(ids), pcCount(h, enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED), "cluster %d: no duplicate initiation survives", c)
		}
		for _, id := range ids {
			ra, rb := s.currentRun(ctx, 0, ns.Name, id), s.currentRun(ctx, 1, ns.Name, id)
			require.NotEmpty(t, rb)
			require.Equal(t, rb, ra, "child %s: one run on both clusters (no orphan from A)", id)
		}
	}, await.Options(await.Timeout(3*time.Minute), await.PollFixed(2*time.Second)))
	for _, id := range ids {
		for _, e := range s.pcHistory(ctx, 1, ns.Name, id, s.currentRun(ctx, 1, ns.Name, id)) {
			if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED && slicesContains(ids[perBatch:], id) {
				s.Equal(int64(2), e.GetVersion(), "batch-2 child %s was created by B only", id)
			}
		}
	}
}

func (s *SyncReplicationTestSuite) signalWorkflowOn(ctx context.Context, clusterIdx int, ns, wfID, name string) {
	await.Require(ctx, s.T(), func(t *await.T) {
		_, err := s.clusters[clusterIdx].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
			Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}, SignalName: name,
			RequestId: uuid.NewString(), Identity: "sync-replication-children-test",
		})
		require.NoError(t, err, "retried until the cluster's view says it is active")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

func slicesContains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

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

// INV-CHAOS4 (live: chaos run pc-chaos-5102-125723, parents -00091/-00102/-00123 stuck RUNNING forever
// after "ChildWorkflowExecutionStarted" with no workflow task after it). Both branches of a forced
// failover initiate the same child at the same event ID: the loser (A) also started it (run L); the
// winner's (B) replicated dispatch is still held (ASYNC, passive refusing) when A's branch reaches B.
// B's backfill of the losing branch reapplied A's ChildWorkflowExecutionStarted onto B's pending
// child (a different initiation that only shares the event ID), bound it to run L, and scheduled no
// workflow task (a child event never counted as "reapplied"); the held dispatch then saw the child as
// started and did nothing more. Now only cross-branch events (signals, updates, ...) are reapplied:
// B's own start resolves the child and the parent always gets its next workflow task.
func (s *SyncReplicationTestSuite) TestPC_LosingBranchChildStartedNeverReappliedOntoWinner() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 7*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, parentShard := pcIDOnShard(ns.ID, "pc-chaos4-parent", 0)
	childID, _ := pcIDOnShard(ns.ID, "pc-chaos4-child", parentShard)
	timer := &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_START_TIMER,
		Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
			TimerId: "t", StartToFireTimeout: durationpb.New(2 * time.Second),
		}},
	}
	findInitiated := func(h []*historypb.HistoryEvent) int64 {
		for _, e := range h {
			if e.GetEventType() == enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED {
				return e.GetEventId()
			}
		}
		return 0
	}

	// Common prefix (on both clusters): a plain parent whose first task starts a timer. Nothing on the
	// losing branch below is a cross-branch event (no signal), so nothing legitimately schedules a task.
	resp, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowId: parentID, WorkflowType: &commonpb.WorkflowType{Name: "pc-chaos4"}, TaskQueue: parentTQ,
		RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(10 * time.Minute), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
	})
	s.Require().NoError(err)
	parentRun := resp.GetRunId()
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute), timer)
	s.pcAwaitSynced(ctx, ns.Name, parentID, parentRun)

	// Losing branch (A): nothing of the parent reaches B any more. The timer fires, the parent
	// initiates the child and A starts it (run L).
	toB := s.blockReplicationForWorkflow(1, parentID)
	s.pcRespond(ctx, 0, s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute),
		pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_ABANDON, nil))
	var loserRun string
	var aInit int64
	await.Require(ctx, s.T(), func(t *await.T) {
		h := s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun})
		aInit = findInitiated(h)
		for _, e := range h {
			if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
				loserRun = a.GetWorkflowExecution().GetRunId()
			}
		}
		require.NotEmpty(t, loserRun, "A started the child")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))

	// Forced failover to B. A (now passive) refuses to confirm the parent's transitions, so B's
	// replicated child dispatch is held until its ASYNC deadline (as after the chaos run's failover).
	aDown := s.pcChildEnsureDown(0, ns.ID, parentID)
	defer aDown()
	s.failoverToNewActiveCluster(ctx, ns.Name)
	// Winning branch (B): the timer fires on B; the same decision at the same event ID.
	s.pcRespond(ctx, 1, s.pollWFTEventually(ctx, 1, ns.Name, parentTQ, 2*time.Minute),
		pcStartChild(childID, childTQ, enumspb.PARENT_CLOSE_POLICY_ABANDON, syncHeader("async", 30_000)))
	initiatedAt := time.Now()
	bInit := findInitiated(s.pcHistory(ctx, 1, ns.Name, parentID, parentRun))
	s.Require().Equal(aInit, bInit, "both branches initiate the child at the same event ID")

	// A's branch (with A's ChildWorkflowExecutionStarted for that event ID) now reaches B while B's
	// own dispatch is still held.
	drainBlocked(toB)
	await.Require(ctx, s.T(), func(t *await.T) {
		ms, err := s.clusters[1].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: parentRun}, ArchetypeId: chasm.WorkflowArchetypeID,
		})
		require.NoError(t, err)
		require.Len(t, ms.GetDatabaseMutableState().GetExecutionInfo().GetVersionHistories().GetHistories(), 2, "B backfilled A's losing branch")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(500*time.Millisecond)))
	s.Require().Less(time.Since(initiatedAt), 25*time.Second, "the losing branch must arrive while B's dispatch is still held")

	// Liveness: once the child start is resolved, the parent gets its next workflow task.
	task := s.pollWFTEventually(ctx, 1, ns.Name, parentTQ, 2*time.Minute)
	s.Equal(parentRun, task.GetWorkflowExecution().GetRunId())
	for _, e := range s.pcHistory(ctx, 1, ns.Name, parentID, parentRun) {
		if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
			s.NotEqual(loserRun, a.GetWorkflowExecution().GetRunId(), "B's initiation is never bound to the losing branch's child run")
		}
	}
}
