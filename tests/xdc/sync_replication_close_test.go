package xdc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/callback"
	"go.temporal.io/server/common/namespace/nsregistry"
	"go.temporal.io/server/common/payloads"
	commonsr "go.temporal.io/server/common/syncreplication"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/failpoint/failpointtest"
	"google.golang.org/protobuf/types/known/durationpb"
)

// G20 "replicated completion": the CLOSE of a replicated run is a tagged transition. Every consumer
// of the close (parent notification, close visibility, completion callbacks, result long-poll
// waiters, the next run of a CAN chain) is held until the passive confirms it has the close.

func completeWithResult(result string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
				Result: payloads.EncodeString(result),
			},
		},
	}
}

func decodeResult(p *commonpb.Payloads) string {
	var s string
	if err := payloads.Decode(p, &s); err != nil {
		return "<undecodable>"
	}
	return s
}

func (s *SyncReplicationTestSuite) respondWFT(ctx context.Context, clusterIdx int, task *workflowservice.PollWorkflowTaskQueueResponse, cmds ...*commandpb.Command) {
	_, err := s.clusters[clusterIdx].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: task.GetTaskToken(), Identity: "sync-replication-test", Commands: cmds,
	})
	s.Require().NoError(err)
}

// visStatus is the run's status in visibility (UNSPECIFIED if it has no record yet).
func (s *SyncReplicationTestSuite) visStatus(ctx context.Context, clusterIdx int, ns, workflowID, runID string) enumspb.WorkflowExecutionStatus {
	resp, err := s.clusters[clusterIdx].FrontendClient().ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: ns,
		Query:     "WorkflowId = '" + workflowID + "' AND RunId = '" + runID + "'",
	})
	if err != nil || len(resp.GetExecutions()) == 0 {
		return enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	}
	return resp.GetExecutions()[0].GetStatus()
}

type closeWaitResult struct {
	event *historypb.HistoryEvent
	err   error
}

// closeWaiter is a result waiter (what an SDK's GetResult does): a long poll for the close event.
func (s *SyncReplicationTestSuite) closeWaiter(ctx context.Context, clusterIdx int, ns string, exec *commonpb.WorkflowExecution) <-chan closeWaitResult {
	out := make(chan closeWaitResult, 1)
	go func() {
		var token []byte
		for ctx.Err() == nil {
			pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			resp, err := s.clusters[clusterIdx].FrontendClient().GetWorkflowExecutionHistory(pctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace:              ns,
				Execution:              exec,
				WaitNewEvent:           true,
				HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
				NextPageToken:          token,
			})
			cancel()
			if err != nil {
				if ctx.Err() != nil || pctx.Err() != nil {
					token = nil
					continue
				}
				out <- closeWaitResult{err: err}
				return
			}
			if evs := resp.GetHistory().GetEvents(); len(evs) > 0 {
				out <- closeWaitResult{event: evs[len(evs)-1]}
				return
			}
			token = resp.GetNextPageToken()
		}
	}()
	return out
}

func childCompletions(events []*historypb.HistoryEvent) []string {
	var out []string
	for _, e := range events {
		if e.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED {
			out = append(out, decodeResult(e.GetChildWorkflowExecutionCompletedEventAttributes().GetResult()))
		}
	}
	return out
}

// (1) A replicated child completes on A while the passive (B) cannot confirm. The parent is NOT
// notified, the child is not Closed in visibility, and a result waiter does not return. After a
// forced failover to B, the child re-decides there and the parent observes exactly one consistent
// result (B's), on both clusters; the waiter on A never sees A's unconfirmed result.
func (s *SyncReplicationTestSuite) TestCloseHeldParentChildForcedFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 7*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parentTQ, childTQ := s.newTQ(), s.newTQ()
	parentID, childID := "g20-parent-"+uuid.NewString(), "g20-child-"+uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, parentID, uuid.NewString(), parentTQ, "fail", 5000)
	s.Require().NoError(r.err)
	parent := &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: r.runID}

	first := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, 30*time.Second)
	cmd := startChildWorkflowCommand(childID, childTQ, 5*time.Minute)
	cmd.GetStartChildWorkflowExecutionCommandAttributes().Header = syncHeader("fail", 60_000)
	s.respondWFT(ctx, 0, first, cmd)
	var childRun string
	await.Require(ctx, s.T(), func(t *await.T) {
		childRun = s.currentRun(ctx, 0, ns.Name, childID)
		require.NotEmpty(t, childRun)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	child := &commonpb.WorkflowExecution{WorkflowId: childID, RunId: childRun}
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
	s.Require().True(exists, "sync child start: the child is on B")

	started := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute) // ChildWorkflowExecutionStarted
	s.respondWFT(ctx, 0, started)
	await.Require(ctx, s.T(), func(t *await.T) {
		a := s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, parent)
		b := s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, parent)
		require.Len(t, b, len(a), "parent fully replicated to B before the partition")
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, childID, childRun))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))

	// Partition: B gets nothing more about the child and cannot confirm.
	blocked := s.blockReplicationForWorkflow(1, childID)
	up := s.passiveDown(1, ns.ID, false)
	childTask := s.pollWFTEventually(ctx, 0, ns.Name, childTQ, time.Minute)
	s.respondWFT(ctx, 0, childTask, completeWithResult("from-A"))
	_, _, status := s.runOnCluster(ctx, 0, ns.ID, childID, childRun)
	s.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, status, "the child's close is committed on A")
	waiter := s.closeWaiter(ctx, 0, ns.Name, child)

	time.Sleep(10 * time.Second) //nolint:forbidigo // observe that nothing consumes the unconfirmed close
	s.Empty(childCompletions(s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, parent)), "parent must not be notified of an unconfirmed child close")
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, childID, childRun), "child must not be Closed in visibility")
	select {
	case w := <-waiter:
		s.FailNow("result waiter returned for an unconfirmed close", "%v %v", w.event, w.err)
	default:
	}
	exists, _, _ = s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
	s.Require().True(exists)
	_, _, statusB := s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
	s.Require().Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, statusB, "B never got A's close")

	// Forced failover to B while A's close is still unconfirmed.
	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	childTaskB := s.pollWFTEventually(ctx, 1, ns.Name, childTQ, 2*time.Minute)
	s.Equal(childRun, childTaskB.GetWorkflowExecution().GetRunId(), "the child re-decides on B")
	s.respondWFT(ctx, 1, childTaskB, completeWithResult("from-B"))

	reaction := s.pollWFTEventually(ctx, 1, ns.Name, parentTQ, 2*time.Minute)
	s.Equal(parentID, reaction.GetWorkflowExecution().GetWorkflowId())
	s.Equal([]string{"from-B"}, childCompletions(reaction.GetHistory().GetEvents()), "the parent observes exactly one result: B's")
	s.respondWFT(ctx, 1, reaction)

	// Heal: A's stale branch loses; A converges on B's result and never surfaced its own.
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, []string{"from-B"}, childCompletions(s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, parent)), "A's parent")
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.visStatus(ctx, 1, ns.Name, childID, childRun))
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.visStatus(ctx, 0, ns.Name, childID, childRun))
	}, await.Options(await.Timeout(3*time.Minute), await.PollFixed(2*time.Second)))
	select {
	case w := <-waiter:
		if w.err == nil {
			s.Equal("from-B", decodeResult(w.event.GetWorkflowExecutionCompletedEventAttributes().GetResult()),
				"the waiter on A must never see A's unconfirmed result")
		}
	case <-time.After(30 * time.Second):
		// Still waiting is acceptable (A is no longer active); it never returned A's result.
	}
}

// (2) A result long-poll waiter never sees an unconfirmed close; once the passive is back the waiter,
// the close visibility and every other close consumer are released promptly (held tasks are
// rescheduled on confirmation instead of waiting out their backoff).
func (s *SyncReplicationTestSuite) TestCloseHeldResultWaiter() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "g20-waiter-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID}
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, task, completeWithResult("done"))
	waiter := s.closeWaiter(ctx, 0, ns.Name, exec)

	// Hold long enough for the held close tasks' retry backoff to grow well past the release bound below.
	deadline := time.Now().Add(70 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case w := <-waiter:
			s.FailNow("result waiter returned for an unconfirmed close", "%v %v", w.event, w.err)
		case <-time.After(5 * time.Second):
		}
		s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, wfID, r.runID), "visibility must not show the unconfirmed close")
	}
	// A plain (non-waiting) history read does not show the closing batch either.
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, exec) {
		s.NotEqual(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, e.GetEventType(), "history read must not surface the unconfirmed close")
	}

	up()
	drainBlocked(blocked)
	released := time.Now()
	select {
	case w := <-waiter:
		s.Require().NoError(w.err)
		s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, w.event.GetEventType())
		s.Equal("done", decodeResult(w.event.GetWorkflowExecutionCompletedEventAttributes().GetResult()))
	case <-time.After(45 * time.Second):
		s.FailNow("result waiter not released after confirmation")
	}
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, s.visStatus(ctx, 0, ns.Name, wfID, r.runID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(500*time.Millisecond)))
	s.Less(time.Since(released), 20*time.Second, "close visibility released promptly after confirmation (rescheduled, not left in backoff)")
}

// (3) Continue-as-new: the old run's close and the new run's first workflow task are held until the
// passive has the CAN transition.
func (s *SyncReplicationTestSuite) TestCloseHeldContinueAsNew() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "g20-can-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, task, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
			ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
				WorkflowType:        &commonpb.WorkflowType{Name: "sync-replication-xdc"},
				TaskQueue:           tq,
				WorkflowRunTimeout:  durationpb.New(5 * time.Minute),
				WorkflowTaskTimeout: durationpb.New(time.Minute),
			},
		},
	})
	next := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEqual(r.runID, next, "CAN committed on A")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 10*time.Second), "the new run's first workflow task is held")
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, wfID, r.runID), "old run not closed in visibility")
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, next)
	s.False(exists, "B does not have the new run")

	up()
	drainBlocked(blocked)
	nextTask := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.Equal(next, nextTask.GetWorkflowExecution().GetRunId())
	exists, _, _ = s.runOnCluster(ctx, 1, ns.ID, wfID, next)
	s.True(exists, "the new run is dispatched only once B has it")
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, s.visStatus(ctx, 0, ns.Name, wfID, r.runID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

// (4) A completion callback of a replicated run is not invoked until the passive has the close.
func (s *SyncReplicationTestSuite) TestCloseHeldCompletionCallback() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	for _, c := range s.clusters {
		s.T().Cleanup(c.OverrideDynamicConfig(s.T(), callback.AllowedAddresses, []any{map[string]any{"Pattern": "*", "AllowInsecure": true}}))
	}
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "g20-callback-" + uuid.NewString()
	_, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:           ns.Name,
		WorkflowId:          wfID,
		WorkflowType:        &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue:           tq,
		RequestId:           uuid.NewString(),
		WorkflowRunTimeout:  durationpb.New(5 * time.Minute),
		WorkflowTaskTimeout: durationpb.New(time.Minute),
		Identity:            "sync-replication-test",
		Header:              syncHeader("fail", 5000),
		CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: srv.URL + "/cb"}}}},
	})
	s.Require().NoError(err)
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, task, completeWithResult("done"))
	time.Sleep(10 * time.Second) //nolint:forbidigo // observe that the callback is not invoked while held
	s.Zero(hits.Load(), "completion callback must not be invoked for an unconfirmed close")

	up()
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Positive(t, hits.Load(), "callback delivered once the close is confirmed")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(time.Second)))
}

// parentWithReplicatedChild starts a sync parent on A with a sync child, lets the parent react to
// ChildWorkflowExecutionStarted, and waits until the parent is fully replicated to B.
func (s *SyncReplicationTestSuite) parentWithReplicatedChild(ctx context.Context, ns bufferedEventsNamespace, prefix string) (parent, child *commonpb.WorkflowExecution, childTQ *taskqueuepb.TaskQueue) {
	parentTQ := s.newTQ()
	childTQ = s.newTQ()
	parentID, childID := prefix+"-parent-"+uuid.NewString(), prefix+"-child-"+uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, parentID, uuid.NewString(), parentTQ, "fail", 5000)
	s.Require().NoError(r.err)
	parent = &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: r.runID}
	first := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, 30*time.Second)
	cmd := startChildWorkflowCommand(childID, childTQ, 5*time.Minute)
	cmd.GetStartChildWorkflowExecutionCommandAttributes().Header = syncHeader("fail", 60_000)
	s.respondWFT(ctx, 0, first, cmd)
	var childRun string
	await.Require(ctx, s.T(), func(t *await.T) {
		childRun = s.currentRun(ctx, 0, ns.Name, childID)
		require.NotEmpty(t, childRun)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	child = &commonpb.WorkflowExecution{WorkflowId: childID, RunId: childRun}
	started := s.pollWFTEventually(ctx, 0, ns.Name, parentTQ, time.Minute)
	s.respondWFT(ctx, 0, started)
	await.Require(ctx, s.T(), func(t *await.T) {
		a := s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, parent)
		b := s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, parent)
		require.Len(t, b, len(a), "parent fully replicated to B")
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, childID, childRun))
		exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, childID, childRun)
		require.True(t, exists)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	return parent, child, childTQ
}

func childTerminations(events []*historypb.HistoryEvent) (versions []int64) {
	for _, e := range events {
		if e.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED {
			versions = append(versions, e.GetVersion())
		}
	}
	return versions
}

// TLA+ dispatchVersionCheck (NoOrphanEffects split-brain): forced failover A->B while A's namespace
// view and record are frozen (A still believes it is active, at failover version 1). B closes the
// replicated child (version 2). A must fire none of the close effects (parent notification, close
// visibility, result waiter). B's own close is held too: A, believing itself active, refuses B's
// barrier (G5/requesterActiveCheck). Once A's view catches up, A confirms, B delivers the close
// exactly once and A converges on it.
func (s *SyncReplicationTestSuite) TestCloseStaleViewFiresNoCloseEffects() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 6*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	parent, child, _ := s.parentWithReplicatedChild(ctx, ns, "g20-stale")
	waiter := s.closeWaiter(ctx, 0, ns.Name, child)

	refresh := failpointtest.Inject(s.T(), testcore.FailpointRegistry(s.clusters[0]), nsregistry.RefreshPause)
	refreshBlocked := refresh.Block()
	staleRecord := failpointtest.Inject(s.T(), testcore.FailpointRegistry(s.clusters[0]), nsregistry.StaleRecord, failpointtest.MayNotFire())
	staleRecord.On()
	_, err := s.clusters[0].FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: ns.Name, ReplicationConfig: replicationConfigActive(s.clusters[1].ClusterName()),
	})
	s.Require().NoError(err)
	s.Require().NoError(refreshBlocked(ctx), "A's namespace view is now frozen (stale: still active)")
	await.Require(ctx, s.T(), func(t *await.T) {
		d, err := s.clusters[1].FrontendClient().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns.Name})
		require.NoError(t, err)
		require.Equal(t, s.clusters[1].ClusterName(), d.GetReplicationConfig().GetActiveClusterName())
	}, replicationAwait)
	s.waitForNamespaceCacheRefresh()

	// B (the real active) closes the child.
	await.Require(ctx, s.T(), func(t *await.T) {
		_, err := s.clusters[1].FrontendClient().TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
			Namespace: ns.Name, WorkflowExecution: child, Reason: "closed on B",
		})
		require.NoError(t, err)
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	time.Sleep(15 * time.Second) //nolint:forbidigo // observe that the stale cluster fires nothing
	// First line of defense (pre-existing): A refuses to apply replication written at a failover version
	// newer than its own namespace view ("namespace failover version is not ..." -> retried), so B's
	// close does not even reach A's mutable state while A's record is stale. The gate's
	// dispatchVersionCheck (StaleView, unit-tested) covers any path that would get it there anyway.
	_, _, statusA := s.runOnCluster(ctx, 0, ns.ID, child.GetWorkflowId(), child.GetRunId())
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, statusA, "stale A does not apply B's newer-version close")
	for _, v := range childTerminations(s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, parent)) {
		s.Equal(int64(2), v, "A (stale view, version 1) must never notify the parent itself")
	}
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, child.GetWorkflowId(), child.GetRunId()),
		"A must not run the close visibility task while its view is stale")
	select {
	case w := <-waiter:
		s.FailNow("result waiter on the stale cluster returned", "%v %v", w.event, w.err)
	default:
	}

	staleRecord.Disable()
	refresh.Disable()
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, []int64{2}, childTerminations(s.getWorkflowHistory(ctx, t.AssertionT(), 1, ns.Name, parent)), "B notifies the parent exactly once")
		require.Equal(t, []int64{2}, childTerminations(s.getWorkflowHistory(ctx, t.AssertionT(), 0, ns.Name, parent)), "A converges on B's notification")
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, s.visStatus(ctx, 0, ns.Name, child.GetWorkflowId(), child.GetRunId()))
	}, await.Options(await.Timeout(3*time.Minute), await.PollFixed(2*time.Second)))
	select {
	case w := <-waiter:
		if w.err == nil {
			s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, w.event.GetEventType())
		}
	case <-time.After(30 * time.Second):
	}
}

// TLA+ requesterActiveCheck: forced failover A->B while A's namespace view is frozen (A still believes
// it is active). A accepts a sync start and writes X at its old version 1; X even streams to B. B serves
// barriers only for the requester that B itself considers active: A's barrier gets NOT_ACTIVE (never a
// "local" OK, never a pull), so A never dispatches X's workflow task.
func (s *SyncReplicationTestSuite) TestRequesterActiveCheckDeposedActive() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "g20-deposed-" + uuid.NewString()

	refresh := failpointtest.Inject(s.T(), testcore.FailpointRegistry(s.clusters[0]), nsregistry.RefreshPause)
	refreshBlocked := refresh.Block()
	staleRecord := failpointtest.Inject(s.T(), testcore.FailpointRegistry(s.clusters[0]), nsregistry.StaleRecord, failpointtest.MayNotFire())
	staleRecord.On()
	_, err := s.clusters[0].FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: ns.Name, ReplicationConfig: replicationConfigActive(s.clusters[1].ClusterName()),
	})
	s.Require().NoError(err)
	s.Require().NoError(refreshBlocked(ctx), "A's namespace view is now frozen (stale: still active)")
	await.Require(ctx, s.T(), func(t *await.T) {
		d, err := s.clusters[1].FrontendClient().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns.Name})
		require.NoError(t, err)
		require.Equal(t, s.clusters[1].ClusterName(), d.GetReplicationConfig().GetActiveClusterName())
	}, replicationAwait)
	s.waitForNamespaceCacheRefresh()

	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 1000)
	s.Require().True(commonsr.IsUnconfirmedError(r.err), "deposed A's sync start is never confirmed: %v", r.err)
	x := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEmpty(x)
	await.Require(ctx, s.T(), func(t *await.T) {
		exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, x)
		require.True(t, exists, "X streamed to B (so B could answer 'I already have it')")
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
	resp, err := s.clusters[1].AdminClient().EnsureReplicated(ctx, &adminservice.EnsureReplicatedRequest{
		NamespaceId: ns.ID, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: x}, ArchetypeId: chasm.WorkflowArchetypeID,
		VersionedTransition: &persistencespb.VersionedTransition{NamespaceFailoverVersion: 1, TransitionCount: 1},
		RequesterCluster:    s.clusters[0].ClusterName(),
	})
	s.Require().NoError(err)
	s.Equal(enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, resp.GetResult(), "B refuses the deposed requester: %s", resp.GetMessage())

	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 10*time.Second), "A never dispatches X")
	s.Equal(0, s.wftStartsAtVersion(ctx, 0, ns.Name, wfID, x, 1), "no workflow task of X started at A's version")
	staleRecord.Disable()
	refresh.Disable()
}
