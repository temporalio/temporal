package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Workflow-side command surface (surface-wf, decisions SURF-W-*): replicated local activity markers,
// continue-as-new with a replication header, implicit replication of RequestCancelExternal for every
// replicated run, and G20 coverage of every close path (fail / cancel / terminate / timeout).

func (s *SyncReplicationTestSuite) plainStart(ctx context.Context, ns, wfID string, tq *taskqueuepb.TaskQueue, runTimeout time.Duration) string {
	resp, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
		TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(runTimeout),
		WorkflowTaskTimeout: durationpb.New(time.Minute), Identity: "sync-replication-test",
	})
	s.Require().NoError(err)
	return resp.GetRunId()
}

func replicatedMarker(onUnavailable string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_RECORD_MARKER,
		Attributes: &commandpb.Command_RecordMarkerCommandAttributes{RecordMarkerCommandAttributes: &commandpb.RecordMarkerCommandAttributes{
			MarkerName: "LocalActivity",
			Details:    map[string]*commonpb.Payloads{"data": payloads.EncodeString("la-result")},
			Header:     syncHeader(onUnavailable, 2000),
		}},
	}
}

func plainActivityCommand(activityID string, tq *taskqueuepb.TaskQueue) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId: activityID, ActivityType: &commonpb.ActivityType{Name: "act"}, TaskQueue: tq,
			StartToCloseTimeout: durationpb.New(time.Minute),
		}},
	}
}

func continueAsNewCommand(tq *taskqueuepb.TaskQueue, header *commonpb.Header) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_ContinueAsNewWorkflowExecutionCommandAttributes{
			ContinueAsNewWorkflowExecutionCommandAttributes: &commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
				WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"}, TaskQueue: tq,
				WorkflowRunTimeout: durationpb.New(5 * time.Minute), WorkflowTaskTimeout: durationpb.New(time.Minute),
				Header: header,
			},
		},
	}
}

// SURF-W-LA (1): a workflow task completion that records a replicated local-activity marker holds every
// dispatch it creates (an activity WITHOUT its own replication header here) until the passive has the
// completion; the run was NOT sync-started. Then its result's reacting WFT is held too (act-complete).
func (s *SyncReplicationTestSuite) TestSurfaceWF_LocalActivityMarkerHoldsCompletionDispatches() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-la-" + uuid.NewString()
	runID := s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, first, replicatedMarker("fail"), plainActivityCommand("after-la", tq))
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 8*time.Second), "an activity scheduled with a replicated LA result must not be dispatched before confirmation")
	aNext := s.nextEventIDOn(ctx, 0, ns.Name, wfID, runID)
	s.Less(s.nextEventIDOn(ctx, 1, ns.Name, wfID, runID), aNext, "B does not have the LA result's completion yet")

	up()
	drainBlocked(blocked)
	at := s.pollATEventually(ctx, 0, ns.Name, tq, time.Minute)
	s.GreaterOrEqual(s.nextEventIDOn(ctx, 1, ns.Name, wfID, runID), aNext, "B has the LA result's completion once the activity is dispatched")

	up = s.passiveDown(1, ns.ID, false)
	s.completeActivityTask(ctx, at)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 8*time.Second), "the WFT reacting to that activity's result is held (act-complete)")
	up()
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute))
}

// SURF-W-LA (2): the NEXT workflow task after a replicated marker is held (marker/<id>), even when it is
// triggered by an ordinary (unreplicated) signal; and the run's close is held (the run became replicated).
func (s *SyncReplicationTestSuite) TestSurfaceWF_LocalActivityMarkerHoldsNextWorkflowTaskAndClose() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-la-next-" + uuid.NewString()
	runID := s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, first, replicatedMarker("fail"))
	_, err := s.clusters[0].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: ns.Name, WorkflowExecution: exec, SignalName: "plain", Identity: "sync-replication-test", RequestId: uuid.NewString(),
	})
	s.Require().NoError(err)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 8*time.Second), "the next WFT after a replicated LA marker is held until the passive has the marker")
	up()
	drainBlocked(blocked)
	next := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)

	// The run is now replicated (G20): its close is held while the passive is down.
	blocked = s.blockReplicationForWorkflow(1, wfID)
	up = s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, next, completeWithResult("done"))
	waiter := s.closeWaiter(ctx, 0, ns.Name, exec)
	select {
	case w := <-waiter:
		s.FailNow("result waiter returned for an unconfirmed close of an LA-replicated run", "%v %v", w.event, w.err)
	case <-time.After(10 * time.Second):
	}
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, wfID, runID))
	up()
	drainBlocked(blocked)
	select {
	case w := <-waiter:
		s.Require().NoError(w.err)
		s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, w.event.GetEventType())
	case <-time.After(time.Minute):
		s.FailNow("result waiter not released after confirmation")
	}
}

// SURF-W-LA control: a marker WITHOUT the header changes nothing (activity dispatched while the passive is down).
func (s *SyncReplicationTestSuite) TestSurfaceWF_PlainMarkerIsNotHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-la-plain-" + uuid.NewString()
	s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	defer up()
	m := replicatedMarker("fail")
	m.GetRecordMarkerCommandAttributes().Header = nil
	s.respondWFT(ctx, 0, first, m, plainActivityCommand("after-plain", tq))
	s.NotNil(s.pollATEventually(ctx, 0, ns.Name, tq, 30*time.Second), "control: unreplicated marker -> activity dispatched as today")
}

// SURF-W-CAN (1): continue-as-new with a replication header from a run that was NOT sync-started: the old
// run's close is held (still Running in visibility) and the new run's first WFT is held until the passive
// has the new run; then both are released.
func (s *SyncReplicationTestSuite) TestSurfaceWF_ContinueAsNewHeaderMakesChainReplicated() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-can-" + uuid.NewString()
	runID := s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, task, continueAsNewCommand(tq, syncHeader("fail", 2000)))
	next := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEqual(runID, next, "CAN committed on A")
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 10*time.Second), "the new run's first workflow task is held")
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, wfID, runID), "old run not closed in visibility")

	up()
	drainBlocked(blocked)
	nextTask := s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute)
	s.Equal(next, nextTask.GetWorkflowExecution().GetRunId())
	exists, _, _ := s.runOnCluster(ctx, 1, ns.ID, wfID, next)
	s.True(exists, "the new run is dispatched only once B has it")
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, s.visStatus(ctx, 0, ns.Name, wfID, runID))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))

	// The chain stays replicated: the successor's own close (a second CAN without any header) is held too.
	blocked = s.blockReplicationForWorkflow(1, wfID)
	up = s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, nextTask, continueAsNewCommand(tq, nil))
	third := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEqual(next, third)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 10*time.Second), "the third run's first workflow task is held (chain inherits)")
	up()
	drainBlocked(blocked)
	s.Equal(third, s.pollWFTEventually(ctx, 0, ns.Name, tq, 2*time.Minute).GetWorkflowExecution().GetRunId())
}

// SURF-W-CAN (2) control: a CAN without the header from an unreplicated run is not held.
func (s *SyncReplicationTestSuite) TestSurfaceWF_ContinueAsNewWithoutHeaderNotHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-can-plain-" + uuid.NewString()
	s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	defer up()
	s.respondWFT(ctx, 0, task, continueAsNewCommand(tq, nil))
	s.NotNil(s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second), "control: unreplicated CAN -> next run dispatched as today")
}

// SURF-W-CAN (3) bug fix: an ASYNC sync-started chain keeps ASYNC across continue-as-new. With the passive
// down, the successor's first WFT is released by its ASYNC deadline instead of being held (before the fix
// the successor's start barrier was always FAIL = hold forever).
func (s *SyncReplicationTestSuite) TestSurfaceWF_AsyncChainStaysAsyncAcrossContinueAsNew() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-can-async-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "async", 2000)
	s.Require().NoError(r.err)
	task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	defer up()
	s.respondWFT(ctx, 0, task, continueAsNewCommand(tq, nil))
	next := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEqual(r.runID, next)
	nt := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)
	s.Equal(next, nt.GetWorkflowExecution().GetRunId(), "ASYNC successor released by its deadline while the passive is down")
}

// SURF-W-CANCEL: a run replicated only through a replicated command (NOT sync-started) has its
// RequestCancelExternal replicated: the cancel request is not delivered to the target until the passive
// has the initiation.
func (s *SyncReplicationTestSuite) TestSurfaceWF_CancelExternalFromReplicatedRunHeld() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	defer s.enableSignals()()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	targetTQ := s.newTQ()
	target := "surfw-cancel-target-" + uuid.NewString()
	targetRun := s.plainStart(ctx, ns.Name, target, targetTQ, 5*time.Minute)
	wfID := "surfw-cancel-src-" + uuid.NewString()
	s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	// A replicated activity makes the run replicated (G20 flag) without a sync start.
	s.respondWFT(ctx, 0, first, syncActivityCommand("repl", tq, "fail", 60_000))
	at := s.pollATEventually(ctx, 0, ns.Name, tq, time.Minute)
	s.completeActivityTask(ctx, at)
	second := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, second, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_RequestCancelExternalWorkflowExecutionCommandAttributes{
			RequestCancelExternalWorkflowExecutionCommandAttributes: &commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes{
				Namespace: ns.Name, WorkflowId: target,
			},
		},
	})
	targetExec := &commonpb.WorkflowExecution{WorkflowId: target, RunId: targetRun}
	time.Sleep(8 * time.Second)
	s.False(hasEventType(s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, targetExec), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED),
		"cancel request must not reach the target before the passive has the initiation")
	up()
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.True(t, hasEventType(s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, targetExec), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED))
	}, await.Options(await.Timeout(time.Minute), await.PollFixed(time.Second)))
}

// SURF-W-CLOSE: G20 covers every close path of a replicated run, not only completion: failed, canceled,
// terminated (client API) and timed out (run timeout). Each close is invisible to a result waiter and to
// visibility until the passive confirms it, then released.
func (s *SyncReplicationTestSuite) TestSurfaceWF_EveryClosePathHeld() {
	cases := []struct {
		name  string
		close func(ctx context.Context, ns string, exec *commonpb.WorkflowExecution, task *workflowservice.PollWorkflowTaskQueueResponse)
		want  enumspb.EventType
		runTO time.Duration
	}{
		{"fail", func(ctx context.Context, ns string, exec *commonpb.WorkflowExecution, task *workflowservice.PollWorkflowTaskQueueResponse) {
			s.respondWFT(ctx, 0, task, &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{
					Failure: &failurepb.Failure{Message: "surfw"},
				}},
			})
		}, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, 5 * time.Minute},
		{"cancel", func(ctx context.Context, ns string, exec *commonpb.WorkflowExecution, task *workflowservice.PollWorkflowTaskQueueResponse) {
			s.respondWFT(ctx, 0, task, &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
				Attributes:  &commandpb.Command_CancelWorkflowExecutionCommandAttributes{CancelWorkflowExecutionCommandAttributes: &commandpb.CancelWorkflowExecutionCommandAttributes{}},
			})
		}, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, 5 * time.Minute},
		{"terminate", func(ctx context.Context, ns string, exec *commonpb.WorkflowExecution, _ *workflowservice.PollWorkflowTaskQueueResponse) {
			_, err := s.clusters[0].FrontendClient().TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: exec, Reason: "surfw", Identity: "sync-replication-test",
			})
			s.Require().NoError(err)
		}, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, 5 * time.Minute},
		{"timeout", func(context.Context, string, *commonpb.WorkflowExecution, *workflowservice.PollWorkflowTaskQueueResponse) {
			// the run timeout fires on its own
		}, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, 15 * time.Second},
	}
	for _, c := range cases {
		s.Run(c.name, func() {
			ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
			defer cancel()
			ns := s.createBufferedEventsNamespace(ctx)
			tq := s.newTQ()
			wfID := "surfw-close-" + c.name + "-" + uuid.NewString()
			resp, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: ns.Name, WorkflowId: wfID, WorkflowType: &commonpb.WorkflowType{Name: "sync-replication-xdc"},
				TaskQueue: tq, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(c.runTO),
				WorkflowTaskTimeout: durationpb.New(10 * time.Second), Identity: "sync-replication-test", Header: syncHeader("fail", 5000),
			})
			s.Require().NoError(err)
			exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: resp.GetRunId()}
			task := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
			blocked := s.blockReplicationForWorkflow(1, wfID)
			up := s.passiveDown(1, ns.ID, false)
			if c.name == "timeout" {
				s.respondWFT(ctx, 0, task) // no commands: the run stays open until its run timeout
			}
			c.close(ctx, ns.Name, exec, task)
			waiter := s.closeWaiter(ctx, 0, ns.Name, exec)
			hold := 15 * time.Second
			if c.name == "timeout" {
				hold = 30 * time.Second // past the 15s run timeout
			}
			select {
			case w := <-waiter:
				s.FailNow("result waiter returned for an unconfirmed "+c.name, "%v %v", w.event, w.err)
			case <-time.After(hold):
			}
			s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, s.visStatus(ctx, 0, ns.Name, wfID, exec.RunId), "visibility must not show the unconfirmed close")
			up()
			drainBlocked(blocked)
			select {
			case w := <-waiter:
				s.Require().NoError(w.err)
				s.Equal(c.want, w.event.GetEventType())
			case <-time.After(time.Minute):
				s.FailNow("result waiter not released after confirmation: " + c.name)
			}
		})
	}
}

// nextEventIDOn reads the run's next event id from one cluster's OWN copy (admin DescribeMutableState, no redirection).
func (s *SyncReplicationTestSuite) nextEventIDOn(ctx context.Context, clusterIdx int, ns, workflowID, runID string) int64 {
	resp, err := s.clusters[clusterIdx].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID}, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	if err != nil {
		return -1
	}
	return resp.GetDatabaseMutableState().GetNextEventId()
}

func hasEventType(evs []*historypb.HistoryEvent, t enumspb.EventType) bool {
	for _, e := range evs {
		if e.GetEventType() == t {
			return true
		}
	}
	return false
}

// SDK-5: the AwaitReplicated barrier activity is completed by the SERVER once its scheduling is confirmed: never
// dispatched to a worker, not completed while the passive is down, completed (identity history-service) and the
// reacting workflow task dispatched once confirmed.
func (s *SyncReplicationTestSuite) TestSurfaceWF_ServerCompletesAwaitReplicatedBarrier() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-barrier-" + uuid.NewString()
	runID := s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	exec := &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: runID}
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	barrier := syncActivityCommand("barrier", tq, "fail", 60_000)
	barrier.GetScheduleActivityTaskCommandAttributes().ActivityType = &commonpb.ActivityType{Name: "__temporal_replication_barrier"}
	s.respondWFT(ctx, 0, first, barrier)
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 8*time.Second), "the barrier is never dispatched to a worker")
	s.False(hasEventType(s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, exec), enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED),
		"not completed while unconfirmed")
	up()
	drainBlocked(blocked)
	next := s.pollWFTEventually(ctx, 0, ns.Name, tq, time.Minute)
	s.Equal(runID, next.GetWorkflowExecution().GetRunId())
	var identity string
	for _, e := range s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, exec) {
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			identity = a.GetIdentity()
		}
	}
	s.Equal("history-service", identity)
	s.True(hasEventType(s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, exec), enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED))
}

// SDK-5 control: with history.syncReplicationServerCompletesBarrier=false the barrier is dispatched to a worker as before.
func (s *SyncReplicationTestSuite) TestSurfaceWF_ServerCompletesBarrierOffDispatches() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	a := s.clusters[0].OverrideDynamicConfig(s.T(), dynamicconfig.SyncReplicationServerCompletesBarrier, false)
	defer a()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-barrier-off-" + uuid.NewString()
	s.plainStart(ctx, ns.Name, wfID, tq, 5*time.Minute)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	barrier := syncActivityCommand("barrier", tq, "fail", 60_000)
	barrier.GetScheduleActivityTaskCommandAttributes().ActivityType = &commonpb.ActivityType{Name: "__temporal_replication_barrier"}
	s.respondWFT(ctx, 0, first, barrier)
	at := s.pollATEventually(ctx, 0, ns.Name, tq, time.Minute)
	s.Equal("__temporal_replication_barrier", at.GetActivityType().GetName())
}

// SURF-W-LA x forced failover: the completion recording a replicated LA result (marker + an activity WITHOUT its own
// replication option) is committed on A but never reaches B. A never dispatches the activity. After a forced
// failover B re-dispatches the workflow task from BEFORE the result (worker-crash semantics: the LA would run
// again), and the lost branch's activity is never dispatched anywhere.
func (s *SyncReplicationTestSuite) TestSurfaceWF_LocalActivityForcedFailoverLooksLikeWorkerCrash() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-la-fo-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)

	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, first, replicatedMarker("fail"), plainActivityCommand("lost-branch", tq))
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 6*time.Second), "held on A")

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	// B: the workflow task is re-run from before the LA result (its history has no marker).
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, 2*time.Minute)
	s.Equal(r.runID, task.GetWorkflowExecution().GetRunId())
	s.False(hasEventType(task.GetHistory().GetEvents(), enumspb.EVENT_TYPE_MARKER_RECORDED), "B never had the unconfirmed LA result")
	s.Nil(s.pollAT(ctx, 1, ns.Name, tq, 3*time.Second), "the lost branch's activity is not on B")
	s.Nil(s.pollAT(ctx, 0, ns.Name, tq, 3*time.Second), "and the demoted A never dispatches it")
	s.respondWFT(ctx, 1, task, completeWithResult("done-on-B"))
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		evs := s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID})
		require.True(t, hasEventType(evs, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED), "A converges on B's branch")
		require.False(t, hasEventType(evs, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED), "the lost activity never started")
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(2*time.Second)))
}

// SURF-W-CAN x forced failover: a continue-as-new (header-replicated, run not sync-started) committed on A but not on
// B. The successor never runs on A; after the forced failover B still has the old run open and re-runs its workflow
// task; the old active converges on B's branch (the successor A created never ran anywhere).
func (s *SyncReplicationTestSuite) TestSurfaceWF_ContinueAsNewForcedFailoverSuccessorNeverRan() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	ns := s.createBufferedEventsNamespace(ctx)
	tq := s.newTQ()
	wfID := "surfw-can-fo-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns.Name, wfID, uuid.NewString(), tq, "fail", 5000)
	s.Require().NoError(r.err)
	first := s.pollWFTEventually(ctx, 0, ns.Name, tq, 30*time.Second)
	blocked := s.blockReplicationForWorkflow(1, wfID)
	up := s.passiveDown(1, ns.ID, false)
	s.respondWFT(ctx, 0, first, continueAsNewCommand(tq, syncHeader("fail", 2000)))
	successor := s.currentRun(ctx, 0, ns.Name, wfID)
	s.Require().NotEqual(r.runID, successor)
	s.Nil(s.pollWFT(ctx, 0, ns.Name, tq, 6*time.Second), "successor held on A")

	s.failoverToNewActiveCluster(ctx, ns.Name)
	up()
	task := s.pollWFTEventually(ctx, 1, ns.Name, tq, 2*time.Minute)
	s.Equal(r.runID, task.GetWorkflowExecution().GetRunId(), "B re-runs the OLD run's task (the CAN never reached it)")
	s.respondWFT(ctx, 1, task, completeWithResult("done-on-B"))
	drainBlocked(blocked)
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, r.runID, s.currentRun(ctx, 0, ns.Name, wfID), "A converges on B: the old run is current")
		evs := s.getWorkflowHistory(ctx, s.T(), 0, ns.Name, &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: r.runID})
		require.True(t, hasEventType(evs, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED))
	}, await.Options(await.Timeout(2*time.Minute), await.PollFixed(2*time.Second)))
	// The successor may be gone (conflict resolution) or kept as a zombie; either way it never ran.
	if resp, err := s.clusters[0].FrontendClient().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns.Name, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID, RunId: successor},
	}); err == nil {
		s.False(hasEventType(resp.GetHistory().GetEvents(), enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED), "the successor A created never ran")
	}
}
