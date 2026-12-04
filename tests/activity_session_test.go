package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/server/api/matchingservice/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestSessionActivityWithoutPlacementRollsBackCommands(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t)
	tv := env.Tv()
	started, err := env.FrontendClient().StartWorkflowExecution(t.Context(), &workflowservice.StartWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RequestId: tv.Any().String(),
		WorkflowType: tv.WorkflowType(), TaskQueue: tv.TaskQueue(),
		WorkflowRunTimeout: durationpb.New(time.Minute), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
	})
	require.NoError(t, err)
	poller := taskpoller.New(t, env.FrontendClient(), env.Namespace().String())
	_, err = poller.PollAndHandleWorkflowTask(tv, func(_ *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		var commands []*commandpb.Command
		for _, useSession := range []bool{false, true} {
			sessionOptions := &sessionpb.ActivitySessionOptions{}
			id := "regular-activity"
			if useSession {
				id = "session-activity"
				sessionOptions.Placement = &sessionpb.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}
			}
			commands = append(commands, &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: id, ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(time.Second),
					SessionOptions:      sessionOptions,
				}},
			})
		}
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: commands}, nil
	})
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.ErrorContains(t, err, "require the workflow to be bound to a worker servicing sessions")
	execution := tv.WithRunID(started.RunId).WorkflowExecution()
	failed := false
	for _, event := range env.RequireHistoryWithT(t, execution) {
		require.NotEqual(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, event.GetEventType())
		if attrs := event.GetWorkflowTaskFailedEventAttributes(); attrs != nil {
			failed = true
			require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES, attrs.GetCause())
		}
	}
	require.True(t, failed)
	description, err := env.FrontendClient().DescribeWorkflowExecution(t.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Empty(t, description.GetPendingActivities())
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, description.GetWorkflowExecutionInfo().GetStatus())
}

func TestWorkflowSessionActivityRouting(t *testing.T) {
	t.Parallel()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true),
	)
	tv := env.Tv()
	_, err := env.FrontendClient().StartWorkflowExecution(t.Context(), &workflowservice.StartWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RequestId: tv.Any().String(),
		WorkflowType: tv.WorkflowType(), TaskQueue: tv.TaskQueue(),
		WorkflowRunTimeout: durationpb.New(time.Minute), WorkflowTaskTimeout: durationpb.New(30 * time.Second),
	})
	require.NoError(t, err)
	poller := taskpoller.New(t, env.FrontendClient(), env.Namespace().String())
	// A worker polls its sticky activity queue from startup; without a recent poll Matching treats it as gone.
	_, err = poller.PollActivityTask(&workflowservice.PollActivityTaskQueueRequest{
		TaskQueue: tv.StickyTaskQueue(), SessionOptions: multiSessionWorkerOptions(),
		WorkerInstanceKey: tv.StickyTaskQueue().GetName(),
	}).HandleTask(tv, func(*workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
		require.FailNow(t, "no activity task expected while registering the sticky activity poller")
		return nil, nil
	}, taskpoller.WithTimeout(stickyPollTimeout))
	require.Error(t, err)
	_, err = poller.PollWorkflowTask(&workflowservice.PollWorkflowTaskQueueRequest{
		SessionOptions: multiSessionWorkerOptions(), WorkerInstanceKey: tv.StickyTaskQueue().GetName(),
	}).HandleTask(tv, func(_ *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		var commands []*commandpb.Command
		for _, useSession := range []bool{false, true} {
			sessionOptions := &sessionpb.ActivitySessionOptions{}
			id := "regular-activity"
			if useSession {
				id = "session-activity"
				sessionOptions.Placement = &sessionpb.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}}
			}
			commands = append(commands, &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: id, ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
					ScheduleToCloseTimeout: durationpb.New(time.Minute), ScheduleToStartTimeout: durationpb.New(time.Minute),
					StartToCloseTimeout: durationpb.New(30 * time.Second), RequestEagerExecution: false,
					RetryPolicy:    &commonpb.RetryPolicy{InitialInterval: durationpb.New(10 * time.Millisecond), BackoffCoefficient: 1, MaximumAttempts: 2},
					SessionOptions: sessionOptions,
				}},
			})
		}
		return &workflowservice.RespondWorkflowTaskCompletedRequest{StickyAttributes: tv.StickyExecutionAttributes(time.Minute), Commands: commands}, nil
	}, taskpoller.WithContext(t.Context()))
	require.NoError(t, err)
	stickyPoller := poller.PollActivityTask(&workflowservice.PollActivityTaskQueueRequest{
		TaskQueue: tv.StickyTaskQueue(), SessionOptions: multiSessionWorkerOptions(),
		WorkerInstanceKey: tv.StickyTaskQueue().GetName(),
	})
	_, err = stickyPoller.HandleTask(tv, func(task *workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
		require.Equal(t, "session-activity", task.ActivityId)
		require.Equal(t, int32(1), task.Attempt)
		return nil, temporal.NewApplicationError("retry on the same sticky destination", "retryable")
	}, taskpoller.WithContext(t.Context()))
	require.NoError(t, err)
	_, err = stickyPoller.HandleTask(tv, func(task *workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
		require.Equal(t, "session-activity", task.ActivityId)
		require.Equal(t, int32(2), task.Attempt)
		return &workflowservice.RespondActivityTaskCompletedRequest{}, nil
	}, taskpoller.WithContext(t.Context()))
	require.NoError(t, err)
	_, err = poller.PollAndHandleActivityTask(tv, func(task *workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
		require.Equal(t, "regular-activity", task.ActivityId)
		return &workflowservice.RespondActivityTaskCompletedRequest{}, nil
	}, taskpoller.WithContext(t.Context()))
	require.NoError(t, err)
	description, err := env.FrontendClient().DescribeWorkflowExecution(t.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: tv.WorkflowExecution(),
	})
	require.NoError(t, err)
	require.Empty(t, description.GetPendingActivities())
}

/*
TestMultiSessionWorkerVersioningModes tests which worker versioning a multi-session worker can poll with:
 1. A multi-session worker polling with build-ID versioning is rejected: its bindings do not follow build-ID
    versioning.
 2. A multi-session worker polling with Worker Deployment versioning is accepted.
*/
func (s *Versioning3Suite) TestMultiSessionWorkerVersioningModes() {
	env := s.setupEnv(
		testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true),
	)
	tv := env.Tv()
	poll := func(request *workflowservice.PollWorkflowTaskQueueRequest) error {
		ctx, cancel := context.WithTimeout(s.Context(), stickyPollTimeout)
		defer cancel()
		request.Namespace = env.Namespace().String()
		request.TaskQueue = tv.TaskQueue()
		request.SessionOptions = multiSessionWorkerOptions()
		request.WorkerInstanceKey = tv.StickyTaskQueue().GetName()
		_, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, request)
		return err
	}

	err := poll(&workflowservice.PollWorkflowTaskQueueRequest{
		//nolint:staticcheck // SA1019: build-ID versioning is deprecated; checks that multi-session workers reject it.
		WorkerVersionCapabilities: &commonpb.WorkerVersionCapabilities{BuildId: tv.BuildID(), UseVersioning: true},
	})
	s.Require().ErrorAs(err, new(*serviceerror.InvalidArgument))
	s.Require().ErrorContains(err, "multi-session workers do not support this worker versioning mode yet")

	s.Require().NoError(poll(&workflowservice.PollWorkflowTaskQueueRequest{DeploymentOptions: tv.WorkerDeploymentOptions(true)}))
}

/*
TestMultiSessionPinnedWorkflowStaysOnBoundWorker tests that a pinned workflow bound to a multi-session worker stays
bound when the task queue's Current version moves:
 1. Worker A on v1, the Current version, starts the workflow, which pins it to v1 and binds it to A.
 2. Current moves to v2.
 3. The next workflow task is delivered on A's sticky queue: a pinned workflow does not follow Current.
*/
func (s *Versioning3Suite) TestMultiSessionPinnedWorkflowStaysOnBoundWorker() {
	env := s.setupEnv(testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true))
	tv1 := env.Tv().WithBuildIDNumber(1)
	tv2 := tv1.WithBuildIDNumber(2)
	e := newVersionedSessionMoveEnv(s.T(), env, tv1, vbPinned, map[string]*testvars.TestVars{"A": tv1})
	env.setTaskQueueRouting(s, tv1, 1, tv1, nil)
	env.startWorkflow(s, tv1, nil)
	e.completeOn("A", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("A")

	env.setTaskQueueRouting(s, tv1, 2, tv2, nil, tv1)
	e.registerStickyPoller("A")
	env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	e.completeOn("A", e.stickyQueue("A"), 5*time.Second)
	e.requireBoundTo("A")
	env.verifyWorkflowVersioning(s, tv1, vbPinned, tv1.Deployment(), nil, nil)
}

/*
TestMultiSessionPinnedOverrideMovesSession tests moving a pinned workflow bound to a multi-session worker to another
version with a versioning override:
 1. Worker A on v1 starts the workflow, which pins it to v1, binds it to A, and schedules a session activity queued on
    A's sticky activity queue.
 2. A pinned override to v1.1 releases the binding and, since the session activity waits for a binding, schedules a
    workflow task.
 3. Worker B on v1.1 starts that task from the normal queue, which binds the workflow to B.
 4. The session activity follows the workflow to B's sticky activity queue.
*/
func (s *Versioning3Suite) TestMultiSessionPinnedOverrideMovesSession() {
	env := s.setupEnv(testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true))
	t := s.T()
	tv1 := env.Tv().WithBuildIDNumber(1)
	tv11 := tv1.WithBuildIDNumber(11)
	e := newVersionedSessionMoveEnv(t, env, tv1, vbPinned, map[string]*testvars.TestVars{"A": tv1, "B": tv11})
	// v1.1 is registered in the task queue, as the override requires.
	env.setTaskQueueRouting(s, tv1, 1, tv1, nil, tv11)
	env.startWorkflow(s, tv1, nil)
	e.registerStickyActivityPoller("A")
	e.completeOn("A", tv1.TaskQueue(), 30*time.Second, e.scheduleSessionActivity("session-activity"))
	e.requireBoundTo("A")

	_, err := env.FrontendClient().UpdateWorkflowExecutionOptions(t.Context(), &workflowservice.UpdateWorkflowExecutionOptionsRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: tv1.WorkflowExecution(),
		WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{VersioningOverride: s.makePinnedOverride(tv11)},
		UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"versioning_override"}},
	})
	require.NoError(t, err)
	e.requireBoundTo("")

	e.registerStickyActivityPoller("B")
	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, vbPinned, tv11.Deployment(), s.makePinnedOverride(tv11), nil)
	e.requireSessionActivityOn(e.stickyQueue("B"))
}

/*
TestMultiSessionPinnedUpgradeOnContinueAsNew tests a pinned workflow bound to a multi-session worker moving to a new
Current version by continuing as new:
 1. Worker A on v1, the Current version, starts the workflow, which pins it to v1 and binds it to A.
 2. Current moves to v2. The next workflow task is delivered on A's sticky queue and reports the target version change.
 3. A continues the workflow as new with the auto-upgrade initial behavior. A run that upgrades does not inherit
    the binding, so the new run starts unbound.
 4. The new run's first workflow task goes to the normal queue, where worker B on v2 starts it and binds the new run.
*/
func (s *Versioning3Suite) TestMultiSessionPinnedUpgradeOnContinueAsNew() {
	env := s.setupEnv(testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true))
	t := s.T()
	tv1 := env.Tv().WithBuildIDNumber(1)
	tv2 := tv1.WithBuildIDNumber(2)
	e := newVersionedSessionMoveEnv(t, env, tv1, vbPinned, map[string]*testvars.TestVars{"A": tv1, "B": tv2})
	env.setTaskQueueRouting(s, tv1, 1, tv1, nil)
	firstRun := tv1.WithRunID(env.startWorkflow(s, tv1, nil))
	e.completeOn("A", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("A")

	env.setTaskQueueRouting(s, tv1, 2, tv2, nil, tv1)
	e.registerStickyPoller("A")
	env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	err := e.pollWorkflowTask("A", e.stickyQueue("A"), 10*time.Second, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		events := task.GetHistory().GetEvents()
		started := events[len(events)-1].GetWorkflowTaskStartedEventAttributes()
		require.NotNil(t, started)
		require.True(t, started.GetTargetWorkerDeploymentVersionChanged())
		return e.workflowTaskCompletion("A", upgradeOnContinueAsNewCmd(tv1)), nil
	})
	require.NoError(t, err)
	description, err := env.FrontendClient().DescribeWorkflowExecution(t.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: tv1.WorkflowID()},
	})
	require.NoError(t, err)
	newRun := description.GetWorkflowExecutionInfo().GetExecution()
	require.NotEqual(t, firstRun.RunID(), newRun.GetRunId())
	history := env.SdkClient().GetWorkflowHistory(t.Context(), newRun.GetWorkflowId(), newRun.GetRunId(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	startedEvent, err := history.Next()
	require.NoError(t, err)
	require.Nil(t, startedEvent.GetWorkflowExecutionStartedEventAttributes().GetInheritedSessionInfo())
	e.requireBoundTo("")

	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, vbPinned, tv2.Deployment(), nil, nil)
}

// autoUpgradeSessionMove is how a task of an auto-upgrade workflow bound to a multi-session worker meets the change of
// the task queue's target version.
type autoUpgradeSessionMove int

const (
	// The next workflow task is pushed to the bound worker's sticky queue after the target changed to v2.
	moveOnPush autoUpgradeSessionMove = iota
	// The workflow task waits in the bound worker's sticky backlog when the target changes to v2.
	moveOnBackloggedWorkflowTask
	// The session activity waits in the bound worker's sticky activity backlog when the target changes to v2. It stays
	// there; the workflow task its completion schedules moves the workflow.
	moveOnBackloggedSessionActivity
	// The target changes by ramping v2 to 100%, and the next workflow task is pushed.
	moveOnRamping
	// Current is unset, so the target is unversioned, and the next workflow task is pushed.
	moveOnRollbackToUnversioned
)

func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesSession_Push() {
	s.testMultiSessionAutoUpgradeMovesSession(moveOnPush)
}

func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesSession_BackloggedWorkflowTask() {
	s.testMultiSessionAutoUpgradeMovesSession(moveOnBackloggedWorkflowTask)
}

func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesSession_BackloggedSessionActivity() {
	s.testMultiSessionAutoUpgradeMovesSession(moveOnBackloggedSessionActivity)
}

func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesSession_Ramping() {
	s.testMultiSessionAutoUpgradeMovesSession(moveOnRamping)
}

func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesSession_RollbackToUnversioned() {
	s.testMultiSessionAutoUpgradeMovesSession(moveOnRollbackToUnversioned)
}

/*
testMultiSessionAutoUpgradeMovesSession tests that an auto-upgrade workflow bound to a multi-session worker moves to the
task queue's new target version:
 1. Worker A on v1, the Current version, starts the workflow as auto-upgrade, which binds it to A.
 2. The target moves to v2, or to unversioned. Matching refuses the next workflow task on A's sticky queue, whether
    pushed there or waiting in A's backlog, and the workflow is unbound. A session activity waiting in A's backlog
    stays there: A runs it on v1, and its completion schedules that workflow task.
 3. Worker B on the target starts the workflow task from the normal queue, which moves the workflow to the target and
    binds it to B.
*/
func (s *Versioning3Suite) testMultiSessionAutoUpgradeMovesSession(move autoUpgradeSessionMove) {
	env := s.setupEnv(testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true))
	tv1 := env.Tv().WithBuildIDNumber(1)
	tv2 := tv1.WithBuildIDNumber(2)
	versions := map[string]*testvars.TestVars{"A": tv1, "B": tv2}
	behavior, target := vbUnpinned, tv2.Deployment()
	if move == moveOnRollbackToUnversioned {
		delete(versions, "B")
		behavior, target = vbUnspecified, nil
	}
	e := newVersionedSessionMoveEnv(s.T(), env, tv1, vbUnpinned, versions)
	env.setTaskQueueRouting(s, tv1, 1, tv1, nil)
	env.startWorkflow(s, tv1, nil)
	if move == moveOnBackloggedSessionActivity {
		e.registerStickyActivityPoller("A")
		e.completeOn("A", tv1.TaskQueue(), 30*time.Second, e.scheduleSessionActivity("session-activity"))
		e.awaitQueuedOn("A", enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	} else {
		e.completeOn("A", tv1.TaskQueue(), 30*time.Second)
	}
	e.requireBoundTo("A")
	if move == moveOnBackloggedWorkflowTask {
		// A is alive and not polling, so the workflow task waits in its sticky backlog.
		e.registerStickyPoller("A")
		env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
		e.awaitQueuedOn("A", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
	}

	switch move {
	case moveOnRamping:
		env.setTaskQueueRouting(s, tv1, 2, tv1, tv2)
	case moveOnRollbackToUnversioned:
		env.setTaskQueueRouting(s, tv1, 2, nil, nil, tv1)
	default:
		env.setTaskQueueRouting(s, tv1, 2, tv2, nil, tv1)
	}
	switch move {
	case moveOnPush, moveOnRamping, moveOnRollbackToUnversioned:
		e.registerStickyPoller("A")
		env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	case moveOnBackloggedSessionActivity:
		require.Equal(s.T(), "session-activity", e.completeActivityAs("A", e.stickyQueue("A")).GetActivityId())
	default:
	}

	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, behavior, target, nil, nil)
}

/*
TestMultiSessionAutoUpgradeInFlightWorkflowTaskKeepsSessionActivities tests a target version change while the bound
worker runs a workflow task:
 1. Worker A on v1 binds an auto-upgrade workflow with a session activity waiting in A's sticky activity backlog.
 2. A starts the next workflow task, and Current moves to v2 before A completes it.
 3. The workflow stays bound to A, and A still gets the session activity: an activity never moves a binding, so
    nothing unbinds the workflow while its workflow task runs.
 4. The activity's completion schedules a workflow task, which Matching refuses on A's sticky queue; worker B on v2
    starts it from the normal queue and binds the workflow.
*/
func (s *Versioning3Suite) TestMultiSessionAutoUpgradeInFlightWorkflowTaskKeepsSessionActivities() {
	env := s.setupEnv(testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true))
	t := s.T()
	tv1 := env.Tv().WithBuildIDNumber(1)
	tv2 := tv1.WithBuildIDNumber(2)
	e := newVersionedSessionMoveEnv(t, env, tv1, vbUnpinned, map[string]*testvars.TestVars{"A": tv1, "B": tv2})
	env.setTaskQueueRouting(s, tv1, 1, tv1, nil)
	env.startWorkflow(s, tv1, nil)
	e.registerStickyActivityPoller("A")
	e.completeOn("A", tv1.TaskQueue(), 30*time.Second, e.scheduleSessionActivity("session-activity"))
	e.awaitQueuedOn("A", enumspb.TASK_QUEUE_TYPE_ACTIVITY)

	e.registerStickyPoller("A")
	env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	err := e.pollWorkflowTask("A", e.stickyQueue("A"), 10*time.Second, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		env.setTaskQueueRouting(s, tv1, 2, tv2, nil, tv1)
		return e.workflowTaskCompletion("A"), nil
	})
	require.NoError(t, err)
	e.requireBoundTo("A")
	// A live user data change re-reads the backlog in another goroutine. Reloading A's sticky activity queue reads the
	// activity back against v2 before A polls, so a refusal would unbind the workflow and leave A nothing to poll.
	_, err = env.GetTestCluster().MatchingClient().ForceUnloadTaskQueuePartition(t.Context(), &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId: env.NamespaceID().String(),
		TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
			TaskQueue: tv1.TaskQueue().GetName(), TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			PartitionId: &taskqueuespb.TaskQueuePartition_StickyName{StickyName: e.stickyQueue("A").GetName()},
		},
	})
	require.NoError(t, err)
	require.Equal(t, "session-activity", e.completeActivityAs("A", e.stickyQueue("A")).GetActivityId())

	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, vbUnpinned, tv2.Deployment(), nil, nil)
}

/*
TestStickyAutoUpgradeWorkflowFollowsRollbackToUnversioned tests that an ordinary sticky auto-upgrade workflow moves to
unversioned workers as soon as Current is rolled back to unversioned:
 1. A versioned worker on v1, the Current version, completes the first workflow task with a sticky queue whose
    schedule-to-start timeout is a minute.
 2. Current is unset, and the worker stays alive on its sticky queue.
 3. The next workflow task reaches an unversioned worker on the normal queue well before the sticky timeout: Matching
    refuses it on the sticky queue at once.
*/
func (s *Versioning3Suite) TestStickyAutoUpgradeWorkflowFollowsRollbackToUnversioned() {
	env := s.setupEnv()
	t := s.T()
	tv1 := env.Tv().WithBuildIDNumber(1)
	env.setTaskQueueRouting(s, tv1, 1, tv1, nil)
	env.startWorkflow(s, tv1, nil)
	env.pollWftAndHandle(s, tv1, false, nil, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		response := env.respondEmptyWft(tv1, true, vbUnpinned)
		response.StickyAttributes.ScheduleToStartTimeout = durationpb.New(time.Minute)
		return response, nil
	})
	env.verifyWorkflowStickyQueue(s, tv1)

	env.setTaskQueueRouting(s, tv1, 2, nil, nil, tv1)
	env.warmUpSticky(s, tv1)
	env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	poller := taskpoller.New(t, env.FrontendClient(), env.Namespace().String())
	_, err := poller.PollWorkflowTask(&workflowservice.PollWorkflowTaskQueueRequest{
		TaskQueue: tv1.TaskQueue(), DeploymentOptions: tv1.WorkerDeploymentOptions(false),
	}).HandleTask(tv1, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		return env.respondEmptyWft(tv1, false, vbUnspecified), nil
	}, taskpoller.WithTimeout(20*time.Second))
	require.NoError(t, err)
	env.verifyWorkflowVersioning(s, tv1, vbUnspecified, nil, nil, nil)
}
