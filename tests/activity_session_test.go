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
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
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
	s.ErrorAs(err, new(*serviceerror.InvalidArgument))
	s.ErrorContains(err, "multi-session workers do not support this worker versioning mode yet")

	s.NoError(poll(&workflowservice.PollWorkflowTaskQueueRequest{DeploymentOptions: tv.WorkerDeploymentOptions(true)}))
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
    B completes it as pinned, so the new run is pinned to v2.
 5. The new run's next workflow task is delivered on B's sticky queue, and the new run stays pinned to v2.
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

	e.registerStickyPoller("B")
	env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	e.completeOn("B", e.stickyQueue("B"), 5*time.Second)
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
	// The session activity waits in the bound worker's sticky activity backlog when the target changes to v2.
	moveOnBackloggedSessionActivity
	// The target changes by ramping v2 to 100%, and the next workflow task is pushed.
	moveOnRamping
	// Current is unset, so the target is unversioned, and the next workflow task is pushed.
	moveOnRollbackToUnversioned
	// As moveOnPush; then Current moves back to v1, and the next workflow task is pushed to B.
	moveBackOnRollbackToPreviousCurrent
	// As moveOnRamping; then the ramp is removed, leaving v1 Current, and the next workflow task is pushed to B.
	moveBackOnRampRemoved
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

func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesSession_RollbackToPreviousCurrent() {
	s.testMultiSessionAutoUpgradeMovesSession(moveBackOnRollbackToPreviousCurrent)
}

func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesSession_RampRemoved() {
	s.testMultiSessionAutoUpgradeMovesSession(moveBackOnRampRemoved)
}

/*
testMultiSessionAutoUpgradeMovesSession tests that an auto-upgrade workflow bound to a multi-session worker moves to the
task queue's new target version:
 1. Worker A on v1, the Current version, starts the workflow as auto-upgrade, which binds it to A.
 2. The target moves to v2, or to unversioned. Matching refuses the next workflow task, or the session activity, on
    A's sticky queue, whether pushed there or waiting in A's backlog, and the workflow is unbound. An unbind for a
    session activity schedules the workflow task.
 3. Worker B on the target starts the workflow task from the normal queue, which moves the workflow to the target and
    binds it to B. A refused session activity follows the workflow to B's sticky activity queue.
 4. When the target moves back to v1, as Current rolled back to v1 or v2's ramp removed, Matching refuses the next
    workflow task on B's sticky queue, and A starts it from the normal queue, which moves the workflow back to v1 and
    binds it to A.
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
	case moveOnRamping, moveBackOnRampRemoved:
		env.setTaskQueueRouting(s, tv1, 2, tv1, tv2)
	case moveOnRollbackToUnversioned:
		env.setTaskQueueRouting(s, tv1, 2, nil, nil, tv1)
	default:
		env.setTaskQueueRouting(s, tv1, 2, tv2, nil, tv1)
	}
	switch move {
	case moveOnPush, moveOnRamping, moveOnRollbackToUnversioned, moveBackOnRollbackToPreviousCurrent, moveBackOnRampRemoved:
		e.registerStickyPoller("A")
		env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	case moveOnBackloggedSessionActivity:
		e.registerStickyActivityPoller("B")
	default:
	}

	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, behavior, target, nil, nil)
	switch move {
	case moveOnBackloggedSessionActivity:
		e.requireSessionActivityOn(e.stickyQueue("B"))
	case moveBackOnRollbackToPreviousCurrent, moveBackOnRampRemoved:
		env.setTaskQueueRouting(s, tv1, 3, tv1, nil, tv2)
		e.registerStickyPoller("B")
		env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
		e.completeOn("A", tv1.TaskQueue(), 30*time.Second)
		e.requireBoundTo("A")
		env.verifyWorkflowVersioning(s, tv1, vbUnpinned, tv1.Deployment(), nil, nil)
	default:
	}
}

/*
TestMultiSessionAutoUpgradeMovesPushedSessionActivity tests a session activity pushed to the bound worker after the
task queue's target version changed:
 1. Worker A on v1, the Current version, binds an auto-upgrade workflow and stays alive on its sticky activity queue.
 2. A starts the next workflow task, Current moves to v2, and A completes the task scheduling a session activity.
 3. Matching refuses the activity pushed to A's sticky activity queue, as A is not on the target version, which
    unbinds the workflow and schedules a workflow task.
 4. Worker B on v2 starts that task from the normal queue, which binds the workflow to B, and the session activity
    follows the workflow to B's sticky activity queue.
*/
func (s *Versioning3Suite) TestMultiSessionAutoUpgradeMovesPushedSessionActivity() {
	env := s.setupEnv(testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true))
	t := s.T()
	tv1 := env.Tv().WithBuildIDNumber(1)
	tv2 := tv1.WithBuildIDNumber(2)
	e := newVersionedSessionMoveEnv(t, env, tv1, vbUnpinned, map[string]*testvars.TestVars{"A": tv1, "B": tv2})
	env.setTaskQueueRouting(s, tv1, 1, tv1, nil)
	env.startWorkflow(s, tv1, nil)
	e.completeOn("A", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("A")

	// A polled its sticky activity queue recently, so Matching refuses the activity only for its version.
	e.registerStickyActivityPoller("A")
	e.registerStickyPoller("A")
	env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	err := e.pollWorkflowTask("A", e.stickyQueue("A"), 10*time.Second, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		env.setTaskQueueRouting(s, tv1, 2, tv2, nil, tv1)
		return e.workflowTaskCompletion("A", e.scheduleSessionActivity("session-activity")), nil
	})
	require.NoError(t, err)
	e.awaitUnbound()

	e.registerStickyActivityPoller("B")
	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, vbUnpinned, tv2.Deployment(), nil, nil)
	e.requireSessionActivityOn(e.stickyQueue("B"))
}

/*
TestMultiSessionAutoUpgradeCompletionRebindsRefusedSessionActivity tests a session activity refused while the bound
worker runs a workflow task:
 1. Worker A on v1 binds an auto-upgrade workflow with a session activity waiting in A's sticky activity backlog.
 2. A starts the next workflow task, and Current moves to v2 before A completes it. Matching refuses the session
    activity on A's queue, which unbinds the workflow.
 3. A completes its workflow task asking for a new one. The completion schedules a workflow task, since only a workflow
    task can bind the workflow, and does not return it to A, since only one started through Matching binds it.
 4. Matching refuses that workflow task on A's sticky queue, and worker B on v2 starts it from the normal queue, which
    binds the workflow to B. The session activity follows the workflow to B's sticky activity queue.
*/
func (s *Versioning3Suite) TestMultiSessionAutoUpgradeCompletionRebindsRefusedSessionActivity() {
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
	response, err := e.poller.PollWorkflowTask(e.workflowPollRequest("A", e.stickyQueue("A"))).HandleTask(tv1,
		func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			env.setTaskQueueRouting(s, tv1, 2, tv2, nil, tv1)
			e.awaitUnbound()
			completion := e.workflowTaskCompletion("A")
			completion.ReturnNewWorkflowTask = true
			return completion, nil
		}, taskpoller.WithTimeout(10*time.Second))
	require.NoError(t, err)
	require.Nil(t, response.GetWorkflowTask())

	e.registerStickyActivityPoller("B")
	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, vbUnpinned, tv2.Deployment(), nil, nil)
	e.requireSessionActivityOn(e.stickyQueue("B"))
}

/*
TestMultiSessionAutoUpgradeStaysOnBoundWorkerWhenPartitionLags tests that a lagging partition does not move an
auto-upgrade workflow bound to a multi-session worker off its worker:
 1. Worker B on v2, the Current version at revision 1, starts the workflow as auto-upgrade, which binds it to B and
    records revision 1.
 2. The task queue's routing rolls back to v1 at revision 0, as on a partition that lags behind the workflow.
 3. The next workflow task is delivered on B's sticky queue: the task's revision is newer than the partition's, so
    Matching does not refuse it, and the workflow stays bound to B on v2.
*/
func (s *Versioning3Suite) TestMultiSessionAutoUpgradeStaysOnBoundWorkerWhenPartitionLags() {
	env := s.setupEnv(
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true),
		testcore.WithDynamicConfig(dynamicconfig.UseRevisionNumberForWorkerVersioning, true),
	)
	tv1 := env.Tv().WithBuildIDNumber(1)
	tv2 := tv1.WithBuildIDNumber(2)
	e := newVersionedSessionMoveEnv(s.T(), env, tv1, vbUnpinned, map[string]*testvars.TestVars{"B": tv2})
	env.setTaskQueueRouting(s, tv1, 1, tv2, nil, tv1)
	env.startWorkflow(s, tv1, nil)
	e.completeOn("B", tv1.TaskQueue(), 30*time.Second)
	e.requireBoundTo("B")

	env.rollbackTaskQueueToVersion(s, tv1)
	e.registerStickyPoller("B")
	env.triggerNormalWFT(s, tv1, tv1.WorkflowExecution())
	e.completeOn("B", e.stickyQueue("B"), 5*time.Second)
	e.requireBoundTo("B")
	env.verifyWorkflowVersioning(s, tv1, vbUnpinned, tv2.Deployment(), nil, nil)
}

type EagerActivitySessionSuite struct {
	parallelsuite.Suite[*EagerActivitySessionSuite]
}

func TestEagerActivitySessionSuite(t *testing.T) {
	parallelsuite.Run(t, &EagerActivitySessionSuite{})
}

/*
TestEagerActivityWithSessions tests that eager activity execution works for a workflow bound to a session worker:
 1. A multi-session or single-session worker binds the workflow with its first workflow task, which schedules a
    regular or workflow-session activity with RequestEagerExecution, with or without the eager dispatch check.
 2. The activity is started and returned in the RespondWorkflowTaskCompleted response. A regular activity of a workflow
    bound to a single-session worker is rejected instead: the workflow task fails with BAD_SCHEDULE_ACTIVITY_ATTRIBUTES.
 3. The workflow is still bound to the worker, and the activity is already started by that worker without any poll.
 4. The worker completes it from the returned task token and nothing is left pending.
*/
func (s *EagerActivitySessionSuite) TestEagerActivityWithSessions() {
	for _, worker := range []struct {
		name string
		// pollRequest polls the worker's first workflow task: a multi-session worker polls the normal queue, a
		// single-session worker its sticky queue. stickyAttributes are what it sends on completion.
		pollRequest      func(*testvars.TestVars) *workflowservice.PollWorkflowTaskQueueRequest
		stickyAttributes func(*testvars.TestVars) *taskqueuepb.StickyExecutionAttributes
		exclusive        bool
	}{
		{
			name: "multi-session",
			pollRequest: func(tv *testvars.TestVars) *workflowservice.PollWorkflowTaskQueueRequest {
				return &workflowservice.PollWorkflowTaskQueueRequest{
					SessionOptions: multiSessionWorkerOptions(), WorkerInstanceKey: tv.StickyTaskQueue().GetName(),
				}
			},
			stickyAttributes: func(tv *testvars.TestVars) *taskqueuepb.StickyExecutionAttributes {
				return tv.StickyExecutionAttributes(time.Minute)
			},
		},
		{
			name: "single-session",
			pollRequest: func(tv *testvars.TestVars) *workflowservice.PollWorkflowTaskQueueRequest {
				return &workflowservice.PollWorkflowTaskQueueRequest{
					TaskQueue: tv.StickyTaskQueue(), WorkerInstanceKey: tv.WorkerInstanceKey(),
					SessionOptions: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_SingleSession{
						SingleSession: &sessionpb.SingleSessionOptions{StableIdentity: tv.StickyTaskQueue().GetName()},
					}},
				}
			},
			stickyAttributes: func(*testvars.TestVars) *taskqueuepb.StickyExecutionAttributes { return nil },
			exclusive:        true,
		},
	} {
		for _, activity := range eagerActivityCases() {
			for _, dispatchCheck := range []struct {
				name    string
				enabled bool
			}{{name: "dispatch check off"}, {name: "dispatch check on", enabled: true}} {
				name := worker.name + "/" + activity.name + "/" + dispatchCheck.name
				s.Run(name, func(s *EagerActivitySessionSuite) {
					env := testcore.NewEnv(s.T(),
						testcore.WithDynamicConfig(dynamicconfig.EnableSingleSessionWorkers, true),
						testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true),
						testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, true),
						testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerDispatchCheck, dispatchCheck.enabled),
						testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
						testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
					)
					tv := env.Tv()
					startWithVersioningOverride(s.T(), env, tv, nil)
					poller := taskpoller.New(s.T(), env.FrontendClient(), env.Namespace().String())

					pollRequest := worker.pollRequest(tv)
					command := eagerActivityDispatchTestCommand(tv, true, 0)
					if activity.session {
						command.GetScheduleActivityTaskCommandAttributes().SessionOptions = &sessionpb.ActivitySessionOptions{
							Placement: &sessionpb.ActivitySessionOptions_WorkflowSession{WorkflowSession: &emptypb.Empty{}},
						}
					}
					// The worker that completes the workflow task gets the eager activity, so it records a distinct identity.
					const boundWorker = "bound-worker"
					response, err := poller.PollWorkflowTask(pollRequest).HandleTask(tv, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
						return &workflowservice.RespondWorkflowTaskCompletedRequest{
							Identity: boundWorker, StickyAttributes: worker.stickyAttributes(tv), Commands: []*commandpb.Command{command},
						}, nil
					}, taskpoller.WithTimeout(10*time.Second))
					if worker.exclusive && !activity.session {
						s.ErrorAs(err, new(*serviceerror.InvalidArgument))
						s.ErrorContains(err, "require workflow-session placement")
						requireWorkflowTaskFailedWith(s.T(), env, tv.WorkflowExecution(), enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_ACTIVITY_ATTRIBUTES)
						return
					}
					s.NoError(err)
					s.Len(response.GetActivityTasks(), 1, "activity was not started eagerly")
					activityTask := response.GetActivityTasks()[0]
					s.Equal(tv.ActivityID(), activityTask.GetActivityId())

					s.ProtoEqual(&sessionpb.SessionInfo{WorkerQueue: tv.StickyTaskQueue().GetName(), ExclusiveWorker: worker.exclusive},
						persistedBinding(s.T(), env, tv.WorkflowExecution()))
					started := requirePendingActivity(s.T(), env, tv, enumspb.PENDING_ACTIVITY_STATE_STARTED)
					s.Equal(boundWorker, started.GetLastWorkerIdentity())

					_, err = poller.HandleActivityTask(tv, activityTask, taskpoller.CompleteActivityTask(tv))
					s.NoError(err)
					description, err := env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: tv.WorkflowExecution(),
					})
					s.NoError(err)
					s.Empty(description.GetPendingActivities())
				})
			}
		}
	}
}

/*
TestEagerActivityBacklogCheckOnMultiSessionWorker tests the eager dispatch check for a multi-session worker, which polls
both the normal activity queue and its own sticky queue. The check only reads the normal queue's backlog:
 1. Workflow X, bound to worker A, leaves a regular activity in the normal queue's backlog, or a session activity in
    A's sticky queue's backlog.
 2. Workflow Y, bound to A too, schedules a regular or session activity with RequestEagerExecution.
 3. A normal queue backlog refuses the eager start. Y stays bound to A; a refused session activity goes to A's sticky
    queue, and a refused regular activity queues behind X's on the normal queue.
 4. A sticky queue backlog does not refuse it (known limitation, MTC-1124): Y's activity starts while X's is still
    waiting, and A gets X's afterwards.
*/
func (s *EagerActivitySessionSuite) TestEagerActivityBacklogCheckOnMultiSessionWorker() {
	for _, backlog := range []struct {
		name          string
		onStickyQueue bool
	}{{name: "normal queue backlog"}, {name: "sticky queue backlog", onStickyQueue: true}} {
		for _, activity := range eagerActivityCases() {
			s.Run(backlog.name+"/"+activity.name, func(s *EagerActivitySessionSuite) {
				x := newSessionMoveEnv(s.T(), 30*time.Second,
					testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, true),
					testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerDispatchCheck, true),
					testcore.WithDynamicConfig(dynamicconfig.MatchingBacklogNegligibleAge, time.Duration(0)),
					testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
					testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
				)
				// Matching treats A as alive on its sticky activity queue for 10s after a poll, so A polls right before a
				// session activity is pushed there.
				if backlog.onStickyQueue {
					x.registerStickyActivityPoller("A")
				}

				backlogged := x.scheduleActivity("backlogged")
				if backlog.onStickyQueue {
					backlogged = x.scheduleSessionActivity("backlogged")
				}
				x.bindToAWith(time.Minute, backlogged)
				if backlog.onStickyQueue {
					x.awaitQueuedOn("A", enumspb.TASK_QUEUE_TYPE_ACTIVITY)
				} else {
					s.Await(func(s *EagerActivitySessionSuite) {
						response, err := x.env.FrontendClient().DescribeTaskQueue(s.Context(), &workflowservice.DescribeTaskQueueRequest{
							Namespace: x.env.Namespace().String(), TaskQueue: x.tv.TaskQueue(), TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, ReportStats: true,
						})
						s.NoError(err)
						s.Positive(response.GetStats().GetApproximateBacklogCount())
					}, await.Timeout(10*time.Second))
					// Y's refused session activity is pushed to A's sticky queue later, inside this poll's window.
					if activity.session {
						x.registerStickyActivityPoller("A")
					}
				}

				// Y starts only now, so X's first workflow task is the only one A could have polled above.
				y := &sessionMoveEnv{t: s.T(), env: x.env, tv: x.tv.WithWorkflowIDNumber(2), poller: x.poller}
				startWithVersioningOverride(s.T(), y.env, y.tv, nil)
				eager := y.scheduleActivity("eager")
				if activity.session {
					eager = y.scheduleSessionActivity("eager")
				}
				eager.GetScheduleActivityTaskCommandAttributes().RequestEagerExecution = true
				// pollWorkflowTask drops the completion response, which carries the eager activity.
				response, err := y.poller.PollWorkflowTask(y.workflowPollRequest("A", y.tv.TaskQueue())).HandleTask(y.tv, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					s.Equal(y.tv.WorkflowID(), task.GetWorkflowExecution().GetWorkflowId())
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{eager}, StickyAttributes: y.stickyAttributes("A", time.Minute),
					}, nil
				}, taskpoller.WithTimeout(30*time.Second))
				s.NoError(err)
				s.ProtoEqual(&sessionpb.SessionInfo{WorkerQueue: y.instanceKey("A")}, persistedBinding(s.T(), y.env, y.tv.WorkflowExecution()))

				if !backlog.onStickyQueue {
					s.Empty(response.GetActivityTasks(), "a normal queue backlog refuses the eager start")
					requirePendingActivity(s.T(), y.env, y.tv, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED)
					if activity.session {
						// The refused session activity waits on A's sticky queue, not behind the normal backlog.
						s.Equal("eager", y.completeActivityAs("A", y.stickyQueue("A")).GetActivityId())
					} else {
						s.Equal("backlogged", x.completeActivityAs("A", x.tv.TaskQueue()).GetActivityId())
						s.Equal("eager", y.completeActivityAs("A", y.tv.TaskQueue()).GetActivityId())
					}
					return
				}

				s.Len(response.GetActivityTasks(), 1, "a sticky queue backlog is not checked, so the eager start is granted")
				eagerTask := response.GetActivityTasks()[0]
				s.Equal("eager", eagerTask.GetActivityId())
				// Y's activity started while X's, scheduled earlier, is still waiting on A's sticky queue.
				requirePendingActivity(s.T(), y.env, y.tv, enumspb.PENDING_ACTIVITY_STATE_STARTED)
				requirePendingActivity(s.T(), x.env, x.tv, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED)
				_, err = y.poller.HandleActivityTask(y.tv, eagerTask, taskpoller.CompleteActivityTask(y.tv))
				s.NoError(err)
				s.Equal("backlogged", x.completeActivityAs("A", x.stickyQueue("A")).GetActivityId())
			})
		}
	}
}

// eagerActivityCases are the activities a workflow bound to a session worker can schedule with RequestEagerExecution.
func eagerActivityCases() []struct {
	name    string
	session bool
} {
	return []struct {
		name    string
		session bool
	}{{name: "regular activity"}, {name: "session activity", session: true}}
}

// requirePendingActivity requires the workflow's only pending activity to be in state, and returns it.
func requirePendingActivity(t *testing.T, env *testcore.TestEnv, tv *testvars.TestVars, state enumspb.PendingActivityState) *workflowpb.PendingActivityInfo {
	description, err := env.FrontendClient().DescribeWorkflowExecution(t.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: tv.WorkflowExecution(),
	})
	require.NoError(t, err)
	require.Len(t, description.GetPendingActivities(), 1)
	pending := description.GetPendingActivities()[0]
	require.Equal(t, state, pending.GetState())
	return pending
}
