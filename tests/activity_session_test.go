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

// TestMultiSessionWorkerRejectedWithVersioning tests that a multi-session worker cannot poll with worker versioning:
// its bindings do not follow versioning transitions yet.
func (s *Versioning3Suite) TestMultiSessionWorkerRejectedWithVersioning() {
	env := s.setupEnv(
		testcore.WithDynamicConfig(dynamicconfig.EnableMultiSessionWorkers, true),
	)
	tv := env.Tv()
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()
	_, err := env.FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), DeploymentOptions: tv.WorkerDeploymentOptions(true),
		SessionOptions: multiSessionWorkerOptions(), WorkerInstanceKey: tv.StickyTaskQueue().GetName(),
	})
	s.Require().ErrorAs(err, new(*serviceerror.InvalidArgument))
	s.Require().ErrorContains(err, "multi-session workers do not support worker versioning")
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
