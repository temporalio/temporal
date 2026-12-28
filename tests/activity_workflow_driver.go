package tests

// Driver for workflow-activity (WFA) tests: it drives an activity scheduled by a workflow through a
// sequence of events (a 'trace'). Each event is either a frontend RPC, a poll, or a timer
// wait. The event vocabulary is in chasm/lib/activity/model.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/chasm/lib/activity/model"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testcontext"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type wfaDriver struct {
	env      *testcore.TestEnv
	t        *testing.T
	cfg      activityConfig
	holdOpen bool
}

// newWFADriver builds a driver. cfg.StartDelay is ignored: a workflow activity has no per-activity
// start delay.
func newWFADriver(t *testing.T, env *testcore.TestEnv, cfg activityConfig) *wfaDriver {
	return &wfaDriver{env: env, t: t, cfg: cfg}
}

// testContext returns the driver's current test context, deliberately not cached;
// see [testcontext.EnsureRemaining].
func (d *wfaDriver) testContext() context.Context {
	return testcontext.For(d.t)
}

// wfaHandle is a handle to a workflow-scheduled activity.
type wfaHandle struct {
	activityDriverState
	model             *activityModel // the model state reached, so driveEvent can check each event
	d                 *wfaDriver
	run               sdkclient.WorkflowRun
	workflowID        string
	runID             string
	activityID        string
	taskQueue         string
	workflowTaskQueue string
	scheduledEventID  int64

	// Workflow tasks are driven directly through RPCs instead of an SDK workflow worker.
	rawWorkflow bool
}

// driveTrace starts a workflow, which schedules an activity, and then advances that activity
// through a sequence of events (a 'trace'). Returns a handle to the activity at the reached state.
func (d *wfaDriver) driveTrace(t *testing.T, trace []model.Event) *wfaHandle {
	require.Falsef(t, d.cfg.StartDelay > 0 || slices.ContainsFunc(trace, func(e model.Event) bool {
		return e.Type == model.StartDelayElapsesType
	}), "workflow activity does not support start delay")
	a := d.start(t, d.cfg.forTrace(trace))
	for _, e := range trace {
		a.driveEvent(t, e)
	}
	return a
}

func (a *wfaHandle) driveEvent(t testing.TB, e model.Event) {
	driveActivityEvent(t, a, e, a.model)
}

func (a *wfaHandle) testContext() context.Context {
	return a.d.testContext()
}

func (a *wfaHandle) awaitTimeout(t testing.TB, e model.Event, deadline time.Time) {
	awaitActivityTimeout(t, a, e, deadline, timeoutType(e), false)
}

// timeoutInfo is the most recent timeout the activity reports. DescribeWorkflowExecution exposes the
// last failure only while the activity is in progress; once it closes, the timeout comes from the
// workflow result instead.
func (a *wfaHandle) timeoutInfo(t require.TestingT) activityTimeoutInfo {
	if pa := a.pendingActivityInfo(t); pa != nil {
		return activityTimeoutInfo{
			timeout:        pa.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType(),
			attempt:        pa.GetAttempt(),
			handoffAttempt: pa.GetHandoffAttempt(),
		}
	}

	if a.rawWorkflow {
		event := a.terminalEvent()
		typ := event.GetActivityTaskTimedOutEventAttributes().GetFailure().GetTimeoutFailureInfo().GetTimeoutType()
		return activityTimeoutInfo{terminal: true, timeout: typ, outcomeTimeout: typ}
	}

	if timeoutErr, ok := errors.AsType[*temporal.TimeoutError](a.run.Get(a.testContext(), nil)); ok {
		return activityTimeoutInfo{timeout: timeoutErr.TimeoutType(), outcomeTimeout: timeoutErr.TimeoutType(), terminal: true}
	}
	return activityTimeoutInfo{terminal: true}
}

// awaitDispatchDelay waits for the public dispatch deadline to become due. A following Poll is what
// proves that the task actually reached Matching.
func (a *wfaHandle) awaitDispatchDelay(t testing.TB, e model.Event) {
	awaitActivityDispatchDelay(a.testContext(), t, e, func(t require.TestingT) (bool, enumspb.PendingActivityState, *timestamppb.Timestamp, any) {
		pa := a.pendingActivityInfo(t)
		if pa == nil {
			return false, enumspb.PENDING_ACTIVITY_STATE_UNSPECIFIED, nil, "activity is no longer in progress"
		}
		return true,
			pa.GetState(),
			pa.GetNextAttemptScheduleTime(),
			wfaActivityInfo(pa)
	})
}

func (d *wfaDriver) start(t *testing.T, cfg activityConfig) *wfaHandle {
	if cfg.EagerStart || cfg.HandoffOptions != nil {
		return d.startRawWorkflow(t, cfg, false)
	}

	cfg.StartDelay = 0 // WFA does not support start delay, but SAA/WFA tests often share config
	wfTQ := testcore.RandomizeStr("wfa-wf")
	actTQ := testcore.RandomizeStr("wfa-act")
	const actID = "act"

	// Run a workflow worker for the wrapper workflow, but not an activity worker: the tests poll
	// for activity tasks.
	w := sdkworker.New(d.env.SdkClient(), wfTQ, sdkworker.Options{})
	w.RegisterWorkflow(wfaSingleActivityWorkflow)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	wfID := testcore.RandomizeStr("wfa-run")
	run, err := d.env.SdkClient().ExecuteWorkflow(d.testContext(),
		sdkclient.StartWorkflowOptions{ID: wfID, TaskQueue: wfTQ},
		wfaSingleActivityWorkflow,
		wfaActivityParams{Cfg: cfg, ActivityTQ: actTQ, ActivityID: actID, HoldOpen: d.holdOpen})
	require.NoError(t, err)
	a := &wfaHandle{
		activityDriverState: activityDriverState{cfg: cfg},
		model:               newActivityModel(cfg),
		d:                   d,
		run:                 run,
		workflowID:          wfID,
		runID:               run.GetRunID(),
		activityID:          actID,
		taskQueue:           actTQ,
	}
	// The workflow schedules the activity, so it does not exist yet when ExecuteWorkflow returns.
	await.Require(d.testContext(), t, func(t *await.T) {
		_, activityInProgress := a.activityInfoIfInProgress(t)
		t.Require().True(activityInProgress, "the workflow has not scheduled its activity")
	})
	return a
}

// startRawWorkflow drives workflow tasks directly so tests can set handoff options
// before SDK support exists and inspect eager tasks returned by workflow-task completion.
// TODO: Use the SDK workflow worker for handoff tests once SDK scheduling supports handoff options.
func (d *wfaDriver) startRawWorkflow(
	t *testing.T,
	cfg activityConfig,
	cancelInScheduleBatch bool,
) *wfaHandle {
	requestEagerExecution := cfg.EagerStart
	if cfg.HandoffOptions != nil {
		// Handoff-enabled WFA uses Matching, even when eager execution is requested.
		cfg.EagerStart = false
	}

	wfTQ := testcore.RandomizeStr("wfa-eager-wf")
	actTQ := testcore.RandomizeStr("wfa-eager-act")
	const actID = "act"
	wfID := testcore.RandomizeStr("wfa-eager-run")
	fc := d.env.FrontendClient()

	started, err := fc.StartWorkflowExecution(d.testContext(), &workflowservice.StartWorkflowExecutionRequest{
		Namespace:    d.env.Namespace().String(),
		WorkflowId:   wfID,
		WorkflowType: &commonpb.WorkflowType{Name: "eagerActivityDriver"},
		TaskQueue:    &taskqueuepb.TaskQueue{Name: wfTQ},
		RequestId:    uuid.NewString(),
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(d.testContext(), activityDriverTimeout)
	defer cancel()
	workflowTask, err := fc.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: d.env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: wfTQ},
		Identity:  d.env.Tv().WorkerIdentity(),
	})
	require.NoError(t, err)
	require.NotEmpty(t, workflowTask.GetTaskToken(), "workflow start did not produce a workflow task")

	// After WorkflowTaskStarted, +1 is WorkflowTaskCompleted and +2 is ActivityTaskScheduled.
	scheduledEventID := workflowTask.GetStartedEventId() + 2
	request := &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: d.env.Namespace().String(),
		Identity:  d.env.Tv().WorkerIdentity(),
		TaskToken: workflowTask.GetTaskToken(),
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:             actID,
					ActivityType:           d.env.Tv().ActivityType(),
					TaskQueue:              &taskqueuepb.TaskQueue{Name: actTQ},
					Input:                  payloads.EncodeString(activityInput),
					StartToCloseTimeout:    durationpb.New(cfg.startToClose()),
					ScheduleToCloseTimeout: optionalDuration(cfg.ScheduleToClose),
					ScheduleToStartTimeout: optionalDuration(cfg.ScheduleToStart),
					HeartbeatTimeout:       optionalDuration(cfg.HeartbeatTimeout),
					RetryPolicy: &commonpb.RetryPolicy{
						InitialInterval:        durationpb.New(cfg.retryInterval()),
						BackoffCoefficient:     cmp.Or(cfg.BackoffCoefficient, 1.0),
						MaximumInterval:        durationpb.New(cmp.Or(cfg.MaxRetryInterval, cfg.retryInterval())),
						MaximumAttempts:        cfg.MaxAttempts,
						NonRetryableErrorTypes: cfg.NonRetryableErrorTypes,
					},
					RequestEagerExecution: requestEagerExecution,
					HandoffOptions:        cfg.HandoffOptions,
				},
			},
		}},
	}
	if cancelInScheduleBatch {
		request.Commands = append(request.Commands, requestCancelActivityCommand(scheduledEventID))
	}
	activityTask, err := fc.RespondWorkflowTaskCompleted(d.testContext(), request)
	require.NoError(t, err)

	var task *workflowservice.PollActivityTaskQueueResponse
	if cfg.EagerStart {
		require.Len(t, activityTask.GetActivityTasks(), 1, "eager workflow activity start did not return a task")
		task = activityTask.GetActivityTasks()[0]
	} else {
		require.Empty(t, activityTask.GetActivityTasks())
	}

	t.Cleanup(func() {
		if err := d.env.SdkClient().TerminateWorkflow(context.Background(), wfID, started.GetRunId(), "eager activity driver cleanup"); err != nil {
			t.Logf("eager activity driver cleanup: %v", err)
		}
	})
	return &wfaHandle{
		activityDriverState: activityDriverState{
			cfg:                   cfg,
			token:                 task.GetTaskToken(),
			lastTask:              task,
			startedAttempt:        task.GetAttempt(),
			startedHandoffAttempt: task.GetHandoffAttempt(),
		},
		model:             newActivityModel(cfg),
		d:                 d,
		run:               d.env.SdkClient().GetWorkflow(d.testContext(), wfID, started.GetRunId()),
		workflowID:        wfID,
		runID:             started.GetRunId(),
		activityID:        actID,
		taskQueue:         actTQ,
		workflowTaskQueue: wfTQ,
		scheduledEventID:  scheduledEventID,
		rawWorkflow:       true,
	}
}

func optionalDuration(value time.Duration) *durationpb.Duration {
	if value == 0 {
		return nil
	}
	return durationpb.New(value)
}

// wfaActivityParams is what the helper workflow needs to schedule the activity: the activity the
// test described, and where to put it.
type wfaActivityParams struct {
	Cfg        activityConfig
	ActivityTQ string
	ActivityID string
	HoldOpen   bool
}

// wfaCancelSignal makes the helper workflow cancel the activity, which is how a workflow activity is
// cancelled rather than by a direct RPC.
const wfaCancelSignal = "cancel"

// wfaSingleActivityWorkflow is a workflow that schedules a single activity with the given options
// on its own task queue and waits for it to finish. No worker executes the activity — the test
// drives it with worker poll RPCs. WaitForCancellation makes the workflow wait for
// RespondActivityTaskCanceled, so a cancelled activity reaches CANCELED before the workflow closes.
func wfaSingleActivityWorkflow(ctx workflow.Context, params wfaActivityParams) error {
	c := params.Cfg
	actCtx, cancelActivity := workflow.WithCancel(ctx)
	actCtx = workflow.WithActivityOptions(actCtx, workflow.ActivityOptions{
		TaskQueue:              params.ActivityTQ,
		ActivityID:             params.ActivityID,
		StartToCloseTimeout:    c.startToClose(),
		ScheduleToCloseTimeout: c.ScheduleToClose,
		ScheduleToStartTimeout: c.ScheduleToStart,
		HeartbeatTimeout:       c.HeartbeatTimeout,
		WaitForCancellation:    true,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        c.retryInterval(),
			BackoffCoefficient:     cmp.Or(c.BackoffCoefficient, 1.0),
			MaximumInterval:        cmp.Or(c.MaxRetryInterval, c.retryInterval()),
			MaximumAttempts:        c.MaxAttempts,
			NonRetryableErrorTypes: c.NonRetryableErrorTypes,
		},
	})
	fut := workflow.ExecuteActivity(actCtx, "testWFA", activityInput)
	workflow.Go(ctx, func(gctx workflow.Context) {
		workflow.GetSignalChannel(gctx, wfaCancelSignal).Receive(gctx, nil)
		cancelActivity()
	})
	err := fut.Get(ctx, nil)
	if params.HoldOpen {
		_ = workflow.Await(ctx, func() bool { return false })
	}
	return err
}

// pendingActivityInfo is the activity's entry in the workflow's pending set, nil once it is no longer
// pending.
func (a *wfaHandle) pendingActivityInfo(t require.TestingT) *workflowpb.PendingActivityInfo {
	resp, err := a.d.env.SdkClient().DescribeWorkflowExecution(a.testContext(), a.workflowID, a.runID)
	require.NoError(t, err)
	for _, pa := range resp.GetPendingActivities() {
		if pa.GetActivityId() == a.activityID {
			return pa
		}
	}
	return nil
}

// activityInfo is the activity's PendingActivityInfo, projected down to a schema shared with
// standalone activity.
func (a *wfaHandle) activityInfo(t require.TestingT) activityInfo {
	info, activityInProgress := a.activityInfoIfInProgress(t)
	require.Truef(t, activityInProgress, "activity %q is no longer in progress; workflow may have closed", a.activityID)
	return info
}

// terminalOutcome waits for the activity to reach a terminal state and reports it. A workflow activity's
// terminal status is not in PendingActivities, so it is read from the workflow-result error's cause.
func (a *wfaHandle) terminalOutcome(t require.TestingT) activityTerminalOutcome {
	if a.rawWorkflow {
		event := a.terminalEvent()
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			return activityTerminalOutcome{status: enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED}
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
			return activityTerminalOutcome{status: enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED}
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
			return activityTerminalOutcome{
				status:     enumspb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT,
				retryState: event.GetActivityTaskTimedOutEventAttributes().GetRetryState(),
			}
		default:
			return activityTerminalOutcome{
				status:     enumspb.ACTIVITY_EXECUTION_STATUS_FAILED,
				retryState: event.GetActivityTaskFailedEventAttributes().GetRetryState(),
			}
		}
	}

	err := a.run.Get(a.testContext(), nil)
	if err == nil {
		return activityTerminalOutcome{status: enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED}
	}
	// A canceled activity is returned as a bare CanceledError, not wrapped in an ActivityError.
	if _, ok := errors.AsType[*temporal.CanceledError](err); ok {
		return activityTerminalOutcome{status: enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED}
	}
	var actErr *temporal.ActivityError
	require.ErrorAs(t, err, &actErr)
	outcome := activityTerminalOutcome{
		status:     enumspb.ACTIVITY_EXECUTION_STATUS_FAILED,
		retryState: actErr.RetryState(),
	}
	if _, ok := actErr.Unwrap().(*temporal.TimeoutError); ok {
		outcome.status = enumspb.ACTIVITY_EXECUTION_STATUS_TIMED_OUT
	}
	return outcome
}

// activityInfoIfInProgress returns the shared activity projection and whether the activity still has
// a nonterminal execution.
func (a *wfaHandle) activityInfoIfInProgress(t require.TestingT) (activityInfo, bool) {
	pendingActivity := a.pendingActivityInfo(t)
	if pendingActivity == nil {
		return activityInfo{}, false
	}
	return wfaActivityInfo(pendingActivity), true
}

// observedState is the activity's state as its entry in the workflow's pending set reports it. An
// activity that has left that set has closed.
func (a *wfaHandle) observedState(t require.TestingT) activityState {
	pendingActivity := a.pendingActivityInfo(t)
	if pendingActivity == nil {
		return activityState{closed: true}
	}

	return activityState{
		runState:       pendingActivity.GetState(),
		attempt:        pendingActivity.GetAttempt(),
		handoffAttempt: pendingActivity.GetHandoffAttempt(),
		handedOff:      pendingActivity.GetHandedOff(),
	}
}

// wfaActivityInfo converts PendingActivityInfo to the projection shared by both the WFA and SAA
// drivers.
func wfaActivityInfo(p *workflowpb.PendingActivityInfo) activityInfo {
	return activityInfo{
		RunState:                   p.GetState(),
		Attempt:                    p.GetAttempt(),
		CurrentRetryInterval:       p.GetCurrentRetryInterval().AsDuration().Round(time.Second),
		NextAttemptScheduleTimeSet: p.GetNextAttemptScheduleTime() != nil,
		LastHeartbeatDetails:       activityMarshalPayloads(p.GetHeartbeatDetails()),
	}
}

// waitForCancelRequested waits for cancellation to be pending or to close an unstarted activity.
func (a *wfaHandle) waitForCancelRequested(t testing.TB) {
	await.Require(
		a.testContext(),
		t,
		func(t *await.T) {
			pendingActivity := a.pendingActivityInfo(t)
			if pendingActivity == nil {
				return
			}

			t.Require().Equal(enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED, pendingActivity.GetState())
		},
		await.Timeout(activityDriverTimeout),
		await.PollFixed(activityDriverPollInterval),
	)
}

func (a *wfaHandle) respondCanceledByID() error {
	_, err := a.d.env.FrontendClient().RespondActivityTaskCanceledById(
		a.testContext(),
		&workflowservice.RespondActivityTaskCanceledByIdRequest{
			Namespace:  a.d.env.Namespace().String(),
			WorkflowId: a.workflowID,
			ActivityId: a.activityID,
			RunId:      a.runID,
			Identity:   a.d.env.Tv().WorkerIdentity(),
		},
	)
	return err
}

// rpc performs the frontend RPC for a non-Poll, non-timer event and returns its error.
func (a *wfaHandle) rpc(t testing.TB, e model.Event) error {
	fc := a.d.env.FrontendClient()
	ns := a.d.env.Namespace().String()
	ctx := a.testContext()
	switch e.Type {
	case model.HandoffType:
		_, err := fc.RespondActivityTaskHandoff(
			ctx,
			&workflowservice.RespondActivityTaskHandoffRequest{
				Namespace: ns,
				TaskToken: a.token,
			},
		)
		return err
	case model.HeartbeatType:
		_, err := fc.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{
			Namespace: ns, TaskToken: a.token, Details: activityRecordedHeartbeatDetails,
		})
		return err
	case model.RespondCompletedType:
		_, err := fc.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
			Namespace: ns, TaskToken: a.token, Identity: a.d.env.Tv().WorkerIdentity(),
			Result: payloads.EncodeString("result"),
		})
		return err
	case model.RespondCompletedByIDType:
		_, err := fc.RespondActivityTaskCompletedById(ctx, &workflowservice.RespondActivityTaskCompletedByIdRequest{
			Namespace: ns, WorkflowId: a.workflowID, RunId: a.runID, ActivityId: a.activityID, Identity: a.d.env.Tv().WorkerIdentity(),
			Result: payloads.EncodeString("result"),
		})
		return err
	case model.RespondFailedType:
		req := &workflowservice.RespondActivityTaskFailedRequest{
			Namespace: ns, TaskToken: a.token, Identity: a.d.env.Tv().WorkerIdentity(), Failure: respondFailedFailure(e, a.cfg.NextRetryDelay),
		}
		if e.HasHeartbeatDetails {
			req.LastHeartbeatDetails = activityHeartbeatDetails
		}
		_, err := fc.RespondActivityTaskFailed(ctx, req)
		return err
	case model.RespondFailedByIDType:
		req := &workflowservice.RespondActivityTaskFailedByIdRequest{
			Namespace: ns, WorkflowId: a.workflowID, RunId: a.runID, ActivityId: a.activityID, Identity: a.d.env.Tv().WorkerIdentity(),
			Failure: respondFailedFailure(e, a.cfg.NextRetryDelay),
		}
		if e.HasHeartbeatDetails {
			req.LastHeartbeatDetails = activityHeartbeatDetails
		}
		_, err := fc.RespondActivityTaskFailedById(ctx, req)
		return err
	case model.RespondCanceledType:
		_, err := fc.RespondActivityTaskCanceled(ctx, &workflowservice.RespondActivityTaskCanceledRequest{
			Namespace: ns, TaskToken: a.token, Identity: a.d.env.Tv().WorkerIdentity(),
		})
		return err
	case model.RequestCancelType:
		if err := a.d.env.SdkClient().SignalWorkflow(
			ctx,
			a.workflowID,
			a.runID,
			wfaCancelSignal,
			nil,
		); err != nil {
			return err
		}

		if a.rawWorkflow {
			task, err := fc.PollWorkflowTaskQueue(
				ctx,
				&workflowservice.PollWorkflowTaskQueueRequest{
					Namespace: ns,
					TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
				},
			)
			if err != nil {
				return err
			}

			_, err = fc.RespondWorkflowTaskCompleted(
				ctx,
				&workflowservice.RespondWorkflowTaskCompletedRequest{
					Namespace: ns,
					TaskToken: task.GetTaskToken(),
					Commands:  []*commandpb.Command{requestCancelActivityCommand(a.scheduledEventID)},
				},
			)
			if err != nil {
				return err
			}
		}

		a.waitForCancelRequested(t)
		return nil
	case model.PauseType:
		_, err := fc.PauseActivityExecution(ctx, &workflowservice.PauseActivityExecutionRequest{
			Namespace: ns, WorkflowId: a.workflowID, ActivityId: a.activityID, RunId: a.runID, Identity: a.d.env.Tv().ClientIdentity(), Reason: "drive", RequestId: uuid.NewString(),
		})
		return err
	case model.UnpauseType:
		_, err := fc.UnpauseActivityExecution(ctx, &workflowservice.UnpauseActivityExecutionRequest{
			Namespace: ns, WorkflowId: a.workflowID, ActivityId: a.activityID, RunId: a.runID, Identity: a.d.env.Tv().ClientIdentity(),
		})
		return err
	case model.ResetType:
		_, err := fc.ResetActivityExecution(ctx, &workflowservice.ResetActivityExecutionRequest{
			Namespace: ns, WorkflowId: a.workflowID, ActivityId: a.activityID, RunId: a.runID, Identity: a.d.env.Tv().ClientIdentity(), KeepPaused: e.KeepPaused, ResetHeartbeat: e.ResetHeartbeat,
		})
		return err
	case model.UpdateOptionsType:
		_, err := fc.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace: ns, WorkflowId: a.workflowID, ActivityId: a.activityID, RunId: a.runID, Identity: a.d.env.Tv().ClientIdentity(),
			ActivityOptions: &activitypb.ActivityOptions{HeartbeatTimeout: durationpb.New(time.Hour)},
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}},
		})
		return err
	default:
		return fmt.Errorf("wfaDriver: unhandled event type %v", e.Type)
	}
}

func requestCancelActivityCommand(scheduledEventID int64) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
		Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
			RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
				ScheduledEventId: scheduledEventID,
			},
		},
	}
}

func (a *wfaHandle) pollForTask(t require.TestingT, timeout time.Duration) *workflowservice.PollActivityTaskQueueResponse {
	ctx, cancel := context.WithTimeout(a.testContext(), timeout)
	defer cancel()
	resp, err := a.d.env.FrontendClient().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: a.d.env.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
		Identity:  a.d.env.Tv().WorkerIdentity(),
	})
	require.NoError(t, err)
	if resp.GetActivityId() == "" {
		return nil
	}
	return resp
}

func (a *wfaHandle) handoffInfo(t require.TestingT) activityHandoffInfo {
	info := a.pendingActivityInfo(t)
	if info == nil {
		return activityHandoffInfo{}
	}

	return activityHandoffInfo{
		handoffTime:            info.GetHandoffTime(),
		options:                info.GetActivityOptions().GetHandoffOptions(),
		handedOff:              info.GetHandedOff(),
		startToCloseTimeout:    info.GetActivityOptions().GetStartToCloseTimeout().AsDuration(),
		scheduleToCloseTimeout: info.GetActivityOptions().GetScheduleToCloseTimeout().AsDuration(),
	}
}

func (a *wfaHandle) terminalFailureInfo(t require.TestingT) activityFailureInfo {
	event := a.terminalEvent()
	attributes := event.GetActivityTaskFailedEventAttributes()
	outcome := &activitypb.ActivityExecutionOutcome{
		RetryState: attributes.GetRetryState(),
		Value:      &activitypb.ActivityExecutionOutcome_Failure{Failure: attributes.GetFailure()},
	}
	return activityFailureInfo{
		attempt:         a.lastTask.GetAttempt(),
		handoffAttempt:  a.lastTask.GetHandoffAttempt(),
		lastFailure:     attributes.GetFailure(),
		recordedOutcome: outcome,
	}
}

// scheduledEventTime returns the time of the activity's ActivityTaskScheduled event in a run.
func (a *wfaHandle) scheduledEventTime(t require.TestingT, runID string) *timestamppb.Timestamp {
	response, err := a.d.env.FrontendClient().GetWorkflowExecutionHistory(
		a.testContext(),
		&workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: a.d.env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: runID},
		},
	)
	require.NoError(t, err)
	for _, event := range response.GetHistory().GetEvents() {
		if event.GetActivityTaskScheduledEventAttributes().GetActivityId() == a.activityID {
			return event.GetEventTime()
		}
	}
	require.Fail(t, "activity has no ActivityTaskScheduled event")
	return nil
}

// activityHistoryEvent is the part of an activity history event that legacy and CHASM-backed
// workflow activities record identically.
type activityHistoryEvent struct {
	eventType     enumspb.EventType
	attempt       int32  // started
	identity      string // started
	hasRequestID  bool   // started
	details       string // canceled
	failureSource string // timed out
}

// activityHistory returns the activity's events from workflow history, in order.
func (a *wfaHandle) activityHistory(t require.TestingT) []activityHistoryEvent {
	response, err := a.d.env.FrontendClient().GetWorkflowExecutionHistory(
		a.testContext(),
		&workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: a.d.env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
		},
	)
	require.NoError(t, err)

	var scheduledEventID int64
	var events []activityHistoryEvent
	for _, event := range response.GetHistory().GetEvents() {
		entry := activityHistoryEvent{eventType: event.GetEventType()}
		var eventScheduledID int64
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			if event.GetActivityTaskScheduledEventAttributes().GetActivityId() == a.activityID {
				scheduledEventID = event.GetEventId()
			}
			eventScheduledID = event.GetEventId()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
			attributes := event.GetActivityTaskStartedEventAttributes()
			eventScheduledID = attributes.GetScheduledEventId()
			entry.attempt = attributes.GetAttempt()
			entry.identity = attributes.GetIdentity()
			entry.hasRequestID = attributes.GetRequestId() != ""
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED:
			eventScheduledID = event.GetActivityTaskCancelRequestedEventAttributes().GetScheduledEventId()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			eventScheduledID = event.GetActivityTaskCompletedEventAttributes().GetScheduledEventId()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
			eventScheduledID = event.GetActivityTaskFailedEventAttributes().GetScheduledEventId()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
			attributes := event.GetActivityTaskTimedOutEventAttributes()
			eventScheduledID = attributes.GetScheduledEventId()
			entry.failureSource = attributes.GetFailure().GetSource()
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
			attributes := event.GetActivityTaskCanceledEventAttributes()
			eventScheduledID = attributes.GetScheduledEventId()
			if details := attributes.GetDetails(); details != nil {
				require.NoError(t, payloads.Decode(details, &entry.details))
			}
		default:
			continue
		}
		if eventScheduledID == scheduledEventID {
			events = append(events, entry)
		}
	}
	return events
}

// terminalEvent waits for the activity's completion, failure, cancellation, or timeout event.
// It reads history because manually driven workflows stay open after the activity closes.
func (a *wfaHandle) terminalEvent() *historypb.HistoryEvent {
	var terminal *historypb.HistoryEvent
	await.Require(
		a.testContext(),
		a.d.t,
		func(t *await.T) {
			response, err := a.d.env.FrontendClient().GetWorkflowExecutionHistory(
				t.Context(),
				&workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: a.d.env.Namespace().String(),
					Execution: &commonpb.WorkflowExecution{
						WorkflowId: a.workflowID,
						RunId:      a.runID,
					},
				},
			)
			require.NoError(t, err)

			scheduledID := a.scheduledEventID
			for _, event := range response.GetHistory().GetEvents() {
				if event.GetActivityTaskScheduledEventAttributes().GetActivityId() == a.activityID {
					scheduledID = event.GetEventId()
				}

				var id int64
				switch event.GetEventType() {
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
					id = event.GetActivityTaskCompletedEventAttributes().GetScheduledEventId()
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
					id = event.GetActivityTaskFailedEventAttributes().GetScheduledEventId()
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
					id = event.GetActivityTaskTimedOutEventAttributes().GetScheduledEventId()
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
					id = event.GetActivityTaskCanceledEventAttributes().GetScheduledEventId()
				default:
					continue
				}

				if id != 0 && id == scheduledID {
					terminal = event
				}
			}

			require.NotNil(t, terminal, "activity has no terminal history event")
		},
		await.Timeout(activityDriverTimeout),
		await.PollFixed(activityDriverPollInterval),
	)

	return terminal
}
