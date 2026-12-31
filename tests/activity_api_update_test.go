package tests

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/chasm/lib/activity/model"
	"go.temporal.io/server/common/contextutil"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

const (
	defaultMaximumAttempts   = 100
	activityUpdateWorkflowID = "activity-update-workflow-id"
)

type (
	ActivityFunctions func() (string, error)
	WorkflowFunction  func(workflow.Context) error
)

func makeActivityUpdateWorkflowFunc(
	activityFunction ActivityFunctions,
	scheduleToCloseTimeout time.Duration,
	initialRetryInterval time.Duration,
) WorkflowFunction {
	return func(ctx workflow.Context) error {

		activityRetryPolicy := &temporal.RetryPolicy{
			InitialInterval:    initialRetryInterval,
			BackoffCoefficient: 1,
			MaximumAttempts:    defaultMaximumAttempts,
		}

		var ret string
		err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "activity-id",
			DisableEagerExecution:  true,
			ScheduleToCloseTimeout: scheduleToCloseTimeout,
			StartToCloseTimeout:    scheduleToCloseTimeout,
			RetryPolicy:            activityRetryPolicy,
		}), activityFunction).Get(ctx, &ret)
		return err
	}
}

// activityUpdateAPI abstracts UpdateActivityOptions/UpdateActivityExecutionOptions
// so the same test body can verify both APIs.
type activityUpdateAPI struct {
	name   string
	update func(ctx context.Context, s *testcore.TestEnv, wfID, actID string, opts *activitypb.ActivityOptions, maskPaths []string, restoreOriginal bool) (*activitypb.ActivityOptions, error)
}

func updateAPIs() []activityUpdateAPI {
	return []activityUpdateAPI{
		{
			name: "legacy-api",
			update: func(ctx context.Context, s *testcore.TestEnv, wfID, actID string, opts *activitypb.ActivityOptions, maskPaths []string, restoreOriginal bool) (*activitypb.ActivityOptions, error) {
				resp, err := s.FrontendClient().UpdateActivityOptions(ctx, &workflowservice.UpdateActivityOptionsRequest{
					Namespace:       s.Namespace().String(),
					Execution:       &commonpb.WorkflowExecution{WorkflowId: wfID},
					Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: actID},
					ActivityOptions: opts,
					UpdateMask:      &fieldmaskpb.FieldMask{Paths: maskPaths},
					RestoreOriginal: restoreOriginal,
				})
				if err != nil {
					return nil, err
				}
				return resp.GetActivityOptions(), nil
			},
		},
		{
			name: "execution-api",
			update: func(ctx context.Context, s *testcore.TestEnv, wfID, actID string, opts *activitypb.ActivityOptions, maskPaths []string, restoreOriginal bool) (*activitypb.ActivityOptions, error) {
				resp, err := s.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
					Namespace:       s.Namespace().String(),
					WorkflowId:      wfID,
					ActivityId:      actID,
					ActivityOptions: opts,
					UpdateMask:      &fieldmaskpb.FieldMask{Paths: maskPaths},
					RestoreOriginal: restoreOriginal,
				})
				if err != nil {
					return nil, err
				}
				return resp.GetActivityOptions(), nil
			},
		},
	}
}

type ActivityAPIUpdateSuite struct {
	parallelsuite.Suite[*ActivityAPIUpdateSuite]
}

func (s *workflowActivityOperatorSuite) TestWorkflowActivityOptionsRejectInvalidTaskQueue() {
	for _, tc := range []struct {
		name    string
		handoff *activitypb.HandoffOptions
	}{
		{"MutableState", nil}, {"CHASM", &activitypb.HandoffOptions{}},
	} {
		s.Run(tc.name, func(s *workflowActivityOperatorSuite) {
			t := s.T()
			env := newActivityParityEnv(t)
			a := newWFADriver(t, env, activityConfig{MaxAttempts: 1, HandoffOptions: tc.handoff}).driveTrace(t, []model.Event{})
			validName := "valid-update-queue"
			req := &workflowservice.UpdateActivityOptionsRequest{
				Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
				Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: a.activityID},
				ActivityOptions: &activitypb.ActivityOptions{TaskQueue: &taskqueuepb.TaskQueue{Name: validName}},
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"task_queue.name"}},
			}
			response, err := env.FrontendClient().UpdateActivityOptions(a.testContext(), req)
			require.NoError(t, err)
			require.Equal(t, validName, response.GetActivityOptions().GetTaskQueue().GetName())
			require.Equal(t, validName, a.pendingActivityInfo(t).GetActivityOptions().GetTaskQueue().GetName())
			for _, invalidName := range []string{"", strings.Repeat("x", 10000), "/_sys/invalid"} {
				req.ActivityOptions.TaskQueue.Name = invalidName
				_, err = env.FrontendClient().UpdateActivityOptions(a.testContext(), req)
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
				require.Equal(t, validName, a.pendingActivityInfo(t).GetActivityOptions().GetTaskQueue().GetName())
			}
			req.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}}
			req.ActivityOptions.HeartbeatTimeout = durationpb.New(time.Minute)
			_, err = env.FrontendClient().UpdateActivityOptions(a.testContext(), req)
			require.NoError(t, err, "unselected task queue must not affect another field update")
			require.Equal(t, validName, a.pendingActivityInfo(t).GetActivityOptions().GetTaskQueue().GetName())
		})
	}
}

func (s *workflowActivityOperatorSuite) TestUpdateActivityOptionsHandoffMask() {
	t := s.T()
	env := newActivityParityEnv(t)
	client := env.FrontendClient()
	cfg := activityConfig{HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, nil)

	// A misspelled subfield must not re-enable handoff after the options were cleared.
	req := &workflowservice.UpdateActivityOptionsRequest{
		Namespace:       env.Namespace().String(),
		Execution:       &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
		Activity:        &workflowservice.UpdateActivityOptionsRequest_Id{Id: a.activityID},
		ActivityOptions: &activitypb.ActivityOptions{},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"handoff_options"}},
	}
	_, err := client.UpdateActivityOptions(a.testContext(), req)
	require.NoError(t, err)
	before := a.pendingActivityInfo(t).GetActivityOptions()
	require.Nil(t, before.GetHandoffOptions())

	req.ActivityOptions.HandoffOptions = &activitypb.HandoffOptions{StartToHandoffTimeout: durationpb.New(time.Minute)}
	req.UpdateMask.Paths = []string{"handoff_options.start_to_handof_timeout"}
	_, err = client.UpdateActivityOptions(a.testContext(), req)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	protorequire.ProtoEqual(t, before, a.pendingActivityInfo(t).GetActivityOptions())

	req.UpdateMask.Paths = []string{"handoff_options.start_to_handoff_timeout"}
	_, err = client.UpdateActivityOptions(a.testContext(), req)
	require.NoError(t, err)
	before = a.pendingActivityInfo(t).GetActivityOptions()
	require.Equal(t, time.Minute, before.GetHandoffOptions().GetStartToHandoffTimeout().AsDuration())

	// Reject the entire update by type if any selected path is unsupported.
	req.Activity = &workflowservice.UpdateActivityOptionsRequest_Type{Type: env.Tv().ActivityType().GetName()}
	req.ActivityOptions.HeartbeatTimeout = durationpb.New(time.Second)
	req.ActivityOptions.HandoffOptions.RetryPolicy = &commonpb.RetryPolicy{NonRetryableErrorTypes: []string{"excluded"}}
	req.UpdateMask.Paths = []string{"heartbeat_timeout", "handoffOptions.retryPolicy.nonRetryableErrorTypes"}
	_, err = client.UpdateActivityOptions(a.testContext(), req)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	protorequire.ProtoEqual(t, before, a.pendingActivityInfo(t).GetActivityOptions())
}

func (s *workflowActivityOperatorSuite) TestHandoffHeartbeatMetadataAfterTaskQueueUpdate() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.FrontendContextMetadataSetTrailer, true))
	cfg := activityConfig{HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, nil)

	// Move the activity before pickup so the scheduled event and the worker task have different queues.
	newQueue := a.taskQueue + "-updated"
	update := &workflowservice.UpdateActivityExecutionOptionsRequest{
		Namespace:  env.Namespace().String(),
		WorkflowId: a.workflowID,
		RunId:      a.runID,
		ActivityId: a.activityID,
		RequestId:  "move-activity",
		ActivityOptions: &activitypb.ActivityOptions{
			TaskQueue: &taskqueuepb.TaskQueue{Name: newQueue},
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"task_queue.name"}},
	}
	_, err := env.FrontendClient().UpdateActivityExecutionOptions(a.testContext(), update)
	require.NoError(t, err)

	a.taskQueue = newQueue
	a.driveEvent(t, model.Poll)
	task := a.taskResponse()

	var trailer metadata.MD
	heartbeat := &workflowservice.RecordActivityTaskHeartbeatRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
	}
	_, err = env.FrontendClient().RecordActivityTaskHeartbeat(a.testContext(), heartbeat, grpc.Trailer(&trailer))
	require.NoError(t, err)

	entries := contextMetadataFromTrailer(t, trailer)
	require.Equal(t, task.GetActivityType().GetName(), entries[contextutil.ActivityTypeKey(a.scheduledEventID)])
	require.Equal(t, newQueue, entries[contextutil.ActivityTaskQueueKey(a.scheduledEventID)])
	a.driveEvent(t, model.Complete)
}

func TestActivityAPIUpdateSuite(t *testing.T) {
	parallelsuite.Run(t, &ActivityAPIUpdateSuite{})
}

func (s *ActivityAPIUpdateSuite) TestClient() {
	for _, api := range updateAPIs() {
		s.Run(api.name, func(s *ActivityAPIUpdateSuite) {

			s.Run("ChangeRetryInterval", func(s *ActivityAPIUpdateSuite) {
				env := testcore.NewEnv(s.T())

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				activityUpdated := make(chan struct{})

				var startedActivityCount atomic.Int32
				activityFunction := func() (string, error) {
					startedActivityCount.Add(1)
					if startedActivityCount.Load() == 1 {
						activityErr := errors.New("bad-luck-please-retry")

						return "", activityErr
					}

					s.Rcv(activityUpdated)
					return "done!", nil
				}

				scheduleToCloseTimeout := 30 * time.Minute
				retryTimeout := 10 * time.Minute
				workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, scheduleToCloseTimeout, retryTimeout)

				env.SdkWorker().RegisterWorkflow(workflowFn)
				env.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: env.WorkerTaskQueue(),
				}

				workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				s.NoError(err)

				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Len(description.GetPendingActivities(), 1)
					s.Equal(int32(1), startedActivityCount.Load())
				}, await.PollBackoff(500*time.Millisecond))

				_, err = api.update(ctx, env, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval: durationpb.New(1 * time.Second),
						},
					},
					[]string{"retry_policy.initial_interval"},
					false,
				)
				s.NoError(err)

				description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
				s.NoError(err)
				s.Len(description.PendingActivities, 1)

				select {
				case activityUpdated <- struct{}{}:
				case <-ctx.Done():
					s.FailNow("timed out waiting for activity to receive update signal")
				}

				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err = env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Empty(description.GetPendingActivities())
					s.Equal(int32(2), startedActivityCount.Load())
				}, await.Timeout(3*time.Second))

				var out string
				err = workflowRun.Get(ctx, &out)

				s.NoError(err)
			})

			s.Run("ChangeScheduleToClose", func(s *ActivityAPIUpdateSuite) {
				env := testcore.NewEnv(s.T())

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				var startedActivityCount atomic.Int32
				activityFunction := func() (string, error) {
					startedActivityCount.Add(1)
					if startedActivityCount.Load() == 1 {
						activityErr := errors.New("bad-luck-please-retry")
						return "", activityErr
					}
					return "done!", nil
				}

				scheduleToCloseTimeout := 30 * time.Minute
				retryTimeout := 10 * time.Minute

				workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, scheduleToCloseTimeout, retryTimeout)

				env.SdkWorker().RegisterWorkflow(workflowFn)
				env.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: env.WorkerTaskQueue(),
				}

				workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				s.NoError(err)

				// wait for activity to start (and fail)
				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Len(description.GetPendingActivities(), 1)
					s.Equal(int32(1), startedActivityCount.Load())

				}, await.Timeout(2*time.Second))

				// update schedule_to_close_timeout
				_, err = api.update(ctx, env, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						ScheduleToCloseTimeout: durationpb.New(1 * time.Second),
					},
					[]string{"schedule_to_close_timeout"},
					false,
				)
				s.NoError(err)

				// activity should fail immediately
				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Empty(description.GetPendingActivities())
					s.Equal(int32(1), startedActivityCount.Load())
				}, await.Timeout(2*time.Second))

				var out string
				err = workflowRun.Get(ctx, &out)
				var activityError *temporal.ActivityError
				s.ErrorAs(err, &activityError)
				// SCHEDULE_TO_CLOSE timeout now returns RETRY_STATE_TIMEOUT instead of RETRY_STATE_NON_RETRYABLE_FAILURE
				s.Equal(enumspb.RETRY_STATE_TIMEOUT, activityError.RetryState())
				var timeoutError *temporal.TimeoutError
				s.ErrorAs(activityError, &timeoutError)
				s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutError.TimeoutType())
				s.Equal(int32(1), startedActivityCount.Load())
			})

			s.Run("ChangeScheduleToCloseAndRetry", func(s *ActivityAPIUpdateSuite) {
				// change both schedule to close and retry policy
				// initial values are chosen in such a way that activity will fail due to schedule to close timeout
				// we change schedule to close to a longer value and retry policy to a shorter value
				// after that activity should succeed
				env := testcore.NewEnv(s.T())

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				var startedActivityCount atomic.Int32
				activityFunction := func() (string, error) {
					startedActivityCount.Add(1)
					if startedActivityCount.Load() == 1 {
						activityErr := errors.New("bad-luck-please-retry")

						return "", activityErr
					}
					return "done!", nil
				}

				// make scheduleToClose shorter than retry 2nd retry interval
				scheduleToCloseTimeout := 8 * time.Second
				retryInterval := 5 * time.Second

				workflowFn := makeActivityUpdateWorkflowFunc(
					activityFunction, scheduleToCloseTimeout, retryInterval)

				env.SdkWorker().RegisterWorkflow(workflowFn)
				env.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: env.WorkerTaskQueue(),
				}

				workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				s.NoError(err)

				// wait for activity to start (and fail)
				s.Await(func(s *ActivityAPIUpdateSuite) {
					s.NotZero(startedActivityCount.Load())
				}, await.Timeout(2*time.Second))

				// update schedule_to_close_timeout, make it longer
				// also update retry policy interval, make it shorter
				newScheduleToCloseTimeout := 10 * time.Second
				respOpts, err := api.update(ctx, env, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						ScheduleToCloseTimeout: durationpb.New(newScheduleToCloseTimeout),
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval: durationpb.New(1 * time.Second),
						},
					},
					[]string{"schedule_to_close_timeout", "retry_policy.initial_interval"},
					false,
				)
				s.NoError(err)
				// check that the update was successful
				s.Equal(int64(newScheduleToCloseTimeout.Seconds()), respOpts.ScheduleToCloseTimeout.GetSeconds())
				// check that field we didn't update is the same
				s.Equal(int64(scheduleToCloseTimeout.Seconds()), respOpts.StartToCloseTimeout.GetSeconds())

				// now activity should succeed
				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Empty(description.GetPendingActivities())
					s.Equal(int32(2), startedActivityCount.Load())
				}, await.Timeout(5*time.Second))

				var out string
				err = workflowRun.Get(ctx, &out)
				s.NoError(err)
			})

			s.Run("ResetDefaultOptions", func(s *ActivityAPIUpdateSuite) {
				// plan:
				// 1. start the workflow, wait for activity to start and fail,
				// 2. update activity options to change retry policy maximum attempts
				// 3. reset activity options to default, verify that retry policy is reset to default
				// 4. update activity options again, this time change schedule to close timeout and retry policy initial interval
				// 5. let activity finish, verify that it finished with updated options
				env := testcore.NewEnv(s.T())

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				activityUpdated := make(chan struct{})

				var startedActivityCount atomic.Int32
				activityFunction := func() (string, error) {
					startedActivityCount.Add(1)
					if startedActivityCount.Load() == 1 {
						activityErr := errors.New("bad-luck-please-retry")

						return "", activityErr
					}

					s.Rcv(activityUpdated)
					return "done!", nil
				}

				scheduleToCloseTimeout := 30 * time.Minute
				retryTimeout := 10 * time.Minute
				workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, scheduleToCloseTimeout, retryTimeout)

				env.SdkWorker().RegisterWorkflow(workflowFn)
				env.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: env.WorkerTaskQueue(),
				}

				workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				s.NoError(err)

				// wait for activity to start (and fail)
				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Len(description.GetPendingActivities(), 1)
					s.Equal(int32(1), startedActivityCount.Load())
				}, await.PollBackoff(500*time.Millisecond))

				// update activity options, set retry policy to 1000 attempts
				_, err = api.update(ctx, env, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						RetryPolicy: &commonpb.RetryPolicy{
							MaximumAttempts: 1000,
						},
					},
					[]string{"retry_policy.maximum_attempts"},
					false,
				)
				s.NoError(err)

				// check that the update was successful
				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Len(description.PendingActivities, 1)
					s.Equal(int32(1000), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
				}, await.Timeout(3*time.Second))

				// reset activity options to default
				_, err = api.update(ctx, env, workflowRun.GetID(), "activity-id",
					nil,
					[]string{},
					true,
				)
				s.NoError(err)

				// check that the reset was successful
				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Len(description.PendingActivities, 1)
					s.Equal(int32(defaultMaximumAttempts), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
				}, await.Timeout(3*time.Second))

				// update activity options again, this time set retry interval to 1 second
				newScheduleToCloseTimeout := 10 * time.Second
				_, err = api.update(ctx, env, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						ScheduleToCloseTimeout: durationpb.New(newScheduleToCloseTimeout),
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval: durationpb.New(1 * time.Second),
						},
					},
					[]string{"schedule_to_close_timeout", "retry_policy.initial_interval"},
					false,
				)
				s.NoError(err)

				// let activity finish
				select {
				case activityUpdated <- struct{}{}:
				case <-ctx.Done():
					s.FailNow("timed out waiting for activity to receive update signal")
				}

				// wait for activity to finish
				s.Await(func(s *ActivityAPIUpdateSuite) {
					description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					s.NoError(err)
					s.Empty(description.GetPendingActivities())
					s.Equal(int32(2), startedActivityCount.Load())
				}, await.Timeout(3*time.Second))

				var out string
				err = workflowRun.Get(ctx, &out)

				s.NoError(err)
			})
		})
	}
}

// TestExecutionOptions tests the new UpdateActivityExecutionOptions RPC
// on workflow activities (workflow_id != ""), verifying it behaves identically to the
// existing UpdateActivityOptions RPC.
func (s *ActivityAPIUpdateSuite) TestExecutionOptions() {
	s.Run("ChangeRetryInterval", func(s *ActivityAPIUpdateSuite) {
		env := testcore.NewEnv(s.T())

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		activityUpdated := make(chan struct{})

		var startedActivityCount atomic.Int32
		activityFunction := func() (string, error) {
			startedActivityCount.Add(1)
			if startedActivityCount.Load() == 1 {
				return "", errors.New("bad-luck-please-retry")
			}
			s.Rcv(activityUpdated)
			return "done!", nil
		}

		workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, 30*time.Minute, 10*time.Minute)
		env.SdkWorker().RegisterWorkflow(workflowFn)
		env.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: env.WorkerTaskQueue(),
		}, workflowFn)
		s.NoError(err)

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Len(description.GetPendingActivities(), 1)
			s.Equal(int32(1), startedActivityCount.Load())
		}, await.PollBackoff(500*time.Millisecond))

		resp, err := env.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  env.Namespace().String(),
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
			ActivityId: "activity-id",
			ActivityOptions: &activitypb.ActivityOptions{
				RetryPolicy: &commonpb.RetryPolicy{
					InitialInterval: durationpb.New(1 * time.Second),
				},
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"retry_policy.initial_interval"}},
		})
		s.NoError(err)
		s.NotNil(resp)

		select {
		case activityUpdated <- struct{}{}:
		case <-ctx.Done():
			s.FailNow("timed out waiting for activity to receive update signal")
		}

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Empty(description.GetPendingActivities())
			s.Equal(int32(2), startedActivityCount.Load())
		}, await.Timeout(3*time.Second))

		var out string
		err = workflowRun.Get(ctx, &out)
		s.NoError(err)
	})

	s.Run("ChangeScheduleToClose", func(s *ActivityAPIUpdateSuite) {
		env := testcore.NewEnv(s.T())

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		var startedActivityCount atomic.Int32
		activityFunction := func() (string, error) {
			startedActivityCount.Add(1)
			if startedActivityCount.Load() == 1 {
				return "", errors.New("bad-luck-please-retry")
			}
			return "done!", nil
		}

		workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, 30*time.Minute, 10*time.Minute)
		env.SdkWorker().RegisterWorkflow(workflowFn)
		env.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: env.WorkerTaskQueue(),
		}, workflowFn)
		s.NoError(err)

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Len(description.GetPendingActivities(), 1)
			s.Equal(int32(1), startedActivityCount.Load())
		}, await.Timeout(2*time.Second))

		resp, err := env.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  env.Namespace().String(),
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
			ActivityId: "activity-id",
			ActivityOptions: &activitypb.ActivityOptions{
				ScheduleToCloseTimeout: durationpb.New(1 * time.Second),
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"schedule_to_close_timeout"}},
		})
		s.NoError(err)
		s.NotNil(resp)

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Empty(description.GetPendingActivities())
			s.Equal(int32(1), startedActivityCount.Load())
		}, await.Timeout(2*time.Second))

		var out string
		err = workflowRun.Get(ctx, &out)
		var activityError *temporal.ActivityError
		s.ErrorAs(err, &activityError)
		s.Equal(enumspb.RETRY_STATE_TIMEOUT, activityError.RetryState())
		var timeoutError *temporal.TimeoutError
		s.ErrorAs(activityError, &timeoutError)
		s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutError.TimeoutType())
		s.Equal(int32(1), startedActivityCount.Load())
	})

	s.Run("ChangeScheduleToCloseAndRetry", func(s *ActivityAPIUpdateSuite) {
		env := testcore.NewEnv(s.T())

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		var startedActivityCount atomic.Int32
		activityFunction := func() (string, error) {
			startedActivityCount.Add(1)
			if startedActivityCount.Load() == 1 {
				return "", errors.New("bad-luck-please-retry")
			}
			return "done!", nil
		}

		scheduleToCloseTimeout := 8 * time.Second
		workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, scheduleToCloseTimeout, 5*time.Second)
		env.SdkWorker().RegisterWorkflow(workflowFn)
		env.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: env.WorkerTaskQueue(),
		}, workflowFn)
		s.NoError(err)

		s.Await(func(s *ActivityAPIUpdateSuite) {
			s.NotZero(startedActivityCount.Load())
		}, await.Timeout(2*time.Second))

		newScheduleToCloseTimeout := 10 * time.Second
		resp, err := env.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  env.Namespace().String(),
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
			ActivityId: "activity-id",
			ActivityOptions: &activitypb.ActivityOptions{
				ScheduleToCloseTimeout: durationpb.New(newScheduleToCloseTimeout),
				RetryPolicy: &commonpb.RetryPolicy{
					InitialInterval: durationpb.New(1 * time.Second),
				},
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"schedule_to_close_timeout", "retry_policy.initial_interval"}},
		})
		s.NoError(err)
		s.NotNil(resp)
		s.Equal(int64(newScheduleToCloseTimeout.Seconds()), resp.GetActivityOptions().ScheduleToCloseTimeout.GetSeconds())
		s.Equal(int64(scheduleToCloseTimeout.Seconds()), resp.GetActivityOptions().StartToCloseTimeout.GetSeconds())

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Empty(description.GetPendingActivities())
			s.Equal(int32(2), startedActivityCount.Load())
		}, await.Timeout(5*time.Second))

		var out string
		err = workflowRun.Get(ctx, &out)
		s.NoError(err)
	})

	s.Run("ResetDefaultOptions", func(s *ActivityAPIUpdateSuite) {
		env := testcore.NewEnv(s.T())

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		activityUpdated := make(chan struct{})

		var startedActivityCount atomic.Int32
		activityFunction := func() (string, error) {
			startedActivityCount.Add(1)
			if startedActivityCount.Load() == 1 {
				return "", errors.New("bad-luck-please-retry")
			}
			s.Rcv(activityUpdated)
			return "done!", nil
		}

		workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, 30*time.Minute, 10*time.Minute)
		env.SdkWorker().RegisterWorkflow(workflowFn)
		env.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := env.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: env.WorkerTaskQueue(),
		}, workflowFn)
		s.NoError(err)

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Len(description.GetPendingActivities(), 1)
			s.Equal(int32(1), startedActivityCount.Load())
		}, await.PollBackoff(500*time.Millisecond))

		// Update max attempts to 1000.
		resp, err := env.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  env.Namespace().String(),
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
			ActivityId: "activity-id",
			ActivityOptions: &activitypb.ActivityOptions{
				RetryPolicy: &commonpb.RetryPolicy{
					MaximumAttempts: 1000,
				},
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"retry_policy.maximum_attempts"}},
		})
		s.NoError(err)
		s.NotNil(resp)

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Len(description.PendingActivities, 1)
			s.Equal(int32(1000), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
		}, await.Timeout(3*time.Second))

		// Reset to original options.
		resp, err = env.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:       env.Namespace().String(),
			WorkflowId:      workflowRun.GetID(),
			RunId:           workflowRun.GetRunID(),
			ActivityId:      "activity-id",
			RestoreOriginal: true,
		})
		s.NoError(err)
		s.NotNil(resp)

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Len(description.PendingActivities, 1)
			s.Equal(int32(defaultMaximumAttempts), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
		}, await.Timeout(3*time.Second))

		// Update retry interval to unblock the second attempt.
		resp, err = env.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  env.Namespace().String(),
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
			ActivityId: "activity-id",
			ActivityOptions: &activitypb.ActivityOptions{
				ScheduleToCloseTimeout: durationpb.New(10 * time.Second),
				RetryPolicy: &commonpb.RetryPolicy{
					InitialInterval: durationpb.New(1 * time.Second),
				},
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"schedule_to_close_timeout", "retry_policy.initial_interval"}},
		})
		s.NoError(err)
		s.NotNil(resp)

		select {
		case activityUpdated <- struct{}{}:
		case <-ctx.Done():
			s.FailNow("timed out waiting for activity to receive update signal")
		}

		s.Await(func(s *ActivityAPIUpdateSuite) {
			description, err := env.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			s.NoError(err)
			s.Empty(description.GetPendingActivities())
			s.Equal(int32(2), startedActivityCount.Load())
		}, await.Timeout(3*time.Second))

		var out string
		err = workflowRun.Get(ctx, &out)
		s.NoError(err)
	})
}
