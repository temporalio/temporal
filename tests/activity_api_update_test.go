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
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/tests/testcore"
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

func TestActivityApiUpdateClientTestSuite(t *testing.T) {
	t.Parallel()

	for _, api := range updateAPIs() {
		t.Run(api.name, func(t *testing.T) {
			t.Parallel()

			t.Run("TestActivityUpdateApi_ChangeRetryInterval", func(t *testing.T) {
				s := testcore.NewEnv(t)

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

					await.Rcv(t, activityUpdated)
					return "done!", nil
				}

				scheduleToCloseTimeout := 30 * time.Minute
				retryTimeout := 10 * time.Minute
				workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, scheduleToCloseTimeout, retryTimeout)

				s.SdkWorker().RegisterWorkflow(workflowFn)
				s.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: s.WorkerTaskQueue(),
				}

				workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				require.NoError(t, err)

				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 1)
					require.Equal(t, int32(1), startedActivityCount.Load())
				}, 10*time.Second, 500*time.Millisecond)

				_, err = api.update(ctx, s, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval: durationpb.New(1 * time.Second),
						},
					},
					[]string{"retry_policy.initial_interval"},
					false,
				)
				require.NoError(t, err)

				description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
				require.NoError(t, err)
				s.Len(description.PendingActivities, 1)

				select {
				case activityUpdated <- struct{}{}:
				case <-ctx.Done():
					t.Fatal("timed out waiting for activity to receive update signal")
				}

				await.Require(t.Context(), t, func(t *await.T) {
					description, err = s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Empty(t, description.GetPendingActivities())
					require.Equal(t, int32(2), startedActivityCount.Load())
				}, 3*time.Second, 100*time.Millisecond)

				var out string
				err = workflowRun.Get(ctx, &out)

				require.NoError(t, err)
			})

			t.Run("TestActivityUpdateApi_ChangeScheduleToClose", func(t *testing.T) {
				s := testcore.NewEnv(t)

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

				s.SdkWorker().RegisterWorkflow(workflowFn)
				s.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: s.WorkerTaskQueue(),
				}

				workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				require.NoError(t, err)

				// wait for activity to start (and fail)
				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 1)
					require.Equal(t, int32(1), startedActivityCount.Load())

				}, 2*time.Second, 200*time.Millisecond)

				// update schedule_to_close_timeout
				_, err = api.update(ctx, s, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						ScheduleToCloseTimeout: durationpb.New(1 * time.Second),
					},
					[]string{"schedule_to_close_timeout"},
					false,
				)
				require.NoError(t, err)

				// activity should fail immediately
				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Empty(t, description.GetPendingActivities())
					require.Equal(t, int32(1), startedActivityCount.Load())
				}, 2*time.Second, 200*time.Millisecond)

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

			t.Run("TestActivityUpdateApi_ChangeScheduleToCloseAndRetry", func(t *testing.T) {
				// change both schedule to close and retry policy
				// initial values are chosen in such a way that activity will fail due to schedule to close timeout
				// we change schedule to close to a longer value and retry policy to a shorter value
				// after that activity should succeed
				s := testcore.NewEnv(t)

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

				s.SdkWorker().RegisterWorkflow(workflowFn)
				s.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: s.WorkerTaskQueue(),
				}

				workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				require.NoError(t, err)

				// wait for activity to start (and fail)
				await.Require(t.Context(), t, func(t *await.T) {
					require.NotZero(t, startedActivityCount.Load())
				}, 2*time.Second, 200*time.Millisecond)

				// update schedule_to_close_timeout, make it longer
				// also update retry policy interval, make it shorter
				newScheduleToCloseTimeout := 10 * time.Second
				respOpts, err := api.update(ctx, s, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						ScheduleToCloseTimeout: durationpb.New(newScheduleToCloseTimeout),
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval: durationpb.New(1 * time.Second),
						},
					},
					[]string{"schedule_to_close_timeout", "retry_policy.initial_interval"},
					false,
				)
				require.NoError(t, err)
				// check that the update was successful
				s.Equal(int64(newScheduleToCloseTimeout.Seconds()), respOpts.ScheduleToCloseTimeout.GetSeconds())
				// check that field we didn't update is the same
				s.Equal(int64(scheduleToCloseTimeout.Seconds()), respOpts.StartToCloseTimeout.GetSeconds())

				// now activity should succeed
				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Empty(t, description.GetPendingActivities())
					require.Equal(t, int32(2), startedActivityCount.Load())
				}, 5*time.Second, 200*time.Millisecond)

				var out string
				err = workflowRun.Get(ctx, &out)
				require.NoError(t, err)
			})

			t.Run("TestActivityUpdateApi_ResetDefaultOptions", func(t *testing.T) {
				// plan:
				// 1. start the workflow, wait for activity to start and fail,
				// 2. update activity options to change retry policy maximum attempts
				// 3. reset activity options to default, verify that retry policy is reset to default
				// 4. update activity options again, this time change schedule to close timeout and retry policy initial interval
				// 5. let activity finish, verify that it finished with updated options
				s := testcore.NewEnv(t)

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

					await.Rcv(t, activityUpdated)
					return "done!", nil
				}

				scheduleToCloseTimeout := 30 * time.Minute
				retryTimeout := 10 * time.Minute
				workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, scheduleToCloseTimeout, retryTimeout)

				s.SdkWorker().RegisterWorkflow(workflowFn)
				s.SdkWorker().RegisterActivity(activityFunction)

				workflowOptions := sdkclient.StartWorkflowOptions{
					ID:        activityUpdateWorkflowID,
					TaskQueue: s.WorkerTaskQueue(),
				}

				workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, workflowOptions, workflowFn)
				require.NoError(t, err)

				// wait for activity to start (and fail)
				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 1)
					require.Equal(t, int32(1), startedActivityCount.Load())
				}, 10*time.Second, 500*time.Millisecond)

				// update activity options, set retry policy to 1000 attempts
				_, err = api.update(ctx, s, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						RetryPolicy: &commonpb.RetryPolicy{
							MaximumAttempts: 1000,
						},
					},
					[]string{"retry_policy.maximum_attempts"},
					false,
				)
				require.NoError(t, err)

				// check that the update was successful
				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Len(t, description.PendingActivities, 1)
					require.Equal(t, int32(1000), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
				}, 3*time.Second, 200*time.Millisecond)

				// reset activity options to default
				_, err = api.update(ctx, s, workflowRun.GetID(), "activity-id",
					nil,
					[]string{},
					true,
				)
				require.NoError(t, err)

				// check that the reset was successful
				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Len(t, description.PendingActivities, 1)
					require.Equal(t, int32(defaultMaximumAttempts), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
				}, 3*time.Second, 200*time.Millisecond)

				// update activity options again, this time set retry interval to 1 second
				newScheduleToCloseTimeout := 10 * time.Second
				_, err = api.update(ctx, s, workflowRun.GetID(), "activity-id",
					&activitypb.ActivityOptions{
						ScheduleToCloseTimeout: durationpb.New(newScheduleToCloseTimeout),
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval: durationpb.New(1 * time.Second),
						},
					},
					[]string{"schedule_to_close_timeout", "retry_policy.initial_interval"},
					false,
				)
				require.NoError(t, err)

				// let activity finish
				select {
				case activityUpdated <- struct{}{}:
				case <-ctx.Done():
					t.Fatal("timed out waiting for activity to receive update signal")
				}

				// wait for activity to finish
				await.Require(t.Context(), t, func(t *await.T) {
					description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
					require.NoError(t, err)
					require.Empty(t, description.GetPendingActivities())
					require.Equal(t, int32(2), startedActivityCount.Load())
				}, 3*time.Second, 100*time.Millisecond)

				var out string
				err = workflowRun.Get(ctx, &out)

				require.NoError(t, err)
			})
		})
	}
}

// TestActivityUpdateExecutionOptionsApi tests the new UpdateActivityExecutionOptions RPC
// on workflow activities (workflow_id != ""), verifying it behaves identically to the
// existing UpdateActivityOptions RPC.
func TestActivityUpdateExecutionOptionsApi(t *testing.T) {
	t.Parallel()

	t.Run("ChangeRetryInterval", func(t *testing.T) {
		s := testcore.NewEnv(t)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		activityUpdated := make(chan struct{})

		var startedActivityCount atomic.Int32
		activityFunction := func() (string, error) {
			startedActivityCount.Add(1)
			if startedActivityCount.Load() == 1 {
				return "", errors.New("bad-luck-please-retry")
			}
			await.Rcv(t, activityUpdated)
			return "done!", nil
		}

		workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, 30*time.Minute, 10*time.Minute)
		s.SdkWorker().RegisterWorkflow(workflowFn)
		s.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: s.WorkerTaskQueue(),
		}, workflowFn)
		require.NoError(t, err)

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 1)
			require.Equal(t, int32(1), startedActivityCount.Load())
		}, 10*time.Second, 500*time.Millisecond)

		resp, err := s.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  s.Namespace().String(),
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
		require.NoError(t, err)
		s.NotNil(resp)

		select {
		case activityUpdated <- struct{}{}:
		case <-ctx.Done():
			t.Fatal("timed out waiting for activity to receive update signal")
		}

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Empty(t, description.GetPendingActivities())
			require.Equal(t, int32(2), startedActivityCount.Load())
		}, 3*time.Second, 100*time.Millisecond)

		var out string
		err = workflowRun.Get(ctx, &out)
		require.NoError(t, err)
	})

	t.Run("ChangeScheduleToClose", func(t *testing.T) {
		s := testcore.NewEnv(t)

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
		s.SdkWorker().RegisterWorkflow(workflowFn)
		s.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: s.WorkerTaskQueue(),
		}, workflowFn)
		require.NoError(t, err)

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 1)
			require.Equal(t, int32(1), startedActivityCount.Load())
		}, 2*time.Second, 200*time.Millisecond)

		resp, err := s.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  s.Namespace().String(),
			WorkflowId: workflowRun.GetID(),
			RunId:      workflowRun.GetRunID(),
			ActivityId: "activity-id",
			ActivityOptions: &activitypb.ActivityOptions{
				ScheduleToCloseTimeout: durationpb.New(1 * time.Second),
			},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"schedule_to_close_timeout"}},
		})
		require.NoError(t, err)
		s.NotNil(resp)

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Empty(t, description.GetPendingActivities())
			require.Equal(t, int32(1), startedActivityCount.Load())
		}, 2*time.Second, 200*time.Millisecond)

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

	t.Run("ChangeScheduleToCloseAndRetry", func(t *testing.T) {
		s := testcore.NewEnv(t)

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
		s.SdkWorker().RegisterWorkflow(workflowFn)
		s.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: s.WorkerTaskQueue(),
		}, workflowFn)
		require.NoError(t, err)

		await.Require(t.Context(), t, func(t *await.T) {
			require.NotZero(t, startedActivityCount.Load())
		}, 2*time.Second, 200*time.Millisecond)

		newScheduleToCloseTimeout := 10 * time.Second
		resp, err := s.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  s.Namespace().String(),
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
		require.NoError(t, err)
		s.NotNil(resp)
		s.Equal(int64(newScheduleToCloseTimeout.Seconds()), resp.GetActivityOptions().ScheduleToCloseTimeout.GetSeconds())
		s.Equal(int64(scheduleToCloseTimeout.Seconds()), resp.GetActivityOptions().StartToCloseTimeout.GetSeconds())

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Empty(t, description.GetPendingActivities())
			require.Equal(t, int32(2), startedActivityCount.Load())
		}, 5*time.Second, 200*time.Millisecond)

		var out string
		err = workflowRun.Get(ctx, &out)
		require.NoError(t, err)
	})

	t.Run("ResetDefaultOptions", func(t *testing.T) {
		s := testcore.NewEnv(t)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		activityUpdated := make(chan struct{})

		var startedActivityCount atomic.Int32
		activityFunction := func() (string, error) {
			startedActivityCount.Add(1)
			if startedActivityCount.Load() == 1 {
				return "", errors.New("bad-luck-please-retry")
			}
			await.Rcv(t, activityUpdated)
			return "done!", nil
		}

		workflowFn := makeActivityUpdateWorkflowFunc(activityFunction, 30*time.Minute, 10*time.Minute)
		s.SdkWorker().RegisterWorkflow(workflowFn)
		s.SdkWorker().RegisterActivity(activityFunction)

		workflowRun, err := s.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
			ID:        activityUpdateWorkflowID,
			TaskQueue: s.WorkerTaskQueue(),
		}, workflowFn)
		require.NoError(t, err)

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 1)
			require.Equal(t, int32(1), startedActivityCount.Load())
		}, 10*time.Second, 500*time.Millisecond)

		// Update max attempts to 1000.
		resp, err := s.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  s.Namespace().String(),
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
		require.NoError(t, err)
		s.NotNil(resp)

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Len(t, description.PendingActivities, 1)
			require.Equal(t, int32(1000), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
		}, 3*time.Second, 200*time.Millisecond)

		// Reset to original options.
		resp, err = s.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:       s.Namespace().String(),
			WorkflowId:      workflowRun.GetID(),
			RunId:           workflowRun.GetRunID(),
			ActivityId:      "activity-id",
			RestoreOriginal: true,
		})
		require.NoError(t, err)
		s.NotNil(resp)

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Len(t, description.PendingActivities, 1)
			require.Equal(t, int32(defaultMaximumAttempts), description.PendingActivities[0].GetActivityOptions().GetRetryPolicy().GetMaximumAttempts())
		}, 3*time.Second, 200*time.Millisecond)

		// Update retry interval to unblock the second attempt.
		resp, err = s.FrontendClient().UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:  s.Namespace().String(),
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
		require.NoError(t, err)
		s.NotNil(resp)

		select {
		case activityUpdated <- struct{}{}:
		case <-ctx.Done():
			t.Fatal("timed out waiting for activity to receive update signal")
		}

		await.Require(t.Context(), t, func(t *await.T) {
			description, err := s.SdkClient().DescribeWorkflowExecution(ctx, workflowRun.GetID(), workflowRun.GetRunID())
			require.NoError(t, err)
			require.Empty(t, description.GetPendingActivities())
			require.Equal(t, int32(2), startedActivityCount.Load())
		}, 3*time.Second, 100*time.Millisecond)

		var out string
		err = workflowRun.Get(ctx, &out)
		require.NoError(t, err)
	})
}
