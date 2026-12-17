package tests

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	chasmactivity "go.temporal.io/server/chasm/lib/activity"
	activitystatepb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/activity/model"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/convert"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence/serialization"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

type ActivityTestSuite struct {
	parallelsuite.Suite[*ActivityTestSuite]
}

type ActivityClientTestSuite struct {
	parallelsuite.Suite[*ActivityClientTestSuite]
}

func TestActivityTestSuite(t *testing.T) {
	parallelsuite.Run(t, &ActivityTestSuite{})
}

func TestActivityClientTestSuite(t *testing.T) {
	parallelsuite.Run(t, &ActivityClientTestSuite{})
}

type workflowActivityOperatorSuite struct {
	parallelsuite.Suite[*workflowActivityOperatorSuite]
}

func TestWorkflowActivityOperatorSuite(t *testing.T) {
	parallelsuite.Run(t, &workflowActivityOperatorSuite{})
}

func (s *workflowActivityOperatorSuite) TestChasmActivityTimeoutAfterHandoffDisabled() {
	t := s.T()
	env := newActivityParityEnv(t)
	cfg := activityConfig{MaxAttempts: 1, StartToClose: 5 * activityShortTimeout, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
	env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false,
	}})
	a.driveEvent(t, model.StartToCloseElapses)
	timeout := a.timeoutInfo(t)
	require.True(t, timeout.terminal)
	require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, timeout.timeout)
	require.Nil(t, a.pendingActivityInfo(t))
}

func (s *workflowActivityOperatorSuite) TestMixedOwnerPendingActivityLimit() {
	t := s.T()
	env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.NumPendingActivitiesLimitError, 2), testcore.WithDisableTestloggerFailure())
	cfg := activityConfig{MaxAttempts: 3, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
	client := env.FrontendClient()
	execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
	schedule := func(id string) error {
		t.Helper()
		_, err := client.SignalWorkflowExecution(a.testContext(), &workflowservice.SignalWorkflowExecutionRequest{
			Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "schedule-" + id,
		})
		require.NoError(t, err)
		task, err := client.PollWorkflowTaskQueue(a.testContext(), &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue}, Identity: "test",
		})
		require.NoError(t, err)
		require.NotEmpty(t, task.GetTaskToken())
		_, err = client.RespondWorkflowTaskCompleted(a.testContext(), &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(), Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: id, ActivityType: env.Tv().ActivityType(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
					StartToCloseTimeout: durationpb.New(time.Minute),
				}},
			}},
		})
		return err
	}
	require.NoError(t, schedule("legacy"))
	description, err := client.DescribeWorkflowExecution(a.testContext(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, description.GetPendingActivities(), 2)
	require.ErrorContains(t, schedule("over-limit"), "PendingActivitiesLimitExceeded")
	history, err := client.GetWorkflowExecutionHistory(a.testContext(), &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	foundLimit := false
	for _, event := range history.GetHistory().GetEvents() {
		if event.GetWorkflowTaskFailedEventAttributes().GetCause() == enumspb.WORKFLOW_TASK_FAILED_CAUSE_PENDING_ACTIVITIES_LIMIT_EXCEEDED {
			foundLimit = true
		}
	}
	require.True(t, foundLimit, "legacy and CHASM activities must share the pending activity limit")
	description, err = client.DescribeWorkflowExecution(a.testContext(), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, description.GetPendingActivities(), 2)
}

func (s *workflowActivityOperatorSuite) TestCompletionTransactionSizeLimit() {
	for _, tc := range []struct {
		name  string
		chasm bool
	}{{name: "WorkflowActivity"}, {name: "ChasmWorkflowActivity", chasm: true}} {
		s.Run(tc.name, func(s *workflowActivityOperatorSuite) {
			t := s.T()
			env := newActivityParityEnv(t,
				testcore.WithDynamicConfig(dynamicconfig.TransactionSizeLimit, 4096),
				testcore.WithDisableTestloggerFailure(),
			)
			cfg := activityConfig{MaxAttempts: 1}
			if tc.chasm {
				cfg.HandoffOptions = &activitypb.HandoffOptions{}
			}
			a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
			_, err := env.FrontendClient().RespondActivityTaskCompleted(s.Context(), &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: a.taskResponse().GetTaskToken(),
				Result: payloads.EncodeBytes(make([]byte, 10*1024)),
			})
			require.ErrorContains(t, err, "transaction size", "a completion larger than the persistence transaction limit must not be accepted")
			require.NotNil(t, a.pendingActivityInfo(t), "the rejected completion must not partially close the activity")
			require.NoError(t, a.rpc(t, model.Complete), "the original worker token must remain valid after the rejected completion")
		})
	}
}

func (s *ActivityClientTestSuite) TestActivityScheduleToClose_FiredDuringBackoff() {
	env := testcore.NewEnv(s.T())
	// We have activity that always fails.
	// We have backoff timers and schedule_to_close activity timeout happens during that backoff timer.
	// activity will be scheduled twice. After second failure (that should happen at ~4.2 sec) next retry will not
	// be scheduled because "schedule_to_close" will happen before retry happens
	initialRetryInterval := time.Second * 2
	scheduleToCloseTimeout := 3 * time.Second
	startToCloseTimeout := 1 * time.Second

	activityRetryPolicy := &temporal.RetryPolicy{
		InitialInterval:    initialRetryInterval,
		BackoffCoefficient: 1,
		MaximumInterval:    time.Second * 10,
	}

	var activityCompleted atomic.Int32
	activityFunction := func() (string, error) {
		activityErr := errors.New("bad-luck-please-retry") //nolint:err113
		activityCompleted.Add(1)
		return "", activityErr
	}

	workflowFn := func(ctx workflow.Context) (string, error) {
		var ret string
		err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			DisableEagerExecution:  true,
			StartToCloseTimeout:    startToCloseTimeout,
			ScheduleToCloseTimeout: scheduleToCloseTimeout,
			RetryPolicy:            activityRetryPolicy,
		}), activityFunction).Get(ctx, &ret)
		return "done!", err
	}

	env.SdkWorker().RegisterWorkflow(workflowFn)
	env.SdkWorker().RegisterActivity(activityFunction)

	wfId := "functional-test-gethistoryreverse"
	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:        wfId,
		TaskQueue: env.WorkerTaskQueue(),
	}
	workflowRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), workflowOptions, workflowFn)
	s.NoError(err)

	var out string
	err = workflowRun.Get(s.Context(), &out)

	s.Error(err)
	var wfExecutionError *temporal.WorkflowExecutionError
	s.ErrorAs(err, &wfExecutionError)
	var activityError *temporal.ActivityError
	s.ErrorAs(wfExecutionError, &activityError)
	s.Equal(enumspb.RETRY_STATE_TIMEOUT, activityError.RetryState())

	s.Equal(int32(2), activityCompleted.Load())

}

func (s *ActivityClientTestSuite) TestActivityScheduleToClose_FiredDuringActivityRun() {
	env := testcore.NewEnv(s.T())
	// We have activity that always fails.
	// We have backoff timers and schedule_to_close activity timeout happens while activity is running.
	// activity will be scheduled twice.
	// "schedule_to_close" timer should fire while activity is running for a second time
	scheduleToCloseTimeout := 7 * time.Second
	startToCloseTimeout := 3 * time.Second

	activityRetryPolicy := &temporal.RetryPolicy{
		InitialInterval:    time.Second * 1,
		BackoffCoefficient: 1,
	}
	var activityFinishedAt time.Time
	var workflowFinishedAt time.Time

	var activityCompleted atomic.Int32
	var wg sync.WaitGroup

	// we need schedule_to_close timeout to fire when 3rd retry is running
	// with 2 sec run time and 1 sec between retries 3rd retry will start around 2+1+2+1=6 sec
	// with 2 sec run time it will finish at 8 sec
	// schedule to close is set to 7 sec. This way schedule to close timeout should fire.
	activityFunction := func() (string, error) {
		defer wg.Done()
		activityErr := errors.New("bad-luck-please-retry") //nolint:err113
		time.Sleep(2 * time.Second)                        //nolint:forbidigo
		activityCompleted.Add(1)
		activityFinishedAt = time.Now().UTC()
		return "", activityErr
	}

	wg.Add(3) // activity should be executed 3 times
	workflowFn := func(ctx workflow.Context) (string, error) {
		var ret string
		err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			DisableEagerExecution:  true,
			StartToCloseTimeout:    startToCloseTimeout,
			ScheduleToCloseTimeout: scheduleToCloseTimeout,
			RetryPolicy:            activityRetryPolicy,
		}), activityFunction).Get(ctx, &ret)
		return "done!", err
	}

	env.SdkWorker().RegisterWorkflow(workflowFn)
	env.SdkWorker().RegisterActivity(activityFunction)

	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:        s.T().Name(),
		TaskQueue: env.WorkerTaskQueue(),
	}
	workflowRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), workflowOptions, workflowFn)
	s.NoError(err)

	var out string
	err = workflowRun.Get(s.Context(), &out)
	var activityError *temporal.ActivityError
	s.ErrorAs(err, &activityError)
	s.Equal(enumspb.RETRY_STATE_TIMEOUT, activityError.RetryState())
	var timeoutError *temporal.TimeoutError
	s.ErrorAs(activityError, &timeoutError)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutError.TimeoutType())
	// schedule to close timeout should fire while last activity is still running.
	s.Equal(int32(2), activityCompleted.Load())

	// we expect activities to be executed 3 times. Wait for the last activity to finish
	workflowFinishedAt = time.Now().UTC()
	wg.Wait() // Wait for activity to finish
	s.Equal(int32(3), activityCompleted.Load())
	s.True(activityFinishedAt.After(workflowFinishedAt))
}

func (s *ActivityClientTestSuite) Test_ActivityTimeouts() {
	env := testcore.NewEnv(s.T())
	activityFn := func(ctx context.Context) error {
		info := activity.GetInfo(ctx)
		if strings.HasPrefix(info.ActivityID, "Heartbeat") {
			go func() {
				// NOTE: due to client side heartbeat batching, heartbeat may be sent
				// later than expected.
				// e.g. if activity heartbeat timeout is 2s,
				// and we call RecordHeartbeat() at 0s, 0.5s, 1s, 1.5s
				// the client by default will send two heartbeats at 0s and 2*0.8=1.6s
				// Now if when running the test, this heartbeat goroutine becomes slow,
				// and call RecordHeartbeat() after 1.6s, then that heartbeat will be sent
				// to server at 3.2s (the next batch).
				// Since the entire activity will finish at 5s, there won't be
				// any heartbeat timeout error.
				// so here, we reduce the duration between two heartbeats, so that they are
				// more likely be sent in the heartbeat batch at 1.6s
				// (basically increasing the room for delay in heartbeat goroutine from 0.1s to 1s)
				for i := range 3 {
					activity.RecordHeartbeat(ctx, i)
					time.Sleep(200 * time.Millisecond) //nolint:forbidigo
				}
			}()
		}

		time.Sleep(5 * time.Second) //nolint:forbidigo
		return nil
	}

	var err1, err2, err3, err4, err5, err6, err7, err8 error
	workflowFn := func(ctx workflow.Context) error {
		noRetryPolicy := &temporal.RetryPolicy{
			MaximumAttempts: 1, // disable retry
		}
		ctx1 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "ScheduleToStart",
			ScheduleToStartTimeout: 2 * time.Second,
			StartToCloseTimeout:    2 * time.Second,
			TaskQueue:              "NoWorkerTaskQueue",
			RetryPolicy:            noRetryPolicy,
		})
		f1 := workflow.ExecuteActivity(ctx1, activityFn)

		ctx2 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "StartToClose",
			ScheduleToStartTimeout: 2 * time.Second,
			StartToCloseTimeout:    2 * time.Second,
			RetryPolicy:            noRetryPolicy,
		})
		f2 := workflow.ExecuteActivity(ctx2, activityFn)

		ctx3 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "ScheduleToClose",
			ScheduleToCloseTimeout: 2 * time.Second,
			StartToCloseTimeout:    3 * time.Second,
			RetryPolicy:            noRetryPolicy,
		})
		f3 := workflow.ExecuteActivity(ctx3, activityFn)

		ctx4 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:          "ScheduleToCloseNotSet",
			StartToCloseTimeout: 2 * time.Second,
			RetryPolicy:         noRetryPolicy,
		})
		f4 := workflow.ExecuteActivity(ctx4, activityFn)

		ctx5 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "StartToCloseNotSet",
			ScheduleToCloseTimeout: 2 * time.Second,
			RetryPolicy:            noRetryPolicy,
		})
		f5 := workflow.ExecuteActivity(ctx5, activityFn)

		ctx6 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:          "Heartbeat",
			StartToCloseTimeout: 10 * time.Second,
			HeartbeatTimeout:    1 * time.Second,
			RetryPolicy:         noRetryPolicy,
		})
		f6 := workflow.ExecuteActivity(ctx6, activityFn)

		ctx7 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "HeartbeatWithScheduleToClose",
			ScheduleToCloseTimeout: 2 * time.Second,
			HeartbeatTimeout:       1 * time.Second,
		})
		f7 := workflow.ExecuteActivity(ctx7, activityFn)

		ctx8 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             "StartToCloseWithScheduleToClose",
			ScheduleToCloseTimeout: 3 * time.Second,
			StartToCloseTimeout:    2 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval: 2 * time.Second,
			},
		})
		f8 := workflow.ExecuteActivity(ctx8, activityFn)

		err1 = f1.Get(ctx1, nil)
		err2 = f2.Get(ctx2, nil)
		err3 = f3.Get(ctx3, nil)
		err4 = f4.Get(ctx4, nil)
		err5 = f5.Get(ctx5, nil)
		err6 = f6.Get(ctx6, nil)
		err7 = f7.Get(ctx7, nil)
		err8 = f8.Get(ctx8, nil)
		return nil
	}

	env.SdkWorker().RegisterActivity(activityFn)
	env.SdkWorker().RegisterWorkflow(workflowFn)

	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:                 "functional-test-activity-timeouts",
		TaskQueue:          env.WorkerTaskQueue(),
		WorkflowRunTimeout: 20 * time.Second,
	}
	workflowRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), workflowOptions, workflowFn)
	s.NoError(err)

	s.NotNil(workflowRun)
	s.NotEmpty(workflowRun.GetRunID())
	err = workflowRun.Get(s.Context(), nil)
	s.NoError(err)

	// verify activity timeout type
	var activityErr *temporal.ActivityError
	s.ErrorAs(err1, &activityErr)
	s.Equal("ScheduleToStart", activityErr.ActivityID())
	timeoutErr, ok := activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START, timeoutErr.TimeoutType())

	s.ErrorAs(err2, &activityErr)
	s.Equal("StartToClose", activityErr.ActivityID())
	timeoutErr, ok = activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, timeoutErr.TimeoutType())

	s.ErrorAs(err3, &activityErr)
	s.Equal("ScheduleToClose", activityErr.ActivityID())
	timeoutErr, ok = activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutErr.TimeoutType())

	s.ErrorAs(err4, &activityErr)
	s.Equal("ScheduleToCloseNotSet", activityErr.ActivityID())
	timeoutErr, ok = activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, timeoutErr.TimeoutType())

	s.ErrorAs(err5, &activityErr)
	s.Equal("StartToCloseNotSet", activityErr.ActivityID())
	timeoutErr, ok = activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutErr.TimeoutType())

	s.ErrorAs(err6, &activityErr)
	s.Equal("Heartbeat", activityErr.ActivityID())
	timeoutErr, ok = activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_HEARTBEAT, timeoutErr.TimeoutType())
	s.True(timeoutErr.HasLastHeartbeatDetails())
	var v int
	s.NoError(timeoutErr.LastHeartbeatDetails(&v))
	s.Equal(2, v)

	s.ErrorAs(err7, &activityErr)
	s.Equal("HeartbeatWithScheduleToClose", activityErr.ActivityID())
	timeoutErr, ok = activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutErr.TimeoutType())
	s.Equal("Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying (type: ScheduleToClose)", timeoutErr.Error())
	s.True(timeoutErr.HasLastHeartbeatDetails())
	v = 0
	s.NoError(timeoutErr.LastHeartbeatDetails(&v))
	s.Equal(2, v)

	s.ErrorAs(err8, &activityErr)
	s.Equal("StartToCloseWithScheduleToClose", activityErr.ActivityID())
	timeoutErr, ok = activityErr.Unwrap().(*temporal.TimeoutError)
	s.True(ok)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, timeoutErr.TimeoutType())
	s.Equal("Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying (type: ScheduleToClose)", timeoutErr.Error())
}

func (s *ActivityTestSuite) TestActivityHeartBeatWorkflow_Success() {
	env := testcore.NewEnv(s.T())
	id := "functional-heartbeat-test"
	wt := "functional-heartbeat-test-type"
	tl := "functional-heartbeat-test-taskqueue"
	identity := "worker1"
	activityName := "activity_timer"

	workflowType := &commonpb.WorkflowType{Name: wt}

	taskQueue := &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	header := &commonpb.Header{
		Fields: map[string]*commonpb.Payload{"tracing": payload.EncodeString("sample data")},
	}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          id,
		WorkflowType:        workflowType,
		TaskQueue:           taskQueue,
		Input:               nil,
		Header:              header,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)

	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	workflowComplete := false
	activityCount := int32(1)
	activityCounter := int32(0)

	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if activityCounter < activityCount {
			activityCounter++

			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:             convert.Int32ToString(activityCounter),
					ActivityType:           &commonpb.ActivityType{Name: activityName},
					TaskQueue:              &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
					Input:                  payloads.EncodeString("activity-input"),
					Header:                 header,
					ScheduleToCloseTimeout: durationpb.New(15 * time.Second),
					ScheduleToStartTimeout: durationpb.New(1 * time.Second),
					StartToCloseTimeout:    durationpb.New(15 * time.Second),
					HeartbeatTimeout:       durationpb.New(1 * time.Second),
				}},
			}}, nil
		}

		env.Logger.Info("Completing Workflow")

		workflowComplete = true
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
				Result: payloads.EncodeString("Done"),
			}},
		}}, nil
	}

	activityExecutedCount := 0
	atHandler := func(task *workflowservice.PollActivityTaskQueueResponse) (*commonpb.Payloads, bool, error) {
		s.Equal(id, task.WorkflowExecution.GetWorkflowId())
		s.Equal(activityName, task.ActivityType.GetName())
		for i := range 10 {
			env.Logger.Info("Heartbeating for activity", tag.ActivityID(task.ActivityId), tag.Counter(i))
			_, err := env.FrontendClient().RecordActivityTaskHeartbeat(s.Context(), &workflowservice.RecordActivityTaskHeartbeatRequest{
				Namespace: env.Namespace().String(),
				TaskToken: task.TaskToken,
				Details:   payloads.EncodeString("details"),
			})
			s.NoError(err)
			time.Sleep(10 * time.Millisecond) //nolint:forbidigo
		}
		activityExecutedCount++
		return payloads.EncodeString("Activity Result"), false, nil
	}

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueue,
		Identity:            identity,
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: atHandler,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	_, err := poller.PollAndProcessWorkflowTask()
	s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))

	err = poller.PollAndProcessActivityTask(false)
	s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))

	env.Logger.Info("Waiting for workflow to complete", tag.WorkflowRunID(we.RunId))

	s.False(workflowComplete)
	_, err = poller.PollAndProcessWorkflowTask(testcore.WithDumpHistory)
	s.NoError(err)
	s.True(workflowComplete)
	s.Equal(1, activityExecutedCount)

	// go over history and verify that the activity task scheduled event has header on it
	events := env.GetHistory(env.Namespace().String(), &commonpb.WorkflowExecution{
		WorkflowId: id,
		RunId:      we.GetRunId(),
	})

	s.EqualHistoryEvents(`
  1 WorkflowExecutionStarted
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 ActivityTaskScheduled {"Header":{"Fields":{"tracing":{"Data":"\"sample data\""}}} }
  6 ActivityTaskStarted
  7 ActivityTaskCompleted
  8 WorkflowTaskScheduled
  9 WorkflowTaskStarted
 10 WorkflowTaskCompleted
 11 WorkflowExecutionCompleted`, events)
}

func (s *ActivityTestSuite) TestActivityRetry() {
	env := testcore.NewEnv(s.T())
	tv := env.Tv()

	activityName := "activity_retry"
	timeoutActivityName := "timeout_activity"
	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          tv.WorkflowID(),
		WorkflowType:        tv.WorkflowType(),
		TaskQueue:           tv.TaskQueue(),
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            tv.WorkerIdentity(),
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)

	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	workflowComplete := false
	activitiesScheduled := false
	var activityAScheduled, activityAFailed, activityBScheduled, activityBTimeout *historypb.HistoryEvent

	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if !activitiesScheduled {
			activitiesScheduled = true

			return []*commandpb.Command{
				{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId:             "A",
						ActivityType:           &commonpb.ActivityType{Name: activityName},
						TaskQueue:              tv.TaskQueue(),
						Input:                  payloads.EncodeString("1"),
						ScheduleToCloseTimeout: durationpb.New(4 * time.Second),
						ScheduleToStartTimeout: durationpb.New(4 * time.Second),
						StartToCloseTimeout:    durationpb.New(4 * time.Second),
						HeartbeatTimeout:       durationpb.New(1 * time.Second),
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval:        durationpb.New(1 * time.Second),
							MaximumAttempts:        3,
							MaximumInterval:        durationpb.New(1 * time.Second),
							NonRetryableErrorTypes: []string{"bad-bug"},
							BackoffCoefficient:     1,
						},
					}}},
				{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId:             "B",
						ActivityType:           &commonpb.ActivityType{Name: timeoutActivityName},
						TaskQueue:              &taskqueuepb.TaskQueue{Name: "no_worker_taskqueue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
						Input:                  payloads.EncodeString("2"),
						ScheduleToCloseTimeout: durationpb.New(5 * time.Second),
						ScheduleToStartTimeout: durationpb.New(5 * time.Second),
						StartToCloseTimeout:    durationpb.New(5 * time.Second),
						HeartbeatTimeout:       durationpb.New(0 * time.Second),
					}}},
			}, nil
		} else if task.PreviousStartedEventId > 0 {
			for _, event := range task.History.Events[task.PreviousStartedEventId:] {
				switch event.GetEventType() { // nolint:exhaustive
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
					switch event.GetActivityTaskScheduledEventAttributes().GetActivityId() {
					case "A":
						activityAScheduled = event
					case "B":
						activityBScheduled = event
					}

				case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
					if event.GetActivityTaskFailedEventAttributes().GetScheduledEventId() == activityAScheduled.GetEventId() {
						activityAFailed = event
					}

				case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
					if event.GetActivityTaskTimedOutEventAttributes().GetScheduledEventId() == activityBScheduled.GetEventId() {
						activityBTimeout = event
					}
				}
			}
		}

		if activityAFailed != nil && activityBTimeout != nil {
			env.Logger.Info("Completing Workflow")
			workflowComplete = true
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: payloads.EncodeString("Done"),
				}},
			}}, nil
		}

		return []*commandpb.Command{}, nil
	}

	activityExecutedCount := 0
	atHandler := func(task *workflowservice.PollActivityTaskQueueResponse) (*commonpb.Payloads, bool, error) {
		s.Equal(tv.WorkflowID(), task.WorkflowExecution.GetWorkflowId())
		s.Equal(activityName, task.ActivityType.GetName())
		var err error
		if activityExecutedCount == 0 {
			err = errors.New("bad-luck-please-retry") //nolint:err113
		} else if activityExecutedCount == 1 {
			err = temporal.NewNonRetryableApplicationError("bad-bug", "", nil)
		}
		activityExecutedCount++
		return nil, false, err
	}

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           tv.TaskQueue(),
		Identity:            tv.WorkerIdentity(),
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: atHandler,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	describeWorkflowExecution := func() (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: tv.WorkflowID(),
				RunId:      we.RunId,
			},
		})
	}

	_, err := poller.PollAndProcessWorkflowTask()
	s.NoError(err)

	_, err = env.TaskPoller().PollAndHandleActivityTask(tv,
		func(task *workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
			s.Equal(tv.WorkflowID(), task.WorkflowExecution.GetWorkflowId())
			s.Equal(activityName, task.ActivityType.GetName())
			return nil, errors.New("bad-luck-please-retry")
		})
	s.NoError(err)

	descResp, err := describeWorkflowExecution()
	s.NoError(err)
	for _, pendingActivity := range descResp.GetPendingActivities() {
		if pendingActivity.GetActivityId() == "A" {
			s.NotNil(pendingActivity.GetLastFailure().GetApplicationFailureInfo())
			expectedErrString := "bad-luck-please-retry"
			s.Equal(expectedErrString, pendingActivity.GetLastFailure().GetMessage())
			s.False(pendingActivity.GetLastFailure().GetApplicationFailureInfo().GetNonRetryable())
			s.Equal(tv.WorkerIdentity(), pendingActivity.GetLastWorkerIdentity())
		}
	}

	_, err = env.TaskPoller().PollAndHandleActivityTask(tv,
		func(task *workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
			s.Equal(tv.WorkflowID(), task.WorkflowExecution.GetWorkflowId())
			s.Equal(activityName, task.ActivityType.GetName())
			return nil, temporal.NewNonRetryableApplicationError("bad-bug", "", nil)
		})
	s.NoError(err)

	descResp, err = describeWorkflowExecution()
	s.NoError(err)
	s.Len(descResp.GetPendingActivities(), 1)
	s.Equal("B", descResp.GetPendingActivities()[0].GetActivityId())

	env.Logger.Info("Waiting for workflow to complete", tag.WorkflowRunID(we.RunId))
	for i := range 3 {
		s.False(workflowComplete)

		env.Logger.Info("Processing workflow task:", tag.Counter(i))
		_, err := poller.PollAndProcessWorkflowTask(testcore.WithRetries(1))
		if err != nil {
			s.PrintHistoryEvents(env.GetHistory(env.Namespace().String(), &commonpb.WorkflowExecution{
				WorkflowId: tv.WorkflowID(),
				RunId:      we.GetRunId(),
			}))
		}
		s.NoError(err, "Poll for workflow task failed")

		if workflowComplete {
			break
		}
	}

	s.True(workflowComplete)
}

func (s *ActivityTestSuite) TestActivityRetry_Infinite() {
	env := testcore.NewEnv(s.T())
	id := "functional-activity-retry-test"
	wt := "functional-activity-retry-type"
	tl := "functional-activity-retry-taskqueue"
	identity := "worker1"
	activityName := "activity_retry"

	workflowType := &commonpb.WorkflowType{Name: wt}

	taskQueue := &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          id,
		WorkflowType:        workflowType,
		TaskQueue:           taskQueue,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)

	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	workflowComplete := false
	activitiesScheduled := false

	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if !activitiesScheduled {
			activitiesScheduled = true

			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId:          "A",
						ActivityType:        &commonpb.ActivityType{Name: activityName},
						TaskQueue:           &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
						Input:               payloads.EncodeString("1"),
						StartToCloseTimeout: durationpb.New(100 * time.Second),
						RetryPolicy: &commonpb.RetryPolicy{
							MaximumAttempts:    0,
							BackoffCoefficient: 1,
						},
					}},
			}}, nil
		}

		workflowComplete = true
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: payloads.EncodeString("Done"),
				},
			},
		}}, nil
	}

	activityExecutedCount := 0
	activityExecutedLimit := 4
	atHandler := func(task *workflowservice.PollActivityTaskQueueResponse) (*commonpb.Payloads, bool, error) {
		s.Equal(id, task.WorkflowExecution.GetWorkflowId())
		s.Equal(activityName, task.ActivityType.GetName())

		var err error
		if activityExecutedCount < activityExecutedLimit {
			err = errors.New("retry-error") //nolint:err113
		} else if activityExecutedCount == activityExecutedLimit {
			err = nil
		}
		activityExecutedCount++
		return nil, false, err
	}

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueue,
		Identity:            identity,
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: atHandler,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	_, err := poller.PollAndProcessWorkflowTask()
	s.NoError(err)

	for i := 0; i <= activityExecutedLimit; i++ {
		err = poller.PollAndProcessActivityTask(false)
		s.NoError(err)
	}

	_, err = poller.PollAndProcessWorkflowTask(testcore.WithRetries(1))
	s.NoError(err)
	s.True(workflowComplete)
}

func (s *ActivityTestSuite) TestActivityHeartBeatWorkflow_Timeout() {
	env := testcore.NewEnv(s.T())
	id := "functional-heartbeat-timeout-test"
	wt := "functional-heartbeat-timeout-test-type"
	tl := "functional-heartbeat-timeout-test-taskqueue"
	identity := "worker1"
	activityName := "activity_timer"

	workflowType := &commonpb.WorkflowType{Name: wt}

	taskQueue := &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          id,
		WorkflowType:        workflowType,
		TaskQueue:           taskQueue,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)

	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	workflowComplete := false
	activityCount := int32(1)
	activityCounter := int32(0)

	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {

		env.Logger.Info("Calling WorkflowTask Handler", tag.Counter(int(activityCounter)), tag.Number(int64(activityCount)))

		if activityCounter < activityCount {
			activityCounter++
			buf := new(bytes.Buffer)
			s.NoError(binary.Write(buf, binary.LittleEndian, activityCounter))

			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:             convert.Int32ToString(activityCounter),
					ActivityType:           &commonpb.ActivityType{Name: activityName},
					TaskQueue:              &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
					Input:                  payloads.EncodeBytes(buf.Bytes()),
					ScheduleToCloseTimeout: durationpb.New(15 * time.Second),
					ScheduleToStartTimeout: durationpb.New(1 * time.Second),
					StartToCloseTimeout:    durationpb.New(15 * time.Second),
					HeartbeatTimeout:       durationpb.New(1 * time.Second),
				}},
			}}, nil
		}

		workflowComplete = true
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
				Result: payloads.EncodeString("Done"),
			}},
		}}, nil
	}

	activityExecutedCount := 0
	atHandler := func(task *workflowservice.PollActivityTaskQueueResponse) (*commonpb.Payloads, bool, error) {
		s.Equal(id, task.WorkflowExecution.GetWorkflowId())
		s.Equal(activityName, task.ActivityType.GetName())
		// Timing out more than HB time.
		time.Sleep(2 * time.Second) //nolint:forbidigo
		activityExecutedCount++
		return payloads.EncodeString("Activity Result"), false, nil
	}

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueue,
		Identity:            identity,
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: atHandler,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	_, err := poller.PollAndProcessWorkflowTask()
	s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))

	err = poller.PollAndProcessActivityTask(false)
	// Not s.ErrorIs() because error goes through RPC.
	s.IsType(consts.ErrActivityTaskNotFound, err)
	s.Equal(consts.ErrActivityTaskNotFound.Error(), err.Error())

	env.Logger.Info("Waiting for workflow to complete", tag.WorkflowRunID(we.RunId))

	s.False(workflowComplete)
	_, err = poller.PollAndProcessWorkflowTask(testcore.WithDumpHistory)
	s.NoError(err)
	s.True(workflowComplete)
}

func (s *ActivityTestSuite) TestTryActivityCancellationFromWorkflow() {
	env := testcore.NewEnv(s.T())

	id := "functional-activity-cancellation-test"
	wt := "functional-activity-cancellation-test-type"
	tl := "functional-activity-cancellation-test-taskqueue"
	identity := "worker1"
	activityName := "activity_timer"

	workflowType := &commonpb.WorkflowType{Name: wt}

	taskQueue := &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          id,
		WorkflowType:        workflowType,
		TaskQueue:           taskQueue,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)

	env.Logger.Info("StartWorkflowExecution: response", tag.WorkflowRunID(we.GetRunId()))

	activityCounter := int32(0)
	scheduleActivity := true
	requestCancellation := false
	activityScheduledID := int64(0)

	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if scheduleActivity {
			activityCounter++
			buf := new(bytes.Buffer)
			s.NoError(binary.Write(buf, binary.LittleEndian, activityCounter))

			activityScheduledID = task.StartedEventId + 2
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:             convert.Int32ToString(activityCounter),
					ActivityType:           &commonpb.ActivityType{Name: activityName},
					TaskQueue:              &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
					Input:                  payloads.EncodeBytes(buf.Bytes()),
					ScheduleToCloseTimeout: durationpb.New(15 * time.Second),
					ScheduleToStartTimeout: durationpb.New(10 * time.Second),
					StartToCloseTimeout:    durationpb.New(15 * time.Second),
					HeartbeatTimeout:       durationpb.New(0 * time.Second),
				}},
			}}, nil
		}

		if requestCancellation {
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
				Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
					ScheduledEventId: activityScheduledID,
				}},
			}}, nil
		}

		env.Logger.Info("Completing Workflow")

		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
				Result: payloads.EncodeString("Done"),
			}},
		}}, nil
	}

	// Hold the activity after it starts so cancellation targets a running task.
	// Release it only after the cancellation command is recorded, making its next
	// heartbeat deterministically observe CancelRequested.
	activityStartedCh := make(chan *workflowservice.PollActivityTaskQueueResponse, 1)
	continueActivityCh := make(chan struct{})
	type activityPollResult struct {
		err      error
		canceled bool
	}
	activityPollResultCh := make(chan activityPollResult, 1)
	var continueActivityOnce sync.Once
	continueActivity := func() {
		continueActivityOnce.Do(func() {
			close(continueActivityCh)
		})
	}
	defer continueActivity()

	var activityHandlerErr error
	activityCanceled := false
	atHandler := func(task *workflowservice.PollActivityTaskQueueResponse) (*commonpb.Payloads, bool, error) {
		activityStartedCh <- task
		<-continueActivityCh

		for i := range 10 {
			env.Logger.Info("Heartbeating for activity", tag.ActivityID(task.ActivityId), tag.Counter(i))
			response, err := env.FrontendClient().RecordActivityTaskHeartbeat(s.Context(),
				&workflowservice.RecordActivityTaskHeartbeatRequest{
					Namespace: env.Namespace().String(),
					TaskToken: task.TaskToken,
					Details:   payloads.EncodeString("details"),
				})
			if response != nil && response.CancelRequested {
				activityCanceled = true
				return payloads.EncodeString("Activity Cancelled"), true, nil
			}
			if err != nil {
				activityHandlerErr = err
				return nil, false, err
			}
			time.Sleep(10 * time.Millisecond) //nolint:forbidigo
		}
		return payloads.EncodeString("Activity Result"), false, nil
	}

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueue,
		Identity:            identity,
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: atHandler,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	_, err := poller.PollAndProcessWorkflowTask()
	s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))

	go func() {
		pollErr := poller.PollAndProcessActivityTask(false)
		if activityHandlerErr != nil {
			pollErr = errors.Join(pollErr, activityHandlerErr)
		}
		activityPollResultCh <- activityPollResult{err: pollErr, canceled: activityCanceled}
	}()

	var activityTask *workflowservice.PollActivityTaskQueueResponse
	ctx := s.Context()
	select {
	case activityTask = <-activityStartedCh:
	case result := <-activityPollResultCh:
		s.NoError(result.err)
		s.FailNow("activity poll completed before the activity started")
	case <-ctx.Done():
		s.FailNowf("activity poll did not start before the test context ended", "error: %v", ctx.Err())
	}
	s.Equal(id, activityTask.WorkflowExecution.GetWorkflowId())
	s.Equal(activityName, activityTask.ActivityType.GetName())

	_, err = env.FrontendClient().SignalWorkflowExecution(s.Context(), &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: env.Namespace().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: id,
			RunId:      we.RunId,
		},
		SignalName: "my signal",
		Input:      nil,
		Identity:   identity,
	})
	s.NoError(err)

	scheduleActivity = false
	requestCancellation = true
	_, err = poller.PollAndProcessWorkflowTask()
	s.NoError(err)
	continueActivity()

	result := s.Rcv(activityPollResultCh)
	s.NoError(result.err)
	s.True(result.canceled, "Activity was not cancelled.")
	env.Logger.Info("Activity cancelled.", tag.WorkflowRunID(we.RunId))
}

func (s *ActivityTestSuite) TestActivityCancellationNotStarted() {
	env := testcore.NewEnv(s.T())
	id := "functional-activity-notstarted-cancellation-test"
	wt := "functional-activity-notstarted-cancellation-test-type"
	tl := "functional-activity-notstarted-cancellation-test-taskqueue"
	identity := "worker1"
	activityName := "activity_notstarted"

	workflowType := &commonpb.WorkflowType{Name: wt}

	taskQueue := &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          id,
		WorkflowType:        workflowType,
		TaskQueue:           taskQueue,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)

	env.Logger.Info("StartWorkflowExecutionn", tag.WorkflowRunID(we.GetRunId()))

	activityCounter := int32(0)
	scheduleActivity := true
	requestCancellation := false
	activityScheduledID := int64(0)

	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if scheduleActivity {
			activityCounter++
			buf := new(bytes.Buffer)
			s.NoError(binary.Write(buf, binary.LittleEndian, activityCounter))
			env.Logger.Info("Scheduling activity")
			activityScheduledID = task.StartedEventId + 2
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:             convert.Int32ToString(activityCounter),
					ActivityType:           &commonpb.ActivityType{Name: activityName},
					TaskQueue:              &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
					Input:                  payloads.EncodeBytes(buf.Bytes()),
					ScheduleToCloseTimeout: durationpb.New(15 * time.Second),
					ScheduleToStartTimeout: durationpb.New(2 * time.Second),
					StartToCloseTimeout:    durationpb.New(15 * time.Second),
					HeartbeatTimeout:       durationpb.New(0 * time.Second),
				}},
			}}, nil
		}

		if requestCancellation {
			env.Logger.Info("Requesting cancellation")
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
				Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{
					ScheduledEventId: activityScheduledID,
				}},
			}}, nil
		}

		env.Logger.Info("Completing Workflow")
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
				Result: payloads.EncodeString("Done"),
			}},
		}}, nil
	}

	// dummy activity handler
	atHandler := func(task *workflowservice.PollActivityTaskQueueResponse) (*commonpb.Payloads, bool, error) {
		s.Fail("activity should not run")
		return nil, false, nil
	}

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueue,
		Identity:            identity,
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: atHandler,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	_, err := poller.PollAndProcessWorkflowTask()
	s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))

	// Send signal so that worker can send an activity cancel
	signalName := "my signal"
	signalInput := payloads.EncodeString("my signal input")
	_, err = env.FrontendClient().SignalWorkflowExecution(s.Context(), &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: env.Namespace().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: id,
			RunId:      we.RunId,
		},
		SignalName: signalName,
		Input:      signalInput,
		Identity:   identity,
	})
	s.NoError(err)

	// Process signal in workflow and send request cancellation
	scheduleActivity = false
	requestCancellation = true
	_, err = poller.PollAndProcessWorkflowTask(testcore.WithDumpHistory)
	s.NoError(err)

	scheduleActivity = false
	requestCancellation = false
	_, err = poller.PollAndProcessWorkflowTask()
	s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))
}

func (s *ActivityClientTestSuite) TestActivityHeartbeatDetailsDuringRetry() {
	env := testcore.NewEnv(s.T())
	// Latest reported heartbeat on activity should be available throughout workflow execution or until activity succeeds.
	// 1. Start workflow with single activity
	// 2. First invocation of activity sets heartbeat details and times out.
	// 3. Second invocation triggers retriable error.
	// 4. Next invocations succeed.
	// 5. Test should start polling for heartbeat details once first heartbeat was reported.
	// 6. Once workflow completes -- we're done.

	activityTimeout := time.Second

	activityExecutedCount := 0
	heartbeatDetails := 7771 // any value
	heartbeatDetailsPayload, err := payloads.Encode(heartbeatDetails)
	s.NoError(err)
	activityFn := func(ctx context.Context) error {
		var err error
		if activityExecutedCount == 0 {
			activity.RecordHeartbeat(ctx, heartbeatDetails)
			time.Sleep(activityTimeout + time.Second) //nolint:forbidigo
		} else if activityExecutedCount == 1 {
			time.Sleep(activityTimeout / 2)     //nolint:forbidigo
			err = errors.New("retryable-error") //nolint:err113
		}

		if activityExecutedCount > 0 {
			s.True(activity.HasHeartbeatDetails(ctx))
			var details int
			s.NoError(activity.GetHeartbeatDetails(ctx, &details))
			s.Equal(details, heartbeatDetails)
		}

		activityExecutedCount++
		return err
	}

	var err1 error

	activityId := "heartbeat_retry"
	workflowFn := func(ctx workflow.Context) error {
		activityRetryPolicy := &temporal.RetryPolicy{
			InitialInterval:    time.Second * 2,
			BackoffCoefficient: 1,
			MaximumInterval:    time.Second * 2,
			MaximumAttempts:    3,
		}

		ctx1 := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			ActivityID:             activityId,
			ScheduleToStartTimeout: 2 * time.Second,
			StartToCloseTimeout:    2 * time.Second,
			RetryPolicy:            activityRetryPolicy,
		})
		f1 := workflow.ExecuteActivity(ctx1, activityFn)

		err1 = f1.Get(ctx1, nil)

		return nil
	}

	env.SdkWorker().RegisterActivity(activityFn)
	env.SdkWorker().RegisterWorkflow(workflowFn)

	wfId := "functional-test-heartbeat-details-during-retry"
	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:                 wfId,
		TaskQueue:          env.WorkerTaskQueue(),
		WorkflowRunTimeout: 20 * time.Second,
	}
	workflowRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), workflowOptions, workflowFn)
	s.NoError(err)

	s.NotNil(workflowRun)
	s.NotEmpty(workflowRun.GetRunID())

	runId := workflowRun.GetRunID()

	describeWorkflowExecution := func() (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: wfId,
				RunId:      runId,
			},
		})
	}

	//nolint:forbidigo
	time.Sleep(time.Second) // wait for the timeout to trigger

	for dweResult, dweErr := describeWorkflowExecution(); dweResult.GetWorkflowExecutionInfo().GetCloseTime() == nil; dweResult, dweErr = describeWorkflowExecution() {
		s.NoError(dweErr)
		s.NotNil(dweResult.GetWorkflowExecutionInfo())
		s.LessOrEqual(len(dweResult.PendingActivities), 1)

		if dweResult.PendingActivities != nil && len(dweResult.PendingActivities) == 1 {
			details := dweResult.PendingActivities[0].GetHeartbeatDetails()
			s.Equal(heartbeatDetailsPayload, details)
		}

		time.Sleep(time.Millisecond * 100) //nolint:forbidigo
	}

	err = workflowRun.Get(s.Context(), nil)
	s.NoError(err)

	s.NoError(err1)
}

// TestActivityHeartBeat_RecordIdentity verifies that the identity of the worker sending the heartbeat
// is recorded in pending activity info and returned in describe workflow API response. This happens
// only when the worker identity is not sent when a poller picks the task.
func (s *ActivityTestSuite) TestActivityHeartBeat_RecordIdentity() {
	env := testcore.NewEnv(s.T())
	id := "functional-heartbeat-identity-record"
	workerIdentity := "70df788a-b0b2-4113-a0d5-130f13889e35"
	activityName := "activity_timer"

	taskQueue := &taskqueuepb.TaskQueue{Name: "functional-heartbeat-identity-record-taskqueue", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	header := &commonpb.Header{
		Fields: map[string]*commonpb.Payload{"tracing": payload.EncodeString("sample data")},
	}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          id,
		WorkflowType:        &commonpb.WorkflowType{Name: "functional-heartbeat-identity-record-type"},
		TaskQueue:           taskQueue,
		Input:               nil,
		Header:              header,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(60 * time.Second),
		Identity:            workerIdentity,
	}

	we, err := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err)

	workflowComplete := false
	workflowNextCmd := enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK
	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		switch workflowNextCmd { // nolint:exhaustive
		case enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
			workflowNextCmd = enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:             convert.IntToString(rand.Int()),
					ActivityType:           &commonpb.ActivityType{Name: activityName},
					TaskQueue:              taskQueue,
					Input:                  payloads.EncodeString("activity-input"),
					Header:                 header,
					ScheduleToCloseTimeout: durationpb.New(15 * time.Second),
					ScheduleToStartTimeout: durationpb.New(60 * time.Second),
					StartToCloseTimeout:    durationpb.New(15 * time.Second),
					HeartbeatTimeout:       durationpb.New(60 * time.Second),
				}},
			}}, nil
		case enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION:
			workflowComplete = true
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: payloads.EncodeString("Done"),
				}},
			}}, nil
		}
		panic("Unexpected workflow state")
	}

	activityStartedSignal := make(chan bool) // Used by activity channel to signal the start so that the test can verify empty identity.
	heartbeatSignalChan := make(chan bool)   // Activity task sends heartbeat when signaled on this chan. It also signals back on the same chan after sending the heartbeat.
	endActivityTask := make(chan bool)       // Activity task completes when signaled on this chan. This is to force the task to be in pending state.
	atHandler := func(task *workflowservice.PollActivityTaskQueueResponse) (*commonpb.Payloads, bool, error) {
		activityStartedSignal <- true // signal the start of activity task.
		<-heartbeatSignalChan         // wait for signal before sending heartbeat.
		_, err := env.FrontendClient().RecordActivityTaskHeartbeat(s.Context(), &workflowservice.RecordActivityTaskHeartbeatRequest{
			Namespace: env.Namespace().String(),
			TaskToken: task.TaskToken,
			Details:   payloads.EncodeString("details"),
			Identity:  workerIdentity, // explicitly set the worker identity in the heartbeat request
		})
		s.NoError(err)
		heartbeatSignalChan <- true // signal that the heartbeat is sent.

		<-endActivityTask // wait for signal before completing the task
		return payloads.EncodeString("Activity Result"), false, nil
	}

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueue,
		Identity:            "", // Do not send the worker identity.
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: atHandler,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	// execute workflow task so that an activity can be enqueued.
	_, err = poller.PollAndProcessWorkflowTask()
	s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))

	// execute activity task which waits for signal before sending heartbeat.
	go func() {
		err := poller.PollAndProcessActivityTask(false)
		s.True(err == nil || errors.Is(err, testcore.ErrNoTasks))
	}()

	describeWorkflowExecution := func() (*workflowservice.DescribeWorkflowExecutionResponse, error) {
		return env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: id,
				RunId:      we.RunId,
			},
		})
	}
	<-activityStartedSignal // wait for the activity to start

	// Verify that the worker identity is empty.
	descRespBeforeHeartbeat, err := describeWorkflowExecution()
	s.NoError(err)
	s.Empty(descRespBeforeHeartbeat.PendingActivities[0].LastWorkerIdentity)

	heartbeatSignalChan <- true // ask the activity to send a heartbeat.
	<-heartbeatSignalChan       // wait for the heartbeat to be sent (to prevent the test from racing to describe the workflow before the heartbeat is sent)

	// Verify that the worker identity is set now.
	descRespAfterHeartbeat, err := describeWorkflowExecution()
	s.NoError(err)
	s.Equal(workerIdentity, descRespAfterHeartbeat.PendingActivities[0].LastWorkerIdentity)

	// unblock the activity task
	endActivityTask <- true

	// ensure that the workflow is complete.
	_, err = poller.PollAndProcessWorkflowTask(testcore.WithDumpHistory)
	s.NoError(err)
	s.True(workflowComplete)
}

func (s *ActivityTestSuite) TestActivityTaskCompleteForceCompletion() {
	env := testcore.NewEnv(s.T())
	activityInfo := make(chan activity.Info, 1)
	taskQueue := testcore.RandomizeStr(s.T().Name())
	w, wf := s.mockWorkflowWithErrorActivity(activityInfo, env.SdkClient(), taskQueue)
	s.NoError(w.Start())
	defer w.Stop()

	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:        uuid.NewString(),
		TaskQueue: taskQueue,
	}
	run, err := env.SdkClient().ExecuteWorkflow(s.Context(), workflowOptions, wf)
	s.NoError(err)
	ai := <-activityInfo
	s.EventuallyWithT(func(t *assert.CollectT) {
		description, err := env.SdkClient().DescribeWorkflowExecution(s.Context(), run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Len(t, description.PendingActivities, 1)
		require.NotNil(t, description.PendingActivities[0].LastFailure)
		require.Equal(t, "mock error of an activity", description.PendingActivities[0].LastFailure.Message)
	},
		10*time.Second,
		500*time.Millisecond)

	err = env.SdkClient().CompleteActivityByID(s.Context(), env.Namespace().String(), run.GetID(), run.GetRunID(), ai.ActivityID, nil, nil)
	s.NoError(err)

	// Ensure the activity is completed and the workflow is unblcked.
	s.NoError(run.Get(s.Context(), nil))
}

func (s *ActivityTestSuite) TestActivityTaskCompleteRejectCompletion() {
	env := testcore.NewEnv(s.T())
	activityInfo := make(chan activity.Info, 1)
	taskQueue := testcore.RandomizeStr(s.T().Name())
	w, wf := s.mockWorkflowWithErrorActivity(activityInfo, env.SdkClient(), taskQueue)
	s.NoError(w.Start())
	defer w.Stop()

	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:        uuid.NewString(),
		TaskQueue: taskQueue,
	}
	run, err := env.SdkClient().ExecuteWorkflow(s.Context(), workflowOptions, wf)
	s.NoError(err)
	ai := <-activityInfo
	s.EventuallyWithT(func(t *assert.CollectT) {
		description, err := env.SdkClient().DescribeWorkflowExecution(s.Context(), run.GetID(), run.GetRunID())
		require.NoError(t, err)
		require.Len(t, description.PendingActivities, 1)
		require.NotNil(t, description.PendingActivities[0].LastFailure)
		require.Equal(t, "mock error of an activity", description.PendingActivities[0].LastFailure.Message)
	},
		10*time.Second,
		500*time.Millisecond)

	err = env.SdkClient().CompleteActivity(s.Context(), ai.TaskToken, nil, nil)
	var svcErr *serviceerror.NotFound
	s.ErrorAs(err, &svcErr, "invalid activityID or activity already timed out or invoking workflow is completed")
}

func (s *ActivityTestSuite) mockWorkflowWithErrorActivity(activityInfo chan<- activity.Info, sdkClient sdkclient.Client, taskQueue string) (worker.Worker, func(ctx workflow.Context) error) {
	mockErrorActivity := func(ctx context.Context) error {
		ai := activity.GetInfo(ctx)
		activityInfo <- ai
		return errors.New("mock error of an activity") //nolint:err113
	}
	wf := func(ctx workflow.Context) error {
		ao := workflow.ActivityOptions{
			StartToCloseTimeout: 3 * time.Minute,
			RetryPolicy: &temporal.RetryPolicy{
				// Add long initial interval to make sure the next attempt is not scheduled
				// before the test gets a chance to complete the activity via API call.
				InitialInterval: 2 * time.Minute,
			},
		}
		ctx2 := workflow.WithActivityOptions(ctx, ao)
		var mockErrorResult error
		err := workflow.ExecuteActivity(ctx2, mockErrorActivity).Get(ctx2, &mockErrorResult)
		if err != nil {
			return err
		}
		return mockErrorResult
	}

	workflowType := "test"
	w := worker.New(sdkClient, taskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: workflowType})
	w.RegisterActivity(mockErrorActivity)
	return w, wf
}

func (s *ActivityClientTestSuite) TestActivity_AttemptsExceeded() {
	env := testcore.NewEnv(s.T())
	activityFunction := func(ctx context.Context) error {
		return errors.New("non-retryable-error") //nolint:err113
	}

	workflowFn := func(ctx workflow.Context) error {
		err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 10 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				MaximumAttempts: 1,
			},
		}), activityFunction).Get(ctx, nil)
		return err
	}

	env.SdkWorker().RegisterWorkflow(workflowFn)
	env.SdkWorker().RegisterActivity(activityFunction)

	wfID := testcore.RandomizeStr(s.T().Name())
	workflowOptions := sdkclient.StartWorkflowOptions{
		ID:        wfID,
		TaskQueue: env.WorkerTaskQueue(),
	}
	workflowRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), workflowOptions, workflowFn)
	s.NoError(err)

	err = workflowRun.Get(s.Context(), nil)
	var wfExecutionError *temporal.WorkflowExecutionError
	s.ErrorAs(err, &wfExecutionError)
	var activityError *temporal.ActivityError
	s.ErrorAs(wfExecutionError, &activityError)
	s.Equal(enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, activityError.RetryState())
	var applicationErr *temporal.ApplicationError
	s.ErrorAs(activityError, &applicationErr)
	s.Equal("non-retryable-error", applicationErr.Message())

	history := env.GetHistory(string(env.Namespace()), &commonpb.WorkflowExecution{WorkflowId: workflowRun.GetID()})
	s.ContainsHistory(`ActivityTaskFailed`, &historypb.History{Events: history})
}

func (s *ActivityTestSuite) TestEmbeddedActivityTerminalIdentity() {
	for _, testCase := range []struct {
		name   string
		cancel bool
	}{
		{name: "Failure"},
		{name: "Cancellation", cancel: true},
	} {
		s.Run(testCase.name, func(s *ActivityTestSuite) {
			t := s.T()
			env := testcore.NewEnv(t)
			env.OverrideDynamicConfig(dynamicconfig.EnableChasm, true)
			env.OverrideDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true)
			a := newWFADriver(
				t,
				env,
				activityConfig{HandoffOptions: &activitypb.HandoffOptions{}},
			).driveTrace(
				t,
				[]model.Event{
					model.Poll,
					model.Handoff,
				},
			)
			identity := env.Tv().ClientIdentity()
			if testCase.cancel {
				a.driveEvent(t, model.RequestCancel)
				_, err := env.FrontendClient().RespondActivityTaskCanceled(
					s.Context(),
					&workflowservice.RespondActivityTaskCanceledRequest{
						Namespace: env.Namespace().String(),
						TaskToken: a.taskResponse().GetTaskToken(),
						Identity:  identity,
					},
				)
				require.NoError(t, err)
				require.Equal(t, identity, a.terminalEvent().GetActivityTaskCanceledEventAttributes().GetIdentity())
			} else {
				_, err := env.FrontendClient().RespondActivityTaskFailed(
					s.Context(),
					&workflowservice.RespondActivityTaskFailedRequest{
						Namespace: env.Namespace().String(),
						TaskToken: a.taskResponse().GetTaskToken(),
						Identity:  identity,
						Failure: &failurepb.Failure{
							FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
								ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NonRetryable: true},
							},
						},
					},
				)
				require.NoError(t, err)
				require.Equal(t, identity, a.terminalEvent().GetActivityTaskFailedEventAttributes().GetIdentity())
			}
		})
	}
}

func (s *ActivityTestSuite) TestEmbeddedActivityCancellationWithoutActiveTask() {
	for _, testCase := range []struct {
		name                  string
		cancelInScheduleBatch bool
		retryBackoff          bool
	}{
		{name: "BeforePickup"},
		{name: "DuringHandoffRetryBackoff", retryBackoff: true},
		{name: "InScheduleCommandBatch", cancelInScheduleBatch: true},
	} {
		s.Run(testCase.name, func(s *ActivityTestSuite) {
			t := s.T()
			options := []testcore.TestOption{
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
				testcore.WithDynamicConfig(chasmactivity.Enabled, false),
			}
			if testCase.cancelInScheduleBatch {
				options = append(options, testcore.WithHistoryTaskRecorder())
			}
			env := testcore.NewEnv(t, options...)
			const backoff = time.Hour
			cfg := activityConfig{
				StartToClose: 2 * backoff,
				HandoffOptions: &activitypb.HandoffOptions{
					RetryPolicy: &commonpb.RetryPolicy{
						InitialInterval: durationpb.New(backoff),
						MaximumInterval: durationpb.New(backoff),
						MaximumAttempts: 3,
					},
				},
			}
			a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, testCase.cancelInScheduleBatch)
			if testCase.retryBackoff {
				a.driveEvent(t, model.Poll)
				a.driveEvent(t, model.FailRetryably)
				require.Equal(t, backoff, a.pendingActivityInfo(t).GetCurrentRetryInterval().AsDuration())
			}
			if !testCase.cancelInScheduleBatch {
				require.NoError(t, a.rpc(t, model.RequestCancel))
			}

			execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
			history := env.GetHistory(env.Namespace().String(), execution)
			eventsByID := make(map[int64]*historypb.HistoryEvent, len(history))
			var startedEvent, canceledEvent *historypb.HistoryEvent
			for _, event := range history {
				eventsByID[event.GetEventId()] = event
				switch event.GetEventType() {
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
					require.Nil(t, startedEvent, "only the original pickup can appear in history")
					startedEvent = event
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
					require.Nil(t, canceledEvent, "the activity must close exactly once")
					canceledEvent = event
				default:
				}
			}
			scheduled := eventsByID[a.scheduledEventID].GetActivityTaskScheduledEventAttributes()
			require.NotNil(t, scheduled.GetHandoffOptions())
			require.NotNil(t, canceledEvent, "workflow history must record the cancellation")
			canceled := canceledEvent.GetActivityTaskCanceledEventAttributes()
			require.Equal(t, a.scheduledEventID, canceled.GetScheduledEventId())
			cancelRequested := eventsByID[canceled.GetLatestCancelRequestedEventId()]
			cancelRequest := cancelRequested.GetActivityTaskCancelRequestedEventAttributes()
			require.NotNil(t, cancelRequest, "the canceled event must reference its cancel request")
			require.Equal(t, a.scheduledEventID, cancelRequest.GetScheduledEventId())
			require.Less(t, cancelRequested.GetEventId(), canceledEvent.GetEventId())
			workflowTask := eventsByID[cancelRequest.GetWorkflowTaskCompletedEventId()]
			require.Equal(t, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, workflowTask.GetEventType())
			require.Less(t, workflowTask.GetEventId(), cancelRequested.GetEventId())
			if testCase.cancelInScheduleBatch {
				require.Equal(t, scheduled.GetWorkflowTaskCompletedEventId(), cancelRequest.GetWorkflowTaskCompletedEventId())
			}

			if testCase.retryBackoff {
				require.NotNil(t, startedEvent)
				require.Equal(t, startedEvent.GetEventId(), canceled.GetStartedEventId())
				require.Less(t, startedEvent.GetEventId(), canceledEvent.GetEventId())
				started := startedEvent.GetActivityTaskStartedEventAttributes()
				require.Equal(t, a.scheduledEventID, started.GetScheduledEventId())
				require.EqualValues(t, 1, started.GetAttempt())
			} else {
				require.Nil(t, startedEvent)
				require.Zero(t, canceled.GetStartedEventId())
			}

			response, err := env.AdminClient().DescribeMutableState(
				a.testContext(),
				&adminservice.DescribeMutableStateRequest{
					Namespace: env.Namespace().String(),
					Execution: execution,
				},
			)
			require.NoError(t, err)
			state := response.GetDatabaseMutableState()
			require.NotNil(t, state)
			require.NotContains(t, state.GetActivityInfos(), a.scheduledEventID)
			for encodedPath := range state.GetChasmNodes() {
				path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
				require.NoError(t, err)
				require.False(t, len(path) > 1 && path[0] == "Activities", "unexpected activity child %v", path)
			}
			if testCase.cancelInScheduleBatch {
				activityDispatches := env.GetTestCluster().GetHistoryTaskRecorder().MatchTasksForWorkflow(
					tasks.CategoryTransfer,
					env.NamespaceID().String(),
					a.workflowID,
					a.runID,
					func(recorded testcore.RecordedTask) bool {
						switch transfer := recorded.Task.(type) {
						case *tasks.ChasmTask:
							path := transfer.Info.GetPath()
							return len(path) > 1 && path[0] == "Activities"
						case *tasks.ActivityTask:
							return transfer.ScheduledEventID == a.scheduledEventID
						default:
							return false
						}
					},
				)
				require.Empty(t, activityDispatches)
			}
		})
	}
}

// Raw workflow commands exercise the typed handoff API without depending on unreleased SDK options.
func (s *ActivityTestSuite) TestEmbeddedActivityHandoff() {
	type handoffWorkflow struct {
		runID            string
		priority         *commonpb.Priority
		scheduleActivity *commandpb.Command
		pollWorkflow     func() *workflowservice.PollWorkflowTaskQueueResponse
	}
	startWorkflow := func(s *ActivityTestSuite, env *testcore.TestEnv) handoffWorkflow {
		t := s.T()
		t.Helper()
		ctx := s.Context()
		tv := env.Tv()
		client := env.FrontendClient()
		workflowPriority := &commonpb.Priority{
			PriorityKey:    1,
			FairnessKey:    "workflow-fairness",
			FairnessWeight: 2,
		}

		started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace:          env.Namespace().String(),
			WorkflowId:         tv.WorkflowID(),
			WorkflowType:       tv.WorkflowType(),
			TaskQueue:          tv.TaskQueue(),
			RequestId:          tv.RequestID(),
			WorkflowRunTimeout: durationpb.New(5 * time.Minute),
			Priority:           workflowPriority,
		})
		require.NoError(t, err)

		pollWorkflow := func() *workflowservice.PollWorkflowTaskQueueResponse {
			t.Helper()
			task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: env.Namespace().String(),
				TaskQueue: tv.TaskQueue(),
				Identity:  tv.WorkerIdentity(),
			})
			require.NoError(t, err)
			require.NotEmpty(t, task.GetTaskToken())
			return task
		}

		handoffOptions := &activitypb.HandoffOptions{
			StartToHandoffTimeout: durationpb.New(time.Minute),
			HandoffToCloseTimeout: durationpb.New(time.Minute),
		}

		input := payloads.EncodeString("activity input")
		header := &commonpb.Header{
			Fields: map[string]*commonpb.Payload{
				"trace-context": payload.EncodeString("activity trace context"),
			},
		}
		activityPriority := &commonpb.Priority{PriorityKey: 4}

		scheduleCommand := &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:          tv.ActivityID(),
					ActivityType:        tv.ActivityType(),
					TaskQueue:           tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(time.Minute),
					Input:               input,
					Header:              header,
					Priority:            activityPriority,
					HandoffOptions:      handoffOptions,
				},
			},
		}
		return handoffWorkflow{
			runID:            started.GetRunId(),
			priority:         workflowPriority,
			scheduleActivity: scheduleCommand,
			pollWorkflow:     pollWorkflow,
		}
	}

	finishWorkflow := func(
		s *ActivityTestSuite,
		env *testcore.TestEnv,
		runID string,
		task *workflowservice.PollWorkflowTaskQueueResponse,
		result *commonpb.Payloads,
		attempt int32,
		startedIdentity string,
	) {
		t := s.T()
		t.Helper()
		ctx := s.Context()
		tv := env.Tv()
		client := env.FrontendClient()

		var completed []*historypb.ActivityTaskCompletedEventAttributes
		var pickups []*historypb.ActivityTaskStartedEventAttributes
		var scheduledEventID int64
		var startedEventID int64
		for _, event := range task.GetHistory().GetEvents() {
			if event.GetActivityTaskScheduledEventAttributes().GetActivityId() == tv.ActivityID() {
				scheduledEventID = event.GetEventId()
			}

			if attributes := event.GetActivityTaskStartedEventAttributes(); attributes != nil && attributes.GetScheduledEventId() == scheduledEventID {
				pickups = append(pickups, attributes)
				startedEventID = event.GetEventId()
			}

			if attributes := event.GetActivityTaskCompletedEventAttributes(); attributes != nil && attributes.GetScheduledEventId() == scheduledEventID {
				completed = append(completed, attributes)
			}
		}

		require.Len(t, completed, 1)
		require.Equal(t, tv.ClientIdentity(), completed[0].GetIdentity())
		protorequire.ProtoEqual(t, result, completed[0].GetResult())
		require.Len(t, pickups, 1)
		require.Equal(t, startedEventID, completed[0].GetStartedEventId())

		require.Equal(t, attempt, pickups[0].GetAttempt())
		require.Equal(t, startedIdentity, pickups[0].GetIdentity())

		_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			TaskToken: task.GetTaskToken(),
			Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: result},
				},
			}},
		})
		require.NoError(t, err)

		var output string
		require.NoError(t, env.SdkClient().GetWorkflow(ctx, tv.WorkflowID(), runID).Get(ctx, &output))
		require.Equal(t, "done", output)
	}

	for _, testCase := range []struct {
		name               string
		completeByID       bool
		retryBeforeHandoff bool
		retryAfterHandoff  bool
		withoutOptions     bool

		failCommandBatch         bool
		bufferCompletion         bool
		enableAfterWorkflowStart bool
		persistedChasmRoot       bool
		restorePriority          bool
	}{
		{name: "CompleteWithTaskToken"},
		{name: "RestoredPriorityOnDispatch", restorePriority: true},
		{name: "EnableAfterWorkflowStartWithoutChasmRoot", enableAfterWorkflowStart: true},
		{
			name:                     "EnableAfterWorkflowStartWithChasmRoot",
			enableAfterWorkflowStart: true,
			persistedChasmRoot:       true,
		},
		{name: "ReportingOnlyWithoutOptions", withoutOptions: true},
		{name: "CompleteByID", completeByID: true},
		{name: "HandoffRetry", retryBeforeHandoff: true},
		{name: "ActivityRetryAfterHandoff", retryAfterHandoff: true},

		{name: "FailedCommandBatchDoesNotRetainChild", failCommandBatch: true},
		{name: "CompletionBufferedDuringWorkflowTask", bufferCompletion: true},
	} {
		s.Run(testCase.name, func(s *ActivityTestSuite) {
			t := s.T()
			env := testcore.NewEnv(t)
			env.OverrideDynamicConfig(dynamicconfig.EnableChasm, true)
			env.OverrideDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, !testCase.enableAfterWorkflowStart)

			if testCase.enableAfterWorkflowStart {
				env.OverrideDynamicConfig(dynamicconfig.EnableCHASMWorkflowRootOnStart, testCase.persistedChasmRoot)
			}

			env.OverrideDynamicConfig(chasmactivity.Enabled, false)
			ctx := s.Context()
			tv := env.Tv()
			client := env.FrontendClient()
			wf := startWorkflow(s, env)

			reloadWorkflow := func() *adminservice.DescribeMutableStateResponse {
				t.Helper()
				// DescribeMutableState clears the workflow cache and loads its persisted state.
				response, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
					Namespace: env.Namespace().String(),
					Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID},
				})
				require.NoError(t, err)
				return response
			}

			scheduleCommand := wf.scheduleActivity
			activityAttributes := scheduleCommand.GetScheduleActivityTaskCommandAttributes()
			if testCase.withoutOptions {
				activityAttributes.HandoffOptions = nil
			}

			task := wf.pollWorkflow()
			var originalActivityTask *workflowservice.PollActivityTaskQueueResponse
			if testCase.enableAfterWorkflowStart {
				// Leave an ordinary activity running before enabling handoff on this workflow.
				ordinary := common.CloneProto(scheduleCommand)
				attributes := ordinary.GetScheduleActivityTaskCommandAttributes()
				attributes.ActivityId = tv.ActivityID() + "-ordinary"
				attributes.HandoffOptions = nil
				_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: task.GetTaskToken(),
					Commands:  []*commandpb.Command{ordinary},
				})
				require.NoError(t, err)

				originalActivityTask, err = client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace().String(),
					TaskQueue: tv.TaskQueue(),
					Identity:  tv.WorkerIdentity(),
				})
				require.NoError(t, err)
				require.NotEmpty(t, originalActivityTask.GetTaskToken())
				require.Nil(t, originalActivityTask.GetHandoffOptions())

				persisted := reloadWorkflow().GetDatabaseMutableState()
				_, rootPresent := persisted.GetChasmNodes()[""]
				require.Equal(t, testCase.persistedChasmRoot, rootPresent)

				env.OverrideDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true)
				_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
					Namespace:         env.Namespace().String(),
					WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID},
					SignalName:        "schedule-handoff-activity",
				})
				require.NoError(t, err)
				task = wf.pollWorkflow()
			}

			if testCase.failCommandBatch {
				_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: task.GetTaskToken(),
					Commands: []*commandpb.Command{
						scheduleCommand,
						scheduleCommand,
					},
				})
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))

				description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
					Namespace: env.Namespace().String(),
					Execution: &commonpb.WorkflowExecution{
						WorkflowId: tv.WorkflowID(),
						RunId:      wf.runID,
					},
				})
				require.NoError(t, err)
				require.Empty(t, description.GetPendingActivities())

				task = wf.pollWorkflow()
			}

			_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace().String(),
				TaskToken: task.GetTaskToken(),
				Identity:  tv.WorkerIdentity(),
				Commands:  []*commandpb.Command{scheduleCommand},
			})
			require.NoError(t, err)

			if originalActivityTask != nil {
				// The existing activity supports reporting, but keeps its original execution policy and token.
				_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: env.Namespace().String(),
					TaskToken: originalActivityTask.GetTaskToken(),
				})
				require.NoError(t, err)

				description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
					Namespace: env.Namespace().String(),
					Execution: &commonpb.WorkflowExecution{
						WorkflowId: tv.WorkflowID(),
						RunId:      wf.runID,
					},
				})
				require.NoError(t, err)
				require.Len(t, description.GetPendingActivities(), 2)
				var originalInfo *workflowpb.PendingActivityInfo
				for _, info := range description.GetPendingActivities() {
					if info.GetActivityId() == originalActivityTask.GetActivityId() {
						originalInfo = info
						break
					}
				}
				require.NotNil(t, originalInfo)
				require.Nil(t, originalInfo.GetActivityOptions().GetHandoffOptions())
				require.Zero(t, originalInfo.GetHandoffAttempt())
				require.Equal(t, originalActivityTask.GetAttempt(), originalInfo.GetAttempt())
				require.True(t, originalInfo.GetHandedOff())

				_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: originalActivityTask.GetTaskToken(),
					Result:    payloads.EncodeString("ordinary result"),
				})
				require.NoError(t, err)
			}

			if testCase.restorePriority {
				updated, err := client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
					Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: wf.runID, ActivityId: tv.ActivityID(),
					ActivityOptions: &activitypb.ActivityOptions{Priority: &commonpb.Priority{PriorityKey: 2}, HandoffOptions: &activitypb.HandoffOptions{StartToHandoffTimeout: durationpb.New(30 * time.Second)}},
					UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"priority", "handoff_options"}}, RequestId: "change-options-before-pickup",
				})
				require.NoError(t, err)
				require.EqualValues(t, 2, updated.GetActivityOptions().GetPriority().GetPriorityKey())
				require.Equal(t, 30*time.Second, updated.GetActivityOptions().GetHandoffOptions().GetStartToHandoffTimeout().AsDuration())
				restored, err := client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
					Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: wf.runID, ActivityId: tv.ActivityID(),
					RestoreOriginal: true, RequestId: "restore-options-before-pickup",
				})
				require.NoError(t, err)
				protorequire.ProtoEqual(t, activityAttributes.GetPriority(), restored.GetActivityOptions().GetPriority())
				protorequire.ProtoEqual(t, activityAttributes.GetHandoffOptions().GetStartToHandoffTimeout(), restored.GetActivityOptions().GetHandoffOptions().GetStartToHandoffTimeout())
				protorequire.ProtoEqual(t, activityAttributes.GetHandoffOptions().GetHandoffToCloseTimeout(), restored.GetActivityOptions().GetHandoffOptions().GetHandoffToCloseTimeout())
				description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
					Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID},
				})
				require.NoError(t, err)
				require.Len(t, description.GetPendingActivities(), 1)
				options := description.GetPendingActivities()[0].GetActivityOptions()
				protorequire.ProtoEqual(t, restored.GetActivityOptions().GetPriority(), options.GetPriority())
				protorequire.ProtoEqual(t, restored.GetActivityOptions().GetHandoffOptions(), options.GetHandoffOptions())
			}

			// Legacy and CHASM-backed activities must preserve the same task fields, including on retries.
			assertActivityTask := func(task *workflowservice.PollActivityTaskQueueResponse) {
				t.Helper()
				require.Equal(t, tv.ActivityID(), task.GetActivityId())
				require.Empty(t, task.GetActivityRunId())
				require.Equal(t, env.Namespace().String(), task.GetWorkflowNamespace())
				protorequire.ProtoEqual(t, tv.ActivityType(), task.GetActivityType())
				protorequire.ProtoEqual(t, tv.WorkflowType(), task.GetWorkflowType())
				protorequire.ProtoEqual(t, &commonpb.WorkflowExecution{
					WorkflowId: tv.WorkflowID(),
					RunId:      wf.runID,
				}, task.GetWorkflowExecution())
				protorequire.ProtoEqual(t, activityAttributes.GetInput(), task.GetInput())
				protorequire.ProtoEqual(t, activityAttributes.GetHeader(), task.GetHeader())
				protorequire.ProtoEqual(t, &commonpb.Priority{
					PriorityKey:    activityAttributes.GetPriority().GetPriorityKey(),
					FairnessKey:    wf.priority.GetFairnessKey(),
					FairnessWeight: wf.priority.GetFairnessWeight(),
				}, task.GetPriority())
			}

			activityTask, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(),
				TaskQueue: tv.TaskQueue(),
				Identity:  tv.WorkerIdentity(),
			})
			require.NoError(t, err)
			require.NotEmpty(t, activityTask.GetTaskToken())
			assertActivityTask(activityTask)
			require.EqualValues(t, 1, activityTask.GetAttempt())

			if testCase.withoutOptions {
				require.Zero(t, activityTask.GetHandoffAttempt())
				require.Nil(t, activityTask.GetHandoffOptions())
			} else {
				require.EqualValues(t, 1, activityTask.GetHandoffAttempt())
				require.NotNil(t, activityTask.GetHandoffOptions())
			}

			retryTask := func(afterHandoff bool) {
				t.Helper()
				staleToken := activityTask.GetTaskToken()
				_, err := client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: staleToken,
					Failure: &failurepb.Failure{
						Message:     "retry",
						FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retry"}},
					},
				})
				require.NoError(t, err)

				activityTask, err = client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace().String(),
					TaskQueue: tv.TaskQueue(),
					Identity:  tv.WorkerIdentity(),
				})
				require.NoError(t, err)
				assertActivityTask(activityTask)

				if afterHandoff {
					require.EqualValues(t, 2, activityTask.GetAttempt())
					require.EqualValues(t, 1, activityTask.GetHandoffAttempt())
				} else {
					require.EqualValues(t, 1, activityTask.GetAttempt())
					require.EqualValues(t, 2, activityTask.GetHandoffAttempt())
				}

				_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: env.Namespace().String(),
					TaskToken: staleToken,
				})
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			}

			if testCase.retryBeforeHandoff {
				retryTask(false)
			}

			_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
				Namespace: env.Namespace().String(),
				TaskToken: activityTask.GetTaskToken(),
			})
			require.NoError(t, err)

			if testCase.enableAfterWorkflowStart {
				// Restore the new activity from persistence after it has accepted handoff.
				reloadWorkflow()
			}

			describe, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(),
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: tv.WorkflowID(),
					RunId:      wf.runID,
				},
			})
			require.NoError(t, err)
			require.Len(t, describe.GetPendingActivities(), 1)
			pending := describe.GetPendingActivities()[0]
			require.True(t, pending.GetHandedOff())
			require.NotNil(t, pending.GetHandoffTime())
			require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_HANDED_OFF, pending.GetState())

			if testCase.retryAfterHandoff {
				retryTask(true)
				_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: env.Namespace().String(),
					TaskToken: activityTask.GetTaskToken(),
				})
				require.NoError(t, err)
			}

			var pendingWorkflowTask *workflowservice.PollWorkflowTaskQueueResponse
			if testCase.bufferCompletion {
				_, err := client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
					Namespace: env.Namespace().String(),
					WorkflowExecution: &commonpb.WorkflowExecution{
						WorkflowId: tv.WorkflowID(),
						RunId:      wf.runID,
					},
					SignalName: "hold-workflow-task",
				})
				require.NoError(t, err)

				pendingWorkflowTask = wf.pollWorkflow()
			}

			result := payloads.EncodeString("done")

			if testCase.completeByID {
				_, err = client.RespondActivityTaskCompletedById(ctx, &workflowservice.RespondActivityTaskCompletedByIdRequest{
					Namespace:  env.Namespace().String(),
					WorkflowId: tv.WorkflowID(),
					RunId:      wf.runID,
					ActivityId: tv.ActivityID(),
					Result:     result,
					Identity:   tv.ClientIdentity(),
				})
			} else {
				_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: activityTask.GetTaskToken(),
					Result:    result,
					Identity:  tv.ClientIdentity(),
				})
			}
			require.NoError(t, err)

			if pendingWorkflowTask != nil {
				_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: pendingWorkflowTask.GetTaskToken(),
				})
				require.NoError(t, err)
			}

			task = wf.pollWorkflow()
			// Every terminal path must close the child and revoke its worker token.
			_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
				Namespace: env.Namespace().String(),
				TaskToken: activityTask.GetTaskToken(),
			})
			require.ErrorAs(t, err, new(*serviceerror.NotFound))

			finishWorkflow(s, env, wf.runID, task, result, activityTask.GetAttempt(), tv.WorkerIdentity())
		})
	}

	s.Run("RepeatedHandoffPreservesWorkflowState", func(s *ActivityTestSuite) {
		for _, testCase := range []struct {
			name           string
			withoutOptions bool
		}{
			{name: "WithHandoffOptions"},
			{name: "WithoutHandoffOptions", withoutOptions: true},
		} {
			s.Run(testCase.name, func(s *ActivityTestSuite) {
				t := s.T()
				env := testcore.NewEnv(t,
					testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
					testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
					testcore.WithDynamicConfig(chasmactivity.Enabled, false),
				)
				ctx := s.Context()
				tv := env.Tv()
				client := env.FrontendClient()
				wf := startWorkflow(s, env)
				if testCase.withoutOptions {
					wf.scheduleActivity.GetScheduleActivityTaskCommandAttributes().HandoffOptions = nil
				}

				task := wf.pollWorkflow()
				_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: task.GetTaskToken(),
					Identity:  tv.WorkerIdentity(),
					Commands:  []*commandpb.Command{wf.scheduleActivity},
				})
				require.NoError(t, err)

				activityTask, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace().String(),
					TaskQueue: tv.TaskQueue(),
					Identity:  tv.WorkerIdentity(),
				})
				require.NoError(t, err)
				require.NotEmpty(t, activityTask.GetTaskToken())

				capture := env.StartNamespaceMetricCapture()
				execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID}
				history := &historypb.History{Events: env.GetHistory(env.Namespace().String(), execution)}
				handoff := &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: env.Namespace().String(),
					TaskToken: activityTask.GetTaskToken(),
				}

				// Neither the first handoff nor its duplicate may add history or wake the workflow.
				for range 2 {
					_, err := client.RespondActivityTaskHandoff(ctx, handoff)
					require.NoError(t, err)

					response, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(),
						Execution: execution,
					})
					require.NoError(t, err)
					require.Nil(t, response.GetPendingWorkflowTask())
					protorequire.ProtoEqual(
						t,
						history,
						&historypb.History{Events: env.GetHistory(env.Namespace().String(), execution)},
					)

					recordings := capture.Metric(metrics.ActivityHandoff.Name())
					require.Len(t, recordings, 1)
					require.EqualValues(t, 1, recordings[0].Value)
				}

				result := payloads.EncodeString("done")
				_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
					Namespace: env.Namespace().String(),
					TaskToken: activityTask.GetTaskToken(),
					Result:    result,
					Identity:  tv.ClientIdentity(),
				})
				require.NoError(t, err)

				finishWorkflow(
					s,
					env,
					wf.runID,
					wf.pollWorkflow(),
					result,
					activityTask.GetAttempt(),
					tv.WorkerIdentity(),
				)
			})
		}
	})

	s.Run("RejectMutableStateStart", func(s *ActivityTestSuite) {
		t := s.T()
		env := testcore.NewEnv(t,
			testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
			testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
			testcore.WithDynamicConfig(chasmactivity.Enabled, false),
		)
		ctx := s.Context()
		tv := env.Tv()
		client := env.FrontendClient()
		wf := startWorkflow(s, env)
		task := wf.pollWorkflow()

		_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			TaskToken: task.GetTaskToken(),
			Identity:  tv.WorkerIdentity(),
			Commands:  []*commandpb.Command{wf.scheduleActivity},
		})
		require.NoError(t, err)

		execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID}
		before, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: execution,
		})
		require.NoError(t, err)
		require.Len(t, before.GetPendingActivities(), 1)
		require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, before.GetPendingActivities()[0].GetState())

		history := env.GetHistory(env.Namespace().String(), execution)
		require.NotEmpty(t, history)
		scheduled := history[len(history)-1]
		require.Equal(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, scheduled.GetEventType())

		// Omitting the component reference must not let the mutable-state path start the activity.
		_, err = env.GetTestCluster().HistoryClient().RecordActivityTaskStarted(ctx, &historyservice.RecordActivityTaskStartedRequest{
			NamespaceId:       env.NamespaceID().String(),
			WorkflowExecution: execution,
			ScheduledEventId:  scheduled.GetEventId(),
			RequestId:         tv.RequestID(),
			PollRequest: &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(),
				TaskQueue: tv.TaskQueue(),
				Identity:  tv.WorkerIdentity(),
			},
		})
		require.ErrorAs(t, err, new(*serviceerrors.ObsoleteMatchingTask))

		after, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: execution,
		})
		require.NoError(t, err)
		require.Len(t, after.GetPendingActivities(), 1)
		protorequire.ProtoEqual(t, before.GetPendingActivities()[0], after.GetPendingActivities()[0])
		protorequire.ProtoEqual(t,
			&historypb.History{Events: history},
			&historypb.History{Events: env.GetHistory(env.Namespace().String(), execution)},
		)

		// The rejected start must leave the CHASM task available for normal pickup and completion.
		activityTask, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: tv.TaskQueue(),
			Identity:  tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		require.NotEmpty(t, activityTask.GetTaskToken())
		require.EqualValues(t, 1, activityTask.GetAttempt())
		require.NotNil(t, activityTask.GetHandoffOptions())

		_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
			Namespace: env.Namespace().String(),
			TaskToken: activityTask.GetTaskToken(),
		})
		require.NoError(t, err)

		result := payloads.EncodeString("done")
		_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			TaskToken: activityTask.GetTaskToken(),
			Result:    result,
			Identity:  tv.ClientIdentity(),
		})
		require.NoError(t, err)

		finishWorkflow(
			s,
			env,
			wf.runID,
			wf.pollWorkflow(),
			result,
			activityTask.GetAttempt(),
			tv.WorkerIdentity(),
		)
	})

	s.Run("CompleteWorkflowInScheduleBatch", func(s *ActivityTestSuite) {
		t := s.T()
		env := testcore.NewEnv(t,
			testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
			testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
			testcore.WithDynamicConfig(chasmactivity.Enabled, false),
			testcore.WithHistoryTaskRecorder(),
		)
		ctx := s.Context()
		tv := env.Tv()
		client := env.FrontendClient()
		wf := startWorkflow(s, env)
		task := wf.pollWorkflow()

		_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			TaskToken: task.GetTaskToken(),
			Identity:  tv.WorkerIdentity(),
			Commands: []*commandpb.Command{
				wf.scheduleActivity,
				{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
					},
				},
			},
		})
		require.NoError(t, err)

		execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID}
		history := env.GetHistory(env.Namespace().String(), execution)
		require.GreaterOrEqual(t, len(history), 3)
		workflowTaskCompleted := history[len(history)-3]
		require.Equal(t, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, workflowTaskCompleted.GetEventType())
		scheduled := history[len(history)-2].GetActivityTaskScheduledEventAttributes()
		require.NotNil(t, scheduled.GetHandoffOptions(), "the embedded activity must be scheduled before workflow completion")
		completed := history[len(history)-1].GetWorkflowExecutionCompletedEventAttributes()
		require.NotNil(t, completed)
		require.Equal(t, workflowTaskCompleted.GetEventId(), scheduled.GetWorkflowTaskCompletedEventId())
		require.Equal(t, workflowTaskCompleted.GetEventId(), completed.GetWorkflowTaskCompletedEventId())

		dispatches := env.GetTestCluster().GetHistoryTaskRecorder().MatchTasksForWorkflow(
			tasks.CategoryTransfer,
			env.NamespaceID().String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
			func(recorded testcore.RecordedTask) bool {
				switch transfer := recorded.Task.(type) {
				case *tasks.ChasmTask:
					path := transfer.Info.GetPath()
					return len(path) > 1 && path[0] == "Activities"
				case *tasks.ActivityTask:
					return true
				default:
					return false
				}
			},
		)
		require.Empty(t, dispatches, "the closing command batch must not persist activity dispatches")
	})

	s.Run("ForceCompleteByIDBeforePickup", func(s *ActivityTestSuite) {
		t := s.T()
		env := testcore.NewEnv(t,
			testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
			testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
			testcore.WithDynamicConfig(chasmactivity.Enabled, false),
		)
		ctx := s.Context()
		tv := env.Tv()
		client := env.FrontendClient()
		wf := startWorkflow(s, env)
		task := wf.pollWorkflow()

		_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			TaskToken: task.GetTaskToken(),
			Identity:  tv.WorkerIdentity(),
			Commands:  []*commandpb.Command{wf.scheduleActivity},
		})
		require.NoError(t, err)

		env.OverrideDynamicConfig(dynamicconfig.MatchingLongPollExpirationInterval, []dynamicconfig.ConstrainedValue{{
			Constraints: dynamicconfig.Constraints{
				Namespace:     env.Namespace().String(),
				TaskQueueName: tv.TaskQueue().GetName(),
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			},
			Value: time.Second,
		}})

		taskQueueBacklog := func(t *await.T) int64 {
			response, err := client.DescribeTaskQueue(t.Context(), &workflowservice.DescribeTaskQueueRequest{
				Namespace:     env.Namespace().String(),
				TaskQueue:     tv.TaskQueue(),
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
				ReportStats:   true,
			})
			require.NoError(t, err)
			return response.GetStats().GetApproximateBacklogCount()
		}
		await.Require(ctx, t, func(t *await.T) {
			require.Positive(t, taskQueueBacklog(t), "the activity must reach Matching before force-completion")
		}, activityDriverTimeout, activityDriverPollInterval)

		result := payloads.EncodeString("done")
		_, err = client.RespondActivityTaskCompletedById(ctx, &workflowservice.RespondActivityTaskCompletedByIdRequest{
			Namespace:  env.Namespace().String(),
			WorkflowId: tv.WorkflowID(),
			RunId:      wf.runID,
			ActivityId: tv.ActivityID(),
			Result:     result,
			Identity:   tv.ClientIdentity(),
		})
		require.NoError(t, err)

		response, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: env.Namespace().String(),
			TaskQueue: tv.TaskQueue(),
			Identity:  tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		require.Empty(t, response.GetTaskToken(), "poll must not return the force-completed activity")
		await.Require(ctx, t, func(t *await.T) {
			require.Zero(t, taskQueueBacklog(t), "Matching must discard the force-completed activity")
		}, activityDriverTimeout, activityDriverPollInterval)

		finishWorkflow(s, env, wf.runID, wf.pollWorkflow(), result, 1, "")
	})

	s.Run("ScheduleToCloseBeforeRetryPickup", func(s *ActivityTestSuite) {
		t := s.T()
		env := testcore.NewEnv(t,
			testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
			testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
		)
		cfg := activityConfig{
			ScheduleToClose: 5 * activityShortTimeout,
			RetryInterval:   activityShortDispatchDelay,
			MaxAttempts:     2,
			HandoffOptions:  &activitypb.HandoffOptions{},
		}
		a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll, model.Handoff, model.FailRetryably})

		// Observe the retry in Matching without picking it up.
		await.Require(s.Context(), t, func(t *await.T) {
			response, err := env.FrontendClient().DescribeTaskQueue(t.Context(), &workflowservice.DescribeTaskQueueRequest{
				Namespace:     env.Namespace().String(),
				TaskQueue:     &taskqueuepb.TaskQueue{Name: a.taskQueue},
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
				ReportStats:   true,
			})
			require.NoError(t, err)
			require.Positive(t, response.GetStats().GetApproximateBacklogCount(), "the retry must reach Matching")
		}, activityDriverTimeout, activityDriverPollInterval)

		a.driveEvent(t, model.ScheduleToCloseElapses)
		timedOut := a.terminalEvent().GetActivityTaskTimedOutEventAttributes()
		require.Zero(t, timedOut.GetStartedEventId(), "the timeout must not reference a start for an unpicked retry")

		execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
		history := env.GetHistory(env.Namespace().String(), execution)
		require.False(t, slices.ContainsFunc(history, func(event *historypb.HistoryEvent) bool {
			started := event.GetActivityTaskStartedEventAttributes()
			return started.GetScheduledEventId() == a.scheduledEventID && started.GetAttempt() == 2
		}), "history must not record a start for the unpicked retry")
	})
}

func TestWorkflowUnpausePreservesActivityResetJitter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		handoff *activitypb.HandoffOptions
	}{
		{name: "MutableState"},
		{name: "CHASM", handoff: &activitypb.HandoffOptions{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
			a := newWFADriver(t, env, activityConfig{MaxAttempts: 3, HandoffOptions: tc.handoff}).driveTrace(t, nil)
			client := env.FrontendClient()
			_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: uuid.NewString(),
			})
			require.NoError(t, err)

			loadDispatchTime := func() time.Time {
				t.Helper()
				state, err := env.AdminClient().DescribeMutableState(a.testContext(), &adminservice.DescribeMutableStateRequest{
					Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
				})
				require.NoError(t, err)
				if tc.handoff == nil {
					for _, info := range state.GetDatabaseMutableState().GetActivityInfos() {
						if info.GetActivityId() == a.activityID {
							require.NotNil(t, info.GetScheduledTime())
							return info.GetScheduledTime().AsTime()
						}
					}
					t.Fatal("Mutable State Workflow Activity record not found")
					return time.Time{}
				}
				var attempt *activitystatepb.ActivityAttemptState
				for path, node := range state.GetDatabaseMutableState().GetChasmNodes() {
					if strings.HasPrefix(path, "Activities$") && strings.HasSuffix(path, "$LastAttempt") {
						require.Nil(t, attempt, "expected exactly one Workflow Activity attempt")
						attempt = &activitystatepb.ActivityAttemptState{}
						require.NoError(t, serialization.Decode(node.GetData(), attempt))
					}
				}
				require.NotNil(t, attempt, "CHASM Workflow Activity attempt must be persisted")
				require.NotNil(t, attempt.GetDispatchTime())
				return attempt.GetDispatchTime().AsTime()
			}

			// Jitter is random. Retry reset if necessary to obtain a dispatch time that is
			// comfortably beyond the bounded poll below.
			var dispatchTime time.Time
			for i := 0; i < 10; i++ {
				_, err = client.ResetActivityExecution(a.testContext(), &workflowservice.ResetActivityExecutionRequest{
					Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, ActivityId: a.activityID,
					RequestId: uuid.NewString(), Jitter: durationpb.New(24 * time.Hour),
				})
				require.NoError(t, err)
				dispatchTime = loadDispatchTime()
				if time.Until(dispatchTime) > time.Minute {
					break
				}
			}
			require.Greater(t, time.Until(dispatchTime), time.Minute, "Activity reset must select a future dispatch time")
			description, err := env.SdkClient().DescribeWorkflowExecution(a.testContext(), a.workflowID, a.runID)
			require.NoError(t, err)
			require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED, description.GetWorkflowExecutionInfo().GetStatus())
			require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, a.pendingActivityInfo(t).GetState())

			_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: uuid.NewString(),
			})
			require.NoError(t, err)
			require.Equal(t, dispatchTime, loadDispatchTime(), "Workflow unpause must retain the Activity reset dispatch time")
			pollCtx, cancel := context.WithTimeout(a.testContext(), 10*time.Second)
			defer cancel()
			task, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue}, Identity: "activity-reset-jitter-test",
			})
			if err != nil {
				require.Equal(t, codes.DeadlineExceeded, status.Code(err))
				return
			}
			require.Empty(t, task.GetTaskToken(), "Worker must not pick up Workflow Activity before its reset dispatch time")
		})
	}
}
