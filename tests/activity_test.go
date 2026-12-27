package tests

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand"
	"slices"
	"strconv"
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
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/convert"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	persistenceclient "go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/primitives"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/consts"
	historytasks "go.temporal.io/server/service/history/tasks"
	servertemporal "go.temporal.io/server/temporal"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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

	const expectedActivityAttempts = 3 // activity should be executed 3 times
	var activityCompleted atomic.Int32
	var wg sync.WaitGroup
	wg.Add(1)
	releaseActivityWait := sync.OnceFunc(wg.Done)
	defer releaseActivityWait() // Release the waiter if the expected activity never finishes.

	// we need schedule_to_close timeout to fire when 3rd retry is running
	// with 2 sec run time and 1 sec between retries 3rd retry will start around 2+1+2+1=6 sec
	// with 2 sec run time it will finish at 8 sec
	// schedule to close is set to 7 sec. This way schedule to close timeout should fire.
	activityFunction := func() (string, error) {
		activityErr := errors.New("bad-luck-please-retry") //nolint:err113
		time.Sleep(2 * time.Second)                        //nolint:forbidigo
		if activityCompleted.Add(1) == expectedActivityAttempts {
			activityFinishedAt = time.Now().UTC()
			releaseActivityWait()
		}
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
	s.Join(&wg) // Wait for activity to finish
	s.Equal(int32(expectedActivityAttempts), activityCompleted.Load())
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
	events := env.RequireHistory(s, &commonpb.WorkflowExecution{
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
			s.PrintHistoryEvents(env.RequireHistory(s, &commonpb.WorkflowExecution{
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
	s.Rcv(activityStartedSignal) // wait for the activity to start

	// Verify that the worker identity is empty.
	descRespBeforeHeartbeat, err := describeWorkflowExecution()
	s.NoError(err)
	s.Empty(descRespBeforeHeartbeat.PendingActivities[0].LastWorkerIdentity)

	s.Snd(heartbeatSignalChan, true) // ask the activity to send a heartbeat.
	s.Rcv(heartbeatSignalChan)       // wait for the heartbeat to be sent (to prevent the test from racing to describe the workflow before the heartbeat is sent)

	// Verify that the worker identity is set now.
	descRespAfterHeartbeat, err := describeWorkflowExecution()
	s.NoError(err)
	s.Equal(workerIdentity, descRespAfterHeartbeat.PendingActivities[0].LastWorkerIdentity)

	// unblock the activity task
	s.Snd(endActivityTask, true)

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
	ai := s.Rcv(activityInfo)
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
	ai := s.Rcv(activityInfo)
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

	history := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: workflowRun.GetID()})
	s.ContainsHistory(`ActivityTaskFailed`, &historypb.History{Events: history})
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

func (s *ActivityTestSuite) TestHandoffActivityRejectsTimeSkipping() {
	s.Run("enable with pending activity", func(s *ActivityTestSuite) {
		t := s.T()
		env := newActivityParityEnv(t)
		env.OverrideDynamicConfig(dynamicconfig.WorkflowTimeSkippingEnabled, true)
		cfg := activityConfig{MaxAttempts: 2, HandoffOptions: &activitypb.HandoffOptions{}}
		a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err := env.FrontendClient().UpdateWorkflowExecutionOptions(ctx, &workflowservice.UpdateWorkflowExecutionOptionsRequest{
			Namespace: env.Namespace().String(), WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
			WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true}},
			UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"time_skipping_config"}},
		})
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
		require.ErrorContains(t, err, "time skipping is not supported")
	})
	s.Run("schedule with time skipping enabled", func(s *ActivityTestSuite) {
		t := s.T()
		env := newActivityParityEnv(t)
		env.OverrideDynamicConfig(dynamicconfig.WorkflowTimeSkippingEnabled, true)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		client := env.FrontendClient()
		tv := env.Tv()
		started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
			TaskQueue: tv.TaskQueue(), RequestId: uuid.NewString(), TimeSkippingConfig: &commonpb.TimeSkippingConfig{Enabled: true},
		})
		require.NoError(t, err)
		task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(),
		})
		require.NoError(t, err)
		_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
			Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
					ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
						ActivityId: "handoff", ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
						StartToCloseTimeout: durationpb.New(time.Minute), HandoffOptions: &activitypb.HandoffOptions{},
					},
				},
			}},
		})
		require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
		require.ErrorContains(t, err, "time skipping")
		history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()},
		})
		require.NoError(t, err)
		var failure *historypb.WorkflowTaskFailedEventAttributes
		for _, event := range history.GetHistory().GetEvents() {
			if event.GetWorkflowTaskFailedEventAttributes() != nil {
				failure = event.GetWorkflowTaskFailedEventAttributes()
			}
		}
		require.NotNil(t, failure)
		require.Contains(t, failure.GetFailure().GetMessage(), "time skipping")
	})
}

// warmHistoryCapture simulates a persistence layer that restores offloaded history before forking.
// It does not exercise the Cloud tiered-storage implementation.
type warmHistoryCapture struct {
	armed          atomic.Bool
	reads          atomic.Int64
	workflowID     string
	runID          string
	hotToken       []byte
	warmToken      []byte
	history        []*historypb.History
	transactionIDs []int64
	manager        chan *warmHistoryManager
}

type warmHistoryFactory struct {
	persistenceclient.Factory
	capture *warmHistoryCapture
}

func (f *warmHistoryFactory) NewExecutionManager() (persistence.ExecutionManager, error) {
	manager, err := f.Factory.NewExecutionManager()
	if err != nil {
		return nil, err
	}
	wrapped := &warmHistoryManager{ExecutionManager: manager, capture: f.capture}
	select {
	case f.capture.manager <- wrapped:
	default:
	}
	return wrapped, nil
}

type warmHistoryManager struct {
	persistence.ExecutionManager
	capture *warmHistoryCapture
}

func (m *warmHistoryManager) GetWorkflowExecution(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
	response, err := m.ExecutionManager.GetWorkflowExecution(ctx, request)
	if err != nil || !m.capture.armed.Load() || request.WorkflowID != m.capture.workflowID || request.RunID != m.capture.runID {
		return response, err
	}
	response.State = proto.CloneOf(response.State)
	versions := response.State.GetExecutionInfo().GetVersionHistories()
	versions.GetHistories()[versions.GetCurrentVersionHistoryIndex()].BranchToken = append([]byte(nil), m.capture.warmToken...)
	return response, nil
}

func (m *warmHistoryManager) ForkHistoryBranch(ctx context.Context, request *persistence.ForkHistoryBranchRequest) (*persistence.ForkHistoryBranchResponse, error) {
	if !m.capture.armed.Load() || !bytes.Equal(request.ForkBranchToken, m.capture.warmToken) {
		return m.ExecutionManager.ForkHistoryBranch(ctx, request)
	}
	m.capture.reads.Add(1)
	var previous int64
	for i, batch := range m.capture.history {
		txn := m.capture.transactionIDs[i]
		_, err := m.AppendHistoryNodes(ctx, &persistence.AppendHistoryNodesRequest{
			ShardID: request.ShardID, IsNewBranch: i == 0, Info: request.Info, BranchToken: m.capture.hotToken,
			Events: batch.GetEvents(), PrevTransactionID: previous, TransactionID: txn,
		})
		if err != nil {
			return nil, err
		}
		previous = txn
	}
	fork := *request
	fork.ForkBranchToken = m.capture.hotToken
	response, err := m.ExecutionManager.ForkHistoryBranch(ctx, &fork)
	if err != nil {
		return nil, err
	}
	response.BaseBranchToken = m.capture.hotToken
	return response, nil
}

func (s *ActivityTestSuite) TestResetChasmActivityWithSimulatedTieredHistory() {
	t := s.T()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	capture := &warmHistoryCapture{manager: make(chan *warmHistoryManager, 1)}
	provider := func(p persistenceclient.NewFactoryParams) persistenceclient.Factory {
		base := servertemporal.PersistenceFactoryProvider()(p)
		if p.ServiceName != primitives.HistoryService {
			return base
		}
		return &warmHistoryFactory{Factory: base, capture: capture}
	}
	cluster, err := testcore.NewTestClusterFactory().NewCluster(t, &testcore.TestClusterConfig{
		HistoryConfig: testcore.HistoryConfig{NumHistoryShards: 1},
		WorkerConfig:  testcore.WorkerConfig{DisableWorker: true},
		DynamicConfigOverrides: map[dynamicconfig.Key]any{
			dynamicconfig.EnableChasm.Key():                    true,
			dynamicconfig.EnableTransitionHistory.Key():        true,
			dynamicconfig.WorkflowActivityHandoffEnabled.Key(): true,
		},
		AdditionalServerOptions: []servertemporal.ServerOption{servertemporal.WithPersistenceFactoryProvider(provider)},
	}, log.NewNoopLogger())
	s.NoError(err)
	defer func() { s.NoError(cluster.TearDownCluster()) }()
	client := cluster.FrontendClient()
	ns := "warm-reset-" + uuid.NewString()
	_, err = client.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	s.NoError(err)
	await.Require(ctx, t, func(t *await.T) {
		_, err := client.DescribeNamespace(t.Context(), &workflowservice.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, err)
	}, await.Timeout(10*time.Second), await.PollFixed(200*time.Millisecond))
	workflowID := "warm-reset-" + uuid.NewString()
	workflowQueue := &taskqueuepb.TaskQueue{Name: workflowID + "-workflow"}
	activityQueue := &taskqueuepb.TaskQueue{Name: workflowID + "-activity"}
	started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: workflowID, WorkflowType: &commonpb.WorkflowType{Name: "warm-reset"},
		TaskQueue: workflowQueue, RequestId: uuid.NewString(),
	})
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: started.GetRunId()}
	wft, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: workflowQueue})
	s.NoError(err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: wft.GetTaskToken(), Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: "chasm", ActivityType: &commonpb.ActivityType{Name: "chasm"}, TaskQueue: activityQueue,
				StartToCloseTimeout: durationpb.New(time.Hour), HandoffOptions: &activitypb.HandoffOptions{},
			}},
		}},
	})
	s.NoError(err)
	_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, SignalName: "reset", RequestId: uuid.NewString()})
	s.NoError(err)
	wft, err = client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: workflowQueue})
	s.NoError(err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: wft.GetTaskToken()})
	s.NoError(err)
	history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution})
	s.NoError(err)
	var resetPoint, scheduledEventID int64
	for _, event := range history.GetHistory().GetEvents() {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetPoint = event.GetEventId()
		}
		if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
			scheduledEventID = event.GetEventId()
		}
	}
	s.Positive(scheduledEventID)
	s.Greater(resetPoint, scheduledEventID)
	_, err = client.TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, Reason: "test warm reset"})
	s.NoError(err)
	state, err := cluster.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: ns, Execution: execution})
	s.NoError(err)
	versions := state.GetDatabaseMutableState().GetExecutionInfo().GetVersionHistories()
	capture.hotToken = append([]byte(nil), versions.GetHistories()[versions.GetCurrentVersionHistoryIndex()].GetBranchToken()...)
	// Append an unknown protobuf field to distinguish the warm token while keeping it parseable.
	capture.warmToken = append(append([]byte(nil), capture.hotToken...), 0x98, 0x06, 0x01)
	manager := await.Rcv(t, capture.manager)
	read, err := manager.ReadHistoryBranchByBatch(ctx, &persistence.ReadHistoryBranchRequest{ShardID: 1, BranchToken: capture.hotToken, MinEventID: common.FirstEventID, MaxEventID: common.EndEventID, PageSize: 100})
	s.NoError(err)
	s.Empty(read.NextPageToken)
	s.NotEmpty(read.History)
	capture.history, capture.transactionIDs = read.History, read.TransactionIDs
	s.Len(capture.transactionIDs, len(capture.history))
	s.NoError(manager.DeleteHistoryBranch(ctx, &persistence.DeleteHistoryBranchRequest{ShardID: 1, BranchToken: capture.hotToken}))
	remaining, readErr := manager.ReadHistoryBranchByBatch(ctx, &persistence.ReadHistoryBranchRequest{ShardID: 1, BranchToken: capture.hotToken, MinEventID: common.FirstEventID, MaxEventID: common.EndEventID, PageSize: 100})
	if readErr != nil {
		s.ErrorAs(readErr, new(*serviceerror.NotFound))
	} else {
		s.Empty(remaining.History)
	}
	capture.workflowID, capture.runID = workflowID, started.GetRunId()
	capture.armed.Store(true)
	_, err = cluster.AdminClient().CloseShard(ctx, &adminservice.CloseShardRequest{ShardId: 1})
	s.NoError(err)
	reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, RequestId: uuid.NewString(), WorkflowTaskFinishEventId: resetPoint, Reason: "test simulated tiered history"})
	s.NoError(err)
	s.Positive(capture.reads.Load(), "reset must retrieve history from the simulated warm tier")
	task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: activityQueue})
	s.NoError(err)
	s.Equal(reset.GetRunId(), task.GetWorkflowExecution().GetRunId())
	s.NotNil(task.GetHandoffOptions())
	token, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
	s.NoError(err)
	s.NotEmpty(token.GetComponentRef(), "reset must reconstruct the CHASM owner")
	_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{Namespace: ns, TaskToken: task.GetTaskToken()})
	s.NoError(err)
	_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: task.GetTaskToken()})
	s.NoError(err)
}

func (s *ActivityTestSuite) TestResetWithBufferedActivityCompletion() {
	for _, tc := range []struct {
		name               string
		options            *activitypb.HandoffOptions
		resetAfterSchedule bool
	}{
		{name: "mutable-state-before-schedule"},
		{name: "chasm-before-schedule", options: &activitypb.HandoffOptions{}},
		{name: "mutable-state-after-schedule", resetAfterSchedule: true},
		{name: "chasm-after-schedule", options: &activitypb.HandoffOptions{}, resetAfterSchedule: true},
	} {
		s.Run(tc.name, func(s *ActivityTestSuite) {
			t := s.T()
			env := newActivityParityEnv(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			client := env.FrontendClient()
			cfg := activityConfig{MaxAttempts: 2, HandoffOptions: tc.options}
			a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
			execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
			history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: execution,
			})
			require.NoError(t, err)
			var resetPoint, scheduledID int64
			for _, event := range history.GetHistory().GetEvents() {
				if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED && resetPoint == 0 {
					resetPoint = event.GetEventId()
				}
				if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
					scheduledID = event.GetEventId()
				}
			}
			require.Positive(t, resetPoint)
			require.Greater(t, scheduledID, resetPoint)
			if tc.resetAfterSchedule {
				_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
					Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "reset-after-activity-schedule",
				})
				require.NoError(t, err)
				checkpoint, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
					Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
				})
				require.NoError(t, err)
				_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
					Namespace: env.Namespace().String(), TaskToken: checkpoint.GetTaskToken(),
				})
				require.NoError(t, err)
				history, err = client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: env.Namespace().String(), Execution: execution,
				})
				require.NoError(t, err)
				for _, event := range history.GetHistory().GetEvents() {
					if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
						resetPoint = event.GetEventId()
					}
				}
				require.Greater(t, resetPoint, scheduledID)
			}
			task := a.pollForTask(t, 10*time.Second)
			originalToken, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
			require.NoError(t, err)
			if tc.options == nil {
				require.Empty(t, originalToken.GetComponentRef())
			} else {
				require.NotEmpty(t, originalToken.GetComponentRef())
			}
			_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "hold-workflow-task-open",
			})
			require.NoError(t, err)
			wft, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
			})
			require.NoError(t, err)
			require.NotEmpty(t, wft.GetTaskToken())
			_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
			})
			require.NoError(t, err)
			shardID := common.WorkflowIDToHistoryShard(env.NamespaceID().String(), a.workflowID, env.GetTestClusterConfig().HistoryConfig.NumHistoryShards)
			before, err := env.GetTestCluster().ExecutionManager().GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{
				ShardID: shardID, NamespaceID: env.NamespaceID().String(), WorkflowID: a.workflowID,
				RunID: a.runID, ArchetypeID: chasm.WorkflowArchetypeID,
			})
			require.NoError(t, err)
			var bufferedStart, bufferedCompletion bool
			for _, event := range before.State.GetBufferedEvents() {
				bufferedStart = bufferedStart || event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED
				bufferedCompletion = bufferedCompletion || event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
			}
			require.True(t, bufferedStart, "the deferred activity start must be buffered while the workflow task is open")
			require.True(t, bufferedCompletion, "completion must be buffered while the workflow task is open")
			reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowExecution: execution, RequestId: uuid.NewString(),
				WorkflowTaskFinishEventId: resetPoint, Reason: "test reset with buffered activity completion",
			})
			require.NoError(t, err)
			defer func() {
				_ = env.SdkClient().TerminateWorkflow(context.Background(), a.workflowID, reset.GetRunId(), "test cleanup")
			}()
			description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
			})
			require.NoError(t, err)
			if tc.resetAfterSchedule {
				require.Len(t, description.GetPendingActivities(), 1)
				require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, description.GetPendingActivities()[0].GetState())
			} else {
				require.Empty(t, description.GetPendingActivities())
			}
			resetHistory, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
			})
			require.NoError(t, err)
			var reappliedSignal, foundScheduled bool
			for _, event := range resetHistory.GetHistory().GetEvents() {
				if event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == "hold-workflow-task-open" {
					reappliedSignal = true
				}
				if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
					foundScheduled = true
				}
				require.NotEqual(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, event.GetEventType(), "buffered activity start must not be cherry-picked")
				require.NotEqual(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, event.GetEventType(), "activity completion after the reset point must not be cherry-picked")
			}
			require.True(t, reappliedSignal, "workflow signal after the reset point must be reapplied")
			require.Equal(t, tc.resetAfterSchedule, foundScheduled, "reset must retain only a schedule before its reset point")
			state, err := env.GetTestCluster().ExecutionManager().GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{
				ShardID: shardID, NamespaceID: env.NamespaceID().String(), WorkflowID: a.workflowID,
				RunID: reset.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
			})
			require.NoError(t, err)
			var activityChildExists bool
			for encodedPath := range state.State.ChasmNodes {
				path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
				require.NoError(t, err)
				activityChildExists = activityChildExists || (len(path) > 1 && path[0] == "Activities")
			}
			require.Equal(t, tc.resetAfterSchedule && tc.options != nil, activityChildExists)
			if tc.resetAfterSchedule {
				newTask, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
				})
				require.NoError(t, err)
				require.Equal(t, reset.GetRunId(), newTask.GetWorkflowExecution().GetRunId())
				newToken, err := tasktoken.NewSerializer().Deserialize(newTask.GetTaskToken())
				require.NoError(t, err)
				require.Equal(t, tc.options != nil, len(newToken.GetComponentRef()) != 0)
				_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
					Namespace: env.Namespace().String(), TaskToken: newTask.GetTaskToken(),
				})
				require.NoError(t, err)
				completedHistory, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
				})
				require.NoError(t, err)
				var completionCount int
				for _, event := range completedHistory.GetHistory().GetEvents() {
					if attributes := event.GetActivityTaskCompletedEventAttributes(); attributes != nil {
						completionCount++
						require.Equal(t, scheduledID, attributes.GetScheduledEventId())
					}
				}
				require.Equal(t, 1, completionCount, "only the reset-run activity completion must be recorded")
			}

		})
	}
}
func (s *ActivityTestSuite) TestResetReconstructsEmbeddedActivityWithFeatureDisabled() {
	t := s.T()
	env := newActivityParityEnv(t)
	ctx := s.Context()
	client := env.FrontendClient()
	cfg := activityConfig{MaxAttempts: 2, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
	execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}

	_, err := client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "reset-point",
	})
	require.NoError(t, err)
	workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
	})
	require.NoError(t, err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: workflowTask.GetTaskToken(),
	})
	require.NoError(t, err)
	history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	var resetPoint int64
	var originalScheduleTime time.Time
	for _, event := range history.GetHistory().GetEvents() {
		if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
			originalScheduleTime = event.GetEventTime().AsTime()
		}
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetPoint = event.GetEventId()
		}
	}
	require.Positive(t, resetPoint)
	env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false,
	}})
	reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, RequestId: uuid.NewString(),
		WorkflowTaskFinishEventId: resetPoint, Reason: "test embedded activity reconstruction",
	})
	require.NoError(t, err)
	require.NotEqual(t, a.runID, reset.GetRunId())
	defer func() {
		_ = env.SdkClient().TerminateWorkflow(context.Background(), a.workflowID, reset.GetRunId(), "test cleanup")
	}()
	_, err = client.PauseActivityExecution(ctx, &workflowservice.PauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: reset.GetRunId(), ActivityId: a.activityID, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	paused, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
	})
	require.NoError(t, err)
	require.Len(t, paused.GetPendingActivities(), 1)
	require.Equal(t, a.activityID, paused.GetPendingActivities()[0].GetActivityId())
	require.True(t, paused.GetPendingActivities()[0].GetPaused())
	_, err = client.UnpauseActivityExecution(ctx, &workflowservice.UnpauseActivityExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: reset.GetRunId(), ActivityId: a.activityID, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	task, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
	})
	require.NoError(t, err)
	require.Equal(t, reset.GetRunId(), task.GetWorkflowExecution().GetRunId())
	token, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
	require.NoError(t, err)
	require.NotEmpty(t, token.GetComponentRef(), "reset must preserve CHASM ownership")
	require.NotNil(t, task.GetHandoffOptions(), "reset must recover options even when new admission is disabled")
	_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
		Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
	})
	require.NoError(t, err, "a recovered Activity with handoff options can report handoff when admission is disabled")
	require.False(t, originalScheduleTime.IsZero())
	require.True(t, task.GetScheduledTime().AsTime().After(originalScheduleTime), "reset must rebase the scheduled activity time")
	_, err = client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: reset.GetRunId(), ActivityId: a.activityID,
		ActivityOptions: &activitypb.ActivityOptions{StartToCloseTimeout: durationpb.New(2 * time.Hour)},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout"}}, RequestId: uuid.NewString(),
	})
	require.NoError(t, err, "ordinary edits to an existing owner must remain available")
	update := &workflowservice.UpdateActivityExecutionOptionsRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: reset.GetRunId(), ActivityId: a.activityID,
		ActivityOptions: &activitypb.ActivityOptions{}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"handoff_options"}}, RequestId: uuid.NewString(),
	}
	_, err = client.UpdateActivityExecutionOptions(ctx, update)
	require.NoError(t, err)
	update.ActivityOptions = &activitypb.ActivityOptions{HandoffOptions: &activitypb.HandoffOptions{}}
	update.RequestId = uuid.NewString()
	_, err = client.UpdateActivityExecutionOptions(ctx, update)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument), "re-adding absent options requires admission")
	restore := &workflowservice.UpdateActivityExecutionOptionsRequest{
		Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: reset.GetRunId(), ActivityId: a.activityID,
		RestoreOriginal: true, RequestId: uuid.NewString(),
	}
	_, err = client.UpdateActivityExecutionOptions(ctx, restore)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument), "restoring absent options requires admission")
	env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: true,
	}})
	restore.RequestId = uuid.NewString()
	_, err = client.UpdateActivityExecutionOptions(ctx, restore)
	require.NoError(t, err)
	env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false,
	}})
	_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
	})
	require.NoError(t, err, "a recovered activity must remain completable while admission is disabled")
}

func (s *ActivityTestSuite) TestResetEmbeddedActivityTimeoutWithFeatureDisabled() {
	t := s.T()
	env := newActivityParityEnv(t)
	ctx := s.Context()
	client := env.FrontendClient()
	cfg := activityConfig{MaxAttempts: 1, StartToClose: 5 * activityShortTimeout, HandoffOptions: &activitypb.HandoffOptions{}}
	a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
	execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
	_, err := client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "reset-point",
	})
	require.NoError(t, err)
	wft, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
	})
	require.NoError(t, err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: wft.GetTaskToken(),
	})
	require.NoError(t, err)
	history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	var resetPoint int64
	for _, event := range history.GetHistory().GetEvents() {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetPoint = event.GetEventId()
		}
	}
	require.Positive(t, resetPoint)
	env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
		Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false,
	}})
	reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, RequestId: uuid.NewString(),
		WorkflowTaskFinishEventId: resetPoint, Reason: "test recovered timeout",
	})
	require.NoError(t, err)
	defer func() {
		_ = env.SdkClient().TerminateWorkflow(context.Background(), a.workflowID, reset.GetRunId(), "test cleanup")
	}()
	task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
	})
	require.NoError(t, err)
	require.Equal(t, reset.GetRunId(), task.GetWorkflowExecution().GetRunId())
	token, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
	require.NoError(t, err)
	require.NotEmpty(t, token.GetComponentRef())
	resetExecution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()}
	await.Require(ctx, t, func(t *await.T) {
		history, err := client.GetWorkflowExecutionHistory(t.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: env.Namespace().String(), Execution: resetExecution,
		})
		require.NoError(t, err)
		var timeout *historypb.ActivityTaskTimedOutEventAttributes
		for _, event := range history.GetHistory().GetEvents() {
			if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT {
				timeout = event.GetActivityTaskTimedOutEventAttributes()
			}
		}
		require.NotNil(t, timeout)
		require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, timeout.GetFailure().GetTimeoutFailureInfo().GetTimeoutType())
	}, await.Timeout(20*time.Second), await.PollFixed(100*time.Millisecond))
}

func (s *ActivityTestSuite) TestResetWithDeferredActivityStart() {
	for _, tc := range []struct {
		name    string
		options *activitypb.HandoffOptions
	}{
		{name: "mutable-state"},
		{name: "chasm", options: &activitypb.HandoffOptions{}},
	} {
		s.Run(tc.name, func(s *ActivityTestSuite) {
			t := s.T()
			env := newActivityParityEnv(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			client := env.FrontendClient()
			cfg := activityConfig{MaxAttempts: 2, HandoffOptions: tc.options}
			a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
			oldTask := a.pollForTask(t, 10*time.Second)
			oldToken, err := tasktoken.NewSerializer().Deserialize(oldTask.GetTaskToken())
			require.NoError(t, err)
			require.Equal(t, tc.options != nil, len(oldToken.GetComponentRef()) != 0)
			execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
			_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "reset-after-deferred-start",
			})
			require.NoError(t, err)
			wft, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
			})
			require.NoError(t, err)
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: wft.GetTaskToken(),
			})
			require.NoError(t, err)
			history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: execution,
			})
			require.NoError(t, err)
			var resetPoint int64
			for _, event := range history.GetHistory().GetEvents() {
				require.NotEqual(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, event.GetEventType())
				if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
					resetPoint = event.GetEventId()
				}
			}
			require.Positive(t, resetPoint)
			reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowExecution: execution, RequestId: uuid.NewString(),
				WorkflowTaskFinishEventId: resetPoint, Reason: "reset after deferred activity start",
			})
			require.NoError(t, err)
			defer func() {
				_ = env.SdkClient().TerminateWorkflow(context.Background(), a.workflowID, reset.GetRunId(), "test cleanup")
			}()
			description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(),
				Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
			})
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 1)
			require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, description.GetPendingActivities()[0].GetState(), "reset must reconstruct the deferred-start activity as scheduled")
			_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: oldTask.GetTaskToken(),
			})
			require.ErrorAs(t, err, new(*serviceerror.NotFound))
			pollCtx, pollCancel := context.WithTimeout(ctx, 10*time.Second)
			defer pollCancel()
			newTask, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
			})
			require.NoError(t, err)
			require.Equal(t, reset.GetRunId(), newTask.GetWorkflowExecution().GetRunId())
			newToken, err := tasktoken.NewSerializer().Deserialize(newTask.GetTaskToken())
			require.NoError(t, err)
			require.Equal(t, tc.options != nil, len(newToken.GetComponentRef()) != 0)
			_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: newTask.GetTaskToken(),
			})
			require.NoError(t, err)
			newHistory, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
			})
			require.NoError(t, err)
			var starts, completions int
			for _, event := range newHistory.GetHistory().GetEvents() {
				switch event.GetEventType() {
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
					starts++
				case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
					completions++
				default:
				}
			}
			require.Equal(t, 1, starts)
			require.Equal(t, 1, completions)
		})
	}
}

func (s *ActivityTestSuite) TestResetEmbeddedActivityRejectsOldRunToken() {
	t := s.T()
	env := newActivityParityEnv(t)
	ctx := s.Context()
	client := env.FrontendClient()
	cfg := activityConfig{MaxAttempts: 2, HandoffOptions: &activitypb.HandoffOptions{RetryPolicy: &commonpb.RetryPolicy{
		InitialInterval: durationpb.New(time.Second), MaximumAttempts: 3,
	}}}
	a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
	oldTask := a.pollForTask(t, 10*time.Second)
	_, err := client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
		Namespace: env.Namespace().String(), TaskToken: oldTask.GetTaskToken(),
		Failure: &failurepb.Failure{Message: "retry before reset", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{},
		}},
	})
	require.NoError(t, err)
	oldTask = a.pollForTask(t, 10*time.Second)
	require.EqualValues(t, 2, oldTask.GetHandoffAttempt())
	_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
		Namespace: env.Namespace().String(), TaskToken: oldTask.GetTaskToken(),
	})
	require.NoError(t, err)
	execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
	beforeReset, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, beforeReset.GetPendingActivities(), 1)
	require.True(t, beforeReset.GetPendingActivities()[0].GetHandedOff())

	_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "reset-point",
	})
	require.NoError(t, err)
	workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
	})
	require.NoError(t, err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: workflowTask.GetTaskToken(),
	})
	require.NoError(t, err)
	history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	var resetPoint int64
	for _, event := range history.GetHistory().GetEvents() {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetPoint = event.GetEventId()
		}
	}
	require.Positive(t, resetPoint)
	reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowExecution: execution, RequestId: uuid.NewString(),
		WorkflowTaskFinishEventId: resetPoint, Reason: "test old activity token after reset",
	})
	require.NoError(t, err)
	defer func() {
		_ = env.SdkClient().TerminateWorkflow(context.Background(), a.workflowID, reset.GetRunId(), "test cleanup")
	}()

	_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: oldTask.GetTaskToken(),
	})
	require.ErrorAs(t, err, new(*serviceerror.NotFound), "a token from the old run must not complete the reset run's activity")
	afterReset, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
	})
	require.NoError(t, err)
	require.Len(t, afterReset.GetPendingActivities(), 1)
	require.False(t, afterReset.GetPendingActivities()[0].GetHandedOff(), "historyless handoff must not be copied into the reset run")
	pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	newTask, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
	})
	require.NoError(t, err)
	require.Equal(t, reset.GetRunId(), newTask.GetWorkflowExecution().GetRunId())
	require.EqualValues(t, 1, newTask.GetAttempt())
	require.EqualValues(t, 1, newTask.GetHandoffAttempt(), "historyless retries must not be copied into the reset run")
	newToken, err := tasktoken.NewSerializer().Deserialize(newTask.GetTaskToken())
	require.NoError(t, err)
	require.NotEmpty(t, newToken.GetComponentRef())
	_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: newTask.GetTaskToken(),
	})
	require.NoError(t, err)
}

func (s *ActivityTestSuite) TestResetAfterEmbeddedActivityTerminalRemovesChild() {
	for _, tc := range []struct {
		name    string
		options *activitypb.HandoffOptions
	}{
		{name: "mutable-state"},
		{name: "chasm", options: &activitypb.HandoffOptions{}},
	} {
		s.Run(tc.name, func(s *ActivityTestSuite) {
			t := s.T()
			for _, terminal := range []enumspb.EventType{
				enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
				enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
			} {
				t.Run(terminal.String(), func(t *testing.T) {
					env := newActivityParityEnv(t)
					ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
					defer cancel()
					client := env.FrontendClient()
					cfg := activityConfig{MaxAttempts: 1, HandoffOptions: tc.options}
					if terminal == enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT {
						cfg.StartToClose = activityShortTimeout
					}
					a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
					task := a.pollForTask(t, 10*time.Second)
					originalToken, tokenErr := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
					require.NoError(t, tokenErr)
					if tc.options == nil {
						require.Empty(t, originalToken.GetComponentRef())
					} else {
						require.NotEmpty(t, originalToken.GetComponentRef())
					}
					var err error
					switch terminal {
					case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
						_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
							Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
						})
					case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
						_, err = client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
							Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
							Failure: &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
								ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NonRetryable: true},
							}},
						})
					case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
						token, tokenErr := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
						require.NoError(t, tokenErr)
						_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
							Namespace: env.Namespace().String(), WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}, SignalName: "cancel",
						})
						require.NoError(t, err)
						cancelTask, pollErr := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
							Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
						})
						require.NoError(t, pollErr)
						_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
							Namespace: env.Namespace().String(), TaskToken: cancelTask.GetTaskToken(),
							Commands: []*commandpb.Command{{
								CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
								Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
									RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: token.GetScheduledEventId()},
								},
							}},
						})
						require.NoError(t, err)
						_, err = client.RespondActivityTaskCanceled(ctx, &workflowservice.RespondActivityTaskCanceledRequest{
							Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
						})
					case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
						// The server generates the timeout while the workflow task poll waits below.
					default:
						t.Fatalf("unexpected terminal event: %v", terminal)
					}
					require.NoError(t, err)
					workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
						Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
					})
					require.NoError(t, err)
					_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
						Namespace: env.Namespace().String(), TaskToken: workflowTask.GetTaskToken(),
					})
					require.NoError(t, err)
					execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
					history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					var resetPoint int64
					var sawTerminal bool
					for _, event := range history.GetHistory().GetEvents() {
						if event.GetEventType() == terminal {
							sawTerminal = true
						}
						if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED && sawTerminal {
							resetPoint = event.GetEventId()
						}
					}
					require.Positive(t, resetPoint, "reset must occur after the terminal activity event")
					reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), WorkflowExecution: execution, RequestId: uuid.NewString(),
						WorkflowTaskFinishEventId: resetPoint, Reason: "test completed activity reconstruction",
					})
					require.NoError(t, err)
					defer func() {
						_ = env.SdkClient().TerminateWorkflow(context.Background(), a.workflowID, reset.GetRunId(), "test cleanup")
					}()
					shardID := common.WorkflowIDToHistoryShard(env.NamespaceID().String(), a.workflowID, env.GetTestClusterConfig().HistoryConfig.NumHistoryShards)
					state, err := env.GetTestCluster().ExecutionManager().GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{
						ShardID: shardID, NamespaceID: env.NamespaceID().String(), WorkflowID: a.workflowID,
						RunID: reset.GetRunId(), ArchetypeID: chasm.WorkflowArchetypeID,
					})
					require.NoError(t, err)
					for encodedPath := range state.State.ChasmNodes {
						path, err := chasm.DefaultPathEncoder.Decode(encodedPath)
						require.NoError(t, err)
						require.False(t, len(path) > 1 && path[0] == "Activities", "terminal activity child survived reset: %v", path)
					}
					if terminal == enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED {
						resetTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
							Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
						})
						require.NoError(t, err)
						require.Equal(t, reset.GetRunId(), resetTask.GetWorkflowExecution().GetRunId())
						_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
							Namespace: env.Namespace().String(), TaskToken: resetTask.GetTaskToken(),
							Commands: []*commandpb.Command{{
								CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
								Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
									ActivityId: a.activityID, ActivityType: task.GetActivityType(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
									StartToCloseTimeout: durationpb.New(time.Minute), HandoffOptions: tc.options,
								}},
							}},
						})
						require.NoError(t, err)
						reused, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
							Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
						})
						require.NoError(t, err)
						reusedToken, tokenErr := tasktoken.NewSerializer().Deserialize(reused.GetTaskToken())
						require.NoError(t, tokenErr)
						if tc.options == nil {
							require.Empty(t, reusedToken.GetComponentRef())
						} else {
							require.NotEmpty(t, reusedToken.GetComponentRef())
						}
						require.Equal(t, a.activityID, reused.GetActivityId())
						require.Equal(t, reset.GetRunId(), reused.GetWorkflowExecution().GetRunId())
						_, err = client.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
							Namespace: env.Namespace().String(), TaskToken: reused.GetTaskToken(),
						})
						require.NoError(t, err)
					}
				})
			}

		})
	}
}
func (s *ActivityTestSuite) TestResetPreservesPendingActivityCancellation() {
	for _, tc := range []struct {
		name    string
		options *activitypb.HandoffOptions
	}{
		{name: "mutable-state"},
		{name: "chasm", options: &activitypb.HandoffOptions{}},
	} {
		s.Run(tc.name, func(s *ActivityTestSuite) {
			t := s.T()
			env := newActivityParityEnv(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			client := env.FrontendClient()
			cfg := activityConfig{MaxAttempts: 2, HandoffOptions: tc.options}
			a := newWFADriver(t, env, cfg).startRawWorkflow(t, cfg, false)
			task := a.pollForTask(t, 10*time.Second)
			token, err := tasktoken.NewSerializer().Deserialize(task.GetTaskToken())
			require.NoError(t, err)
			require.Equal(t, tc.options != nil, len(token.GetComponentRef()) != 0, "original activity owner")
			execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
			_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "cancel",
			})
			require.NoError(t, err)
			workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
			})
			require.NoError(t, err)
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: workflowTask.GetTaskToken(),
				Commands: []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
					Attributes: &commandpb.Command_RequestCancelActivityTaskCommandAttributes{
						RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: token.GetScheduledEventId()},
					},
				}},
			})
			require.NoError(t, err)
			_, err = client.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowExecution: execution, SignalName: "reset-point",
			})
			require.NoError(t, err)
			workflowTask, err = client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.workflowTaskQueue},
			})
			require.NoError(t, err)
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: workflowTask.GetTaskToken(),
			})
			require.NoError(t, err)
			history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace().String(), Execution: execution,
			})
			require.NoError(t, err)
			var resetPoint int64
			var sawCancelRequest bool
			for _, event := range history.GetHistory().GetEvents() {
				if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED {
					sawCancelRequest = true
				}
				if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED && sawCancelRequest {
					resetPoint = event.GetEventId()
				}
			}
			require.Positive(t, resetPoint)
			reset, err := client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowExecution: execution, RequestId: uuid.NewString(),
				WorkflowTaskFinishEventId: resetPoint, Reason: "test pending activity cancellation",
			})
			require.NoError(t, err)
			defer func() {
				_ = env.SdkClient().TerminateWorkflow(context.Background(), a.workflowID, reset.GetRunId(), "test cleanup")
			}()
			description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(),
				Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
			})
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 1)
			require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED, description.GetPendingActivities()[0].GetState(), "cancellation must be visible before pickup")
			newTask, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue},
			})
			require.NoError(t, err)
			require.Equal(t, reset.GetRunId(), newTask.GetWorkflowExecution().GetRunId())
			newToken, err := tasktoken.NewSerializer().Deserialize(newTask.GetTaskToken())
			require.NoError(t, err)
			require.Equal(t, tc.options != nil, len(newToken.GetComponentRef()) != 0, "reset activity owner")
			heartbeat, err := client.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{
				Namespace: env.Namespace().String(), TaskToken: newTask.GetTaskToken(),
			})
			require.NoError(t, err)
			require.True(t, heartbeat.GetCancelRequested(), "the reset run must retain the pending cancellation")
			description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(),
				Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: reset.GetRunId()},
			})
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 1)
			require.Equal(t, enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED, description.GetPendingActivities()[0].GetState(), "cancellation must remain visible after pickup")
			_, err = client.RespondActivityTaskCanceled(ctx, &workflowservice.RespondActivityTaskCanceledRequest{
				Namespace: env.Namespace().String(), TaskToken: newTask.GetTaskToken(),
			})
			require.NoError(t, err)
		})
	}
}

func (s *ActivityTestSuite) TestEmbeddedActivityInputIsNotDuplicatedInMutableState() {
	t := s.T()
	env := testcore.NewEnv(t, testcore.WithDedicatedCluster(),
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
		testcore.WithDynamicConfig(dynamicconfig.MutableStateSizeLimitError, 64*1024))
	ctx, tv, client := s.Context(), env.Tv(), env.FrontendClient()
	input := payloads.EncodeString(strings.Repeat("x", 160*1024))
	sizes := make(map[string]int)
	for _, owner := range []string{"legacy", "chasm"} {
		workflowID := tv.WorkflowID() + "-" + owner
		started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: env.Namespace().String(), WorkflowId: workflowID, WorkflowType: tv.WorkflowType(),
			TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID() + owner,
		})
		require.NoError(t, err)
		task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		require.Equal(t, workflowID, task.GetWorkflowExecution().GetWorkflowId())
		attrs := &commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId: "activity", ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(), Input: input,
			StartToCloseTimeout: durationpb.New(time.Minute),
		}
		if owner == "chasm" {
			attrs.HandoffOptions = &activitypb.HandoffOptions{}
		}
		_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(), Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
				Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attrs},
			}},
		})
		require.NoError(t, err)
		persisted, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: started.GetRunId()},
		})
		require.NoError(t, err)
		sizes[owner] = proto.Size(persisted.GetDatabaseMutableState())
	}
	require.Less(t, sizes["chasm"], sizes["legacy"]+32*1024,
		"the embedded activity must not retain another copy of its large history-backed input")
	require.Greater(t, proto.Size(input), 64*1024)
	for _, owner := range []string{"legacy", "chasm"} {
		require.Less(t, sizes[owner], 64*1024, "%s mutable state must fit under the configured limit", owner)
	}
	for range 2 {
		task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		require.NotEmpty(t, task.GetTaskToken())
		protorequire.ProtoEqual(t, input, task.GetInput())
	}
}

func (s *ActivityTestSuite) TestMixedOwnerBulkResetRunningActivities() {
	t := s.T()
	env := testcore.NewEnv(t,
		testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
		testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
	)
	ctx, tv, client := s.Context(), env.Tv(), env.FrontendClient()
	started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
		TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
	})
	require.NoError(t, err)
	workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
	})
	require.NoError(t, err)
	commands := make([]*commandpb.Command, 0, 2)
	for _, id := range []string{"legacy", "chasm"} {
		attrs := &commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId: id, ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
			StartToCloseTimeout: durationpb.New(time.Minute),
		}
		if id == "chasm" {
			attrs.HandoffOptions = &activitypb.HandoffOptions{}
		}
		commands = append(commands, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attrs}})
	}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace().String(), TaskToken: workflowTask.GetTaskToken(), Commands: commands,
	})
	require.NoError(t, err)
	tasks := make(map[string]*workflowservice.PollActivityTaskQueueResponse)
	for range 2 {
		task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
			Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
		})
		require.NoError(t, err)
		require.NotEmpty(t, task.GetTaskToken())
		tasks[task.GetActivityId()] = task
	}
	require.Len(t, tasks, 2)
	execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()}
	_, err = client.PauseActivity(ctx, &workflowservice.PauseActivityRequest{
		Namespace: env.Namespace().String(), Execution: execution,
		Activity: &workflowservice.PauseActivityRequest_Type{Type: tv.ActivityType().GetName()},
	})
	require.NoError(t, err)
	_, err = client.ResetActivity(ctx, &workflowservice.ResetActivityRequest{
		Namespace: env.Namespace().String(), Execution: execution,
		Activity: &workflowservice.ResetActivityRequest_MatchAll{MatchAll: true}, KeepPaused: true,
	})
	require.NoError(t, err)
	for _, id := range []string{"legacy", "chasm"} {
		response, err := client.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{
			Namespace: env.Namespace().String(), TaskToken: tasks[id].GetTaskToken(),
		})
		require.NoError(t, err, "%s worker token must stay valid", id)
		require.True(t, response.GetActivityReset(), "%s must receive the pending reset", id)
		_, err = client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
			Namespace: env.Namespace().String(), TaskToken: tasks[id].GetTaskToken(),
			Failure: &failurepb.Failure{Message: "finish the running attempt", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{},
			}},
		})
		require.NoError(t, err, "%s must accept the active worker's failure", id)
	}
	description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, description.GetPendingActivities(), 2)
	for _, info := range description.GetPendingActivities() {
		require.True(t, info.GetPaused(), "%s must remain paused", info.GetActivityId())
		expectedAttempt := int32(1)
		if info.GetActivityId() == "legacy" {
			expectedAttempt = 2
		}
		require.Equal(t, expectedAttempt, info.GetAttempt(), "%s must retain its owner's deferred-reset behavior", info.GetActivityId())
	}
	_, err = client.UnpauseActivity(ctx, &workflowservice.UnpauseActivityRequest{
		Namespace: env.Namespace().String(), Execution: execution,
		Activity: &workflowservice.UnpauseActivityRequest_Id{Id: "chasm"},
	})
	require.NoError(t, err)
	description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(), Execution: execution,
	})
	require.NoError(t, err)
	require.Len(t, description.GetPendingActivities(), 2)
	for _, info := range description.GetPendingActivities() {
		require.Equal(t, info.GetActivityId() == "legacy", info.GetPaused(), "%s must retain the selected pause state", info.GetActivityId())
	}
	pollCtx, cancel := context.WithTimeout(ctx, activityDriverTimeout)
	defer cancel()
	task, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
	})
	require.NoError(t, err)
	require.NotEmpty(t, task.GetTaskToken())
	require.Equal(t, "chasm", task.GetActivityId(), "only the selected activity should be re-dispatched")
}

func (s *ActivityTestSuite) TestMixedOwnerActivityFailureBudget() {
	for _, tc := range []struct {
		name   string
		first  string
		second string
	}{{name: "LegacyFirst", first: "legacy", second: "chasm"}, {name: "ChasmFirst", first: "chasm", second: "legacy"}} {
		s.Run(tc.name, func(s *ActivityTestSuite) {
			t := s.T()
			env := testcore.NewEnv(t,
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true),
				testcore.WithDynamicConfig(dynamicconfig.MutableStateActivityFailureTotalSizeLimitError, 2000),
			)
			ctx, tv, client := s.Context(), env.Tv(), env.FrontendClient()
			started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), WorkflowType: tv.WorkflowType(),
				TaskQueue: tv.TaskQueue(), RequestId: tv.RequestID(),
			})
			require.NoError(t, err)
			workflowTask, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
			})
			require.NoError(t, err)
			commands := make([]*commandpb.Command, 0, 2)
			for _, id := range []string{"legacy", "chasm"} {
				attrs := &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: id, ActivityType: tv.ActivityType(), TaskQueue: tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(time.Minute),
					RetryPolicy:         &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 3},
				}
				if id == "chasm" {
					attrs.HandoffOptions = &activitypb.HandoffOptions{}
				}
				commands = append(commands, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: attrs}})
			}
			_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace().String(), TaskToken: workflowTask.GetTaskToken(), Commands: commands,
			})
			require.NoError(t, err)
			tasks := make(map[string]*workflowservice.PollActivityTaskQueueResponse)
			for range 2 {
				task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
					Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
				})
				require.NoError(t, err)
				require.NotEmpty(t, task.GetTaskToken())
				tasks[task.GetActivityId()] = task
			}
			require.Len(t, tasks, 2)
			_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
				Namespace: env.Namespace().String(), TaskToken: tasks["chasm"].GetTaskToken(),
			})
			require.NoError(t, err)
			execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: started.GetRunId()}
			for i, id := range []string{tc.first, tc.second} {
				_, err = client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
					Namespace: env.Namespace().String(), TaskToken: tasks[id].GetTaskToken(),
					Failure: &failurepb.Failure{Message: strings.Repeat(id, 300),
						FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{}}},
				})
				require.NoError(t, err)
				if i == 0 {
					_, err = env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err, "reload before recording the second owner's failure")
				}
			}
			persisted, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
				Namespace: env.Namespace().String(), Execution: execution,
			})
			require.NoError(t, err)
			foundChasm := false
			for _, info := range persisted.GetDatabaseMutableState().GetActivityInfos() {
				if info.GetActivityId() == "chasm" {
					foundChasm = true
					require.Nil(t, info.GetRetryLastFailure(), "the parent must not persist a second copy of the CHASM failure")
				}
			}
			require.True(t, foundChasm)
			description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), Execution: execution,
			})
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 2)
			for _, info := range description.GetPendingActivities() {
				if info.GetActivityId() == tc.first {
					require.Equal(t, strings.Repeat(tc.first, 300), info.GetLastFailure().GetMessage())
				} else {
					require.Equal(t, tc.second, info.GetActivityId())
					require.NotEmpty(t, info.GetLastFailure().GetMessage())
					require.LessOrEqual(t, info.GetLastFailure().Size(), 128, "both owners must share one failure budget")
				}
			}
			_, err = client.RespondActivityTaskCompletedById(ctx, &workflowservice.RespondActivityTaskCompletedByIdRequest{
				Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: tc.first,
			})
			require.NoError(t, err)
			_, err = client.ResetActivityExecution(ctx, &workflowservice.ResetActivityExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: started.GetRunId(), ActivityId: tc.second,
			})
			require.NoError(t, err)
			task, err := client.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: tv.TaskQueue(), Identity: tv.WorkerIdentity(),
			})
			require.NoError(t, err)
			require.Equal(t, tc.second, task.GetActivityId())
			if tc.second == "chasm" {
				_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
					Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
				})
				require.NoError(t, err)
			}
			_, err = client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
				Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(),
				Failure: &failurepb.Failure{Message: strings.Repeat(tc.second, 300),
					FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{}}},
			})
			require.NoError(t, err)
			description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), Execution: execution,
			})
			require.NoError(t, err)
			require.Len(t, description.GetPendingActivities(), 1)
			require.Equal(t, strings.Repeat(tc.second, 300), description.GetPendingActivities()[0].GetLastFailure().GetMessage(),
				"closing and resetting activities must release the retained-failure budget")
		})
	}
}

func requireNoHandoffHistoryFields(t *testing.T, message proto.Message) {
	t.Helper()
	fields := message.ProtoReflect().Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		require.NotContains(t, string(fields.Get(i).Name()), "handoff")
	}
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
				attrs := a.terminalEvent().GetActivityTaskCanceledEventAttributes()
				require.NotNil(t, attrs)
				require.Equal(t, identity, attrs.GetIdentity())
				requireNoHandoffHistoryFields(t, attrs)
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
				attrs := a.terminalEvent().GetActivityTaskFailedEventAttributes()
				require.NotNil(t, attrs)
				require.Equal(t, identity, attrs.GetIdentity())
				requireNoHandoffHistoryFields(t, attrs)
			}
			description, err := env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
			})
			require.NoError(t, err)
			require.Empty(t, description.GetPendingActivities(), "terminal WFA handoff metadata must not remain in pending activities")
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
			history := env.RequireHistoryWithT(t, execution)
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
					historytasks.CategoryTransfer,
					env.NamespaceID().String(),
					a.workflowID,
					a.runID,
					func(recorded testcore.RecordedTask) bool {
						switch transfer := recorded.Task.(type) {
						case *historytasks.ChasmTask:
							path := transfer.Info.GetPath()
							return len(path) > 1 && path[0] == "Activities"
						case *historytasks.ActivityTask:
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

	s.Run("ForceCompleteByIDBeforePickup", func(s *ActivityTestSuite) {
		t := s.T()
		env := testcore.NewEnv(t)
		env.OverrideDynamicConfig(dynamicconfig.EnableChasm, true)
		env.OverrideDynamicConfig(dynamicconfig.WorkflowActivityHandoffEnabled, true)
		env.OverrideDynamicConfig(chasmactivity.Enabled, false)
		ctx, client, tv := s.Context(), env.FrontendClient(), env.Tv()
		wf := startWorkflow(s, env)
		task := wf.pollWorkflow()
		_, err := client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace().String(), TaskToken: task.GetTaskToken(), Identity: tv.WorkerIdentity(), Commands: []*commandpb.Command{wf.scheduleActivity}})
		require.NoError(t, err)
		result := payloads.EncodeString("done")
		_, err = client.RespondActivityTaskCompletedById(ctx, &workflowservice.RespondActivityTaskCompletedByIdRequest{Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: wf.runID, ActivityId: tv.ActivityID(), Result: result, Identity: tv.ClientIdentity()})
		require.NoError(t, err)
		description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID}})
		require.NoError(t, err)
		require.Empty(t, description.GetPendingActivities())
		finishWorkflow(s, env, wf.runID, wf.pollWorkflow(), result, 1, "")
	})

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
		bulkOperators            bool
		bulkByType               bool
		updatePriority           bool
		deprecatedIDOperators    bool
	}{
		{name: "CompleteWithTaskToken"},
		{name: "RestoredPriorityOnDispatch", restorePriority: true},
		{name: "EnableAfterWorkflowStartWithoutChasmRoot", enableAfterWorkflowStart: true},
		{name: "MixedOwnerBulkOperators", enableAfterWorkflowStart: true, bulkOperators: true},
		{name: "MixedOwnerBulkTypeOperators", enableAfterWorkflowStart: true, bulkOperators: true, bulkByType: true},
		{name: "UpdatedPriorityOnDispatch", updatePriority: true},
		{name: "DeprecatedIDOperators", deprecatedIDOperators: true},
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
				if testCase.bulkOperators {
					execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID}
					_, err = client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
						Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: wf.runID, ActivityId: originalActivityTask.GetActivityId(),
						ActivityOptions: &activitypb.ActivityOptions{HandoffOptions: &activitypb.HandoffOptions{}},
						UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"handoff_options"}}, RequestId: "reject-legacy-opt-in",
					})
					require.ErrorAs(t, err, new(*serviceerror.InvalidArgument), "an existing legacy activity cannot migrate to CHASM")
					_, err = client.PauseActivity(ctx, &workflowservice.PauseActivityRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity: &workflowservice.PauseActivityRequest_Type{Type: tv.ActivityType().GetName()},
						Identity: tv.WorkerIdentity(), Reason: "operator requested pause", RequestId: "bulk-pause",
					})
					require.NoError(t, err)
					description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.Contains(t, []enumspb.PendingActivityState{enumspb.PENDING_ACTIVITY_STATE_PAUSED, enumspb.PENDING_ACTIVITY_STATE_PAUSE_REQUESTED}, info.GetState())
						require.Equal(t, tv.WorkerIdentity(), info.GetPauseInfo().GetManual().GetIdentity())
						require.Equal(t, "operator requested pause", info.GetPauseInfo().GetManual().GetReason())
					}
					// A rejected mixed-owner request must not persist a partial unpause.
					_, err = client.UnpauseActivity(ctx, &workflowservice.UnpauseActivityRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity: &workflowservice.UnpauseActivityRequest_Type{Type: tv.ActivityType().GetName()},
						Identity: tv.WorkerIdentity(), ResetAttempts: true,
					})
					require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.True(t, info.GetPaused(), "a rejected bulk unpause must not partially commit")
					}
					resetMetrics := env.StartNamespaceMetricCapture()
					resetRequest := &workflowservice.ResetActivityRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity:   &workflowservice.ResetActivityRequest_MatchAll{MatchAll: true},
						KeepPaused: true, Identity: tv.WorkerIdentity(),
					}
					if testCase.bulkByType {
						resetRequest.Activity = &workflowservice.ResetActivityRequest_Type{Type: tv.ActivityType().GetName()}
					}
					_, err = client.ResetActivity(ctx, resetRequest)
					require.NoError(t, err)
					resets := resetMetrics.Metric(metrics.ActivityReset.Name())
					require.Len(t, resets, 2, "bulk reset must record one operation for each owner")
					for _, reset := range resets {
						require.EqualValues(t, 1, reset.Value)
					}
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.True(t, info.GetPaused(), "bulk reset with keep-paused must preserve each pause")
					}
					heartbeat, err := client.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{
						Namespace: env.Namespace().String(), TaskToken: originalActivityTask.GetTaskToken(),
					})
					require.NoError(t, err)
					require.True(t, heartbeat.GetActivityReset(), "bulk reset must reach the running mutable-state activity")
					// A match-all update must reach both persisted owners in the same workflow.
					updateRequest := &workflowservice.UpdateActivityOptionsRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity:        &workflowservice.UpdateActivityOptionsRequest_MatchAll{MatchAll: true},
						ActivityOptions: &activitypb.ActivityOptions{HeartbeatTimeout: durationpb.New(30 * time.Second)},
						UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}},
					}
					if testCase.bulkByType {
						updateRequest.Activity = &workflowservice.UpdateActivityOptionsRequest_Type{Type: tv.ActivityType().GetName()}
					}
					_, err = client.UpdateActivityOptions(ctx, updateRequest)
					require.NoError(t, err)
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.Equal(t, 30*time.Second, info.GetActivityOptions().GetHeartbeatTimeout().AsDuration(), info.GetActivityId())
						require.True(t, info.GetPaused())
					}
					restoreRequest := &workflowservice.UpdateActivityOptionsRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity: &workflowservice.UpdateActivityOptionsRequest_MatchAll{MatchAll: true}, RestoreOriginal: true,
					}
					if testCase.bulkByType {
						restoreRequest.Activity = &workflowservice.UpdateActivityOptionsRequest_Type{Type: tv.ActivityType().GetName()}
					}
					_, err = client.UpdateActivityOptions(ctx, restoreRequest)
					require.NoError(t, err)
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.Zero(t, info.GetActivityOptions().GetHeartbeatTimeout().AsDuration(), "restore must apply to both owners")
						if info.GetActivityId() == tv.ActivityID() {
							require.NotNil(t, info.GetActivityOptions().GetHandoffOptions())
						} else {
							require.Nil(t, info.GetActivityOptions().GetHandoffOptions())
						}
					}
					env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
						Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false,
					}})
					priorityUpdate, err := client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
						Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: wf.runID, ActivityId: tv.ActivityID(),
						ActivityOptions: &activitypb.ActivityOptions{Priority: &commonpb.Priority{PriorityKey: 2}},
						UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"priority"}}, RequestId: "update-priority",
					})
					require.NoError(t, err)
					require.EqualValues(t, 2, priorityUpdate.GetActivityOptions().GetPriority().GetPriorityKey())
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						if info.GetActivityId() == tv.ActivityID() {
							require.EqualValues(t, 2, info.GetActivityOptions().GetPriority().GetPriorityKey())
						} else {
							require.Equal(t, activityAttributes.GetPriority().GetPriorityKey(), info.GetActivityOptions().GetPriority().GetPriorityKey(), "ID selection must not update the other owner")
						}
					}
					priorityRestore, err := client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{
						Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: wf.runID, ActivityId: tv.ActivityID(),
						RestoreOriginal: true, RequestId: "restore-priority",
					})
					require.NoError(t, err)
					require.Equal(t, activityAttributes.GetPriority().GetPriorityKey(), priorityRestore.GetActivityOptions().GetPriority().GetPriorityKey())
					env.GetTestCluster().OverrideDynamicConfig(t, dynamicconfig.WorkflowActivityHandoffEnabled, []dynamicconfig.ConstrainedValue{{
						Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: true,
					}})
					_, err = client.UnpauseActivity(ctx, &workflowservice.UnpauseActivityRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity: &workflowservice.UnpauseActivityRequest_Type{Type: tv.ActivityType().GetName()},
						Identity: tv.WorkerIdentity(),
					})
					require.NoError(t, err)
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.False(t, info.GetPaused(), "bulk unpause must resume both owners")
					}
					_, err = client.PauseActivity(ctx, &workflowservice.PauseActivityRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity: &workflowservice.PauseActivityRequest_Type{Type: tv.ActivityType().GetName()},
					})
					require.NoError(t, err)
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.True(t, info.GetPaused(), "bulk pause must pause both owners before unpause-all")
					}
					_, err = client.UnpauseActivity(ctx, &workflowservice.UnpauseActivityRequest{
						Namespace: env.Namespace().String(), Execution: execution,
						Activity: &workflowservice.UnpauseActivityRequest_UnpauseAll{UnpauseAll: true},
					})
					require.NoError(t, err)
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
						Namespace: env.Namespace().String(), Execution: execution,
					})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 2)
					for _, info := range description.GetPendingActivities() {
						require.False(t, info.GetPaused(), "unpause-all must resume both owners")
					}
				}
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

			if testCase.deprecatedIDOperators {
				execution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID}
				_, err = client.PauseActivity(ctx, &workflowservice.PauseActivityRequest{
					Namespace: env.Namespace().String(), Execution: execution, Activity: &workflowservice.PauseActivityRequest_Id{Id: tv.ActivityID()},
				})
				require.NoError(t, err)
				description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{Namespace: env.Namespace().String(), Execution: execution})
				require.NoError(t, err)
				require.Len(t, description.GetPendingActivities(), 1)
				require.True(t, description.GetPendingActivities()[0].GetPaused())
				for _, flags := range []struct{ attempts, heartbeat bool }{{true, false}, {false, true}} {
					_, err = client.UnpauseActivity(ctx, &workflowservice.UnpauseActivityRequest{
						Namespace: env.Namespace().String(), Execution: execution, Activity: &workflowservice.UnpauseActivityRequest_Id{Id: tv.ActivityID()}, ResetAttempts: flags.attempts, ResetHeartbeat: flags.heartbeat,
					})
					require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
					description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{Namespace: env.Namespace().String(), Execution: execution})
					require.NoError(t, err)
					require.Len(t, description.GetPendingActivities(), 1)
					require.True(t, description.GetPendingActivities()[0].GetPaused())
				}
				_, err = client.UnpauseActivity(ctx, &workflowservice.UnpauseActivityRequest{Namespace: env.Namespace().String(), Execution: execution, Activity: &workflowservice.UnpauseActivityRequest_Id{Id: tv.ActivityID()}})
				require.NoError(t, err)
				resetMetrics := env.StartNamespaceMetricCapture()
				_, err = client.ResetActivity(ctx, &workflowservice.ResetActivityRequest{Namespace: env.Namespace().String(), Execution: execution, Activity: &workflowservice.ResetActivityRequest_Id{Id: tv.ActivityID()}})
				require.NoError(t, err)
				require.Len(t, resetMetrics.Metric(metrics.ActivityReset.Name()), 1)
				_, err = client.UpdateActivityOptions(ctx, &workflowservice.UpdateActivityOptionsRequest{Namespace: env.Namespace().String(), Execution: execution, Activity: &workflowservice.UpdateActivityOptionsRequest_Id{Id: tv.ActivityID()}, ActivityOptions: &activitypb.ActivityOptions{HeartbeatTimeout: durationpb.New(30 * time.Second)}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"heartbeat_timeout"}}})
				require.NoError(t, err)
				description, err = client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{Namespace: env.Namespace().String(), Execution: execution})
				require.NoError(t, err)
				require.Len(t, description.GetPendingActivities(), 1)
				require.False(t, description.GetPendingActivities()[0].GetPaused())
				require.Equal(t, 30*time.Second, description.GetPendingActivities()[0].GetActivityOptions().GetHeartbeatTimeout().AsDuration())
			}
			if testCase.updatePriority {
				_, err = client.UpdateActivityExecutionOptions(ctx, &workflowservice.UpdateActivityExecutionOptionsRequest{Namespace: env.Namespace().String(), WorkflowId: tv.WorkflowID(), RunId: wf.runID, ActivityId: tv.ActivityID(), ActivityOptions: &activitypb.ActivityOptions{Priority: &commonpb.Priority{PriorityKey: 2}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"priority"}}, RequestId: "priority-before-pickup"})
				require.NoError(t, err)
				activityAttributes.Priority.PriorityKey = 2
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
				_, err := client.RecordActivityTaskHeartbeat(ctx, &workflowservice.RecordActivityTaskHeartbeatRequest{
					Namespace: env.Namespace().String(),
					TaskToken: staleToken,
					Details:   activityRecordedHeartbeatDetails,
				})
				require.NoError(t, err)

				_, err = client.RespondActivityTaskFailed(ctx, &workflowservice.RespondActivityTaskFailedRequest{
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
				protorequire.ProtoEqual(t, activityRecordedHeartbeatDetails, activityTask.GetHeartbeatDetails())

				// A second copy of the heartbeat can push the workflow over its mutable state size limit.
				infos := reloadWorkflow().GetDatabaseMutableState().GetActivityInfos()
				require.Len(t, infos, 1)
				for _, info := range infos {
					require.Nil(t, info.GetLastHeartbeatDetails())
					require.Nil(t, info.GetLastHeartbeatUpdateTime())
				}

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

			var beforeHandoff *workflowservice.GetWorkflowExecutionHistoryResponse
			if testCase.name == "CompleteWithTaskToken" {
				beforeHandoff, err = client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: env.Namespace().String(), Execution: activityTask.GetWorkflowExecution()})
				require.NoError(t, err)
			}
			_, err = client.RespondActivityTaskHandoff(ctx, &workflowservice.RespondActivityTaskHandoffRequest{
				Namespace: env.Namespace().String(),
				TaskToken: activityTask.GetTaskToken(),
			})
			require.NoError(t, err)
			if beforeHandoff != nil {
				afterHandoff, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: env.Namespace().String(), Execution: activityTask.GetWorkflowExecution()})
				require.NoError(t, err)
				protorequire.ProtoEqual(t, beforeHandoff.GetHistory(), afterHandoff.GetHistory())
			}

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
			description, err := client.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(),
				Execution: &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: wf.runID},
			})
			require.NoError(t, err)
			require.Empty(t, description.GetPendingActivities(), "completed activity must not remain in the workflow's pending activities")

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
				history := &historypb.History{Events: env.RequireHistoryWithT(t, execution)}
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
						&historypb.History{Events: env.RequireHistoryWithT(t, execution)},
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

		history := env.RequireHistoryWithT(t, execution)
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
			&historypb.History{Events: env.RequireHistoryWithT(t, execution)},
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
		history := env.RequireHistoryWithT(t, execution)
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
			historytasks.CategoryTransfer,
			env.NamespaceID().String(),
			execution.GetWorkflowId(),
			execution.GetRunId(),
			func(recorded testcore.RecordedTask) bool {
				switch transfer := recorded.Task.(type) {
				case *historytasks.ChasmTask:
					path := transfer.Info.GetPath()
					return len(path) > 1 && path[0] == "Activities"
				case *historytasks.ActivityTask:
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
		}, await.Timeout(activityDriverTimeout), await.PollFixed(activityDriverPollInterval))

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
		}, await.Timeout(activityDriverTimeout), await.PollFixed(activityDriverPollInterval))

		finishWorkflow(s, env, wf.runID, wf.pollWorkflow(), result, 1, "")
	})

	s.Run("NoDuplicateActivityData", func(s *ActivityTestSuite) {
		t := s.T()
		env := newActivityParityEnv(t)
		client := env.FrontendClient()
		ns := env.Namespace().String()

		const (
			activityError = "activity-policy-exclusion"
			handoffError  = "handoff-policy-exclusion"
			controlQueue  = "handoff-worker-control-queue"
			reason        = "manual-pause-reason"
			pauseID       = "manual-pause-request-id"
		)

		cfg := activityConfig{
			NonRetryableErrorTypes: []string{activityError},
			HandoffOptions: &activitypb.HandoffOptions{
				RetryPolicy: &commonpb.RetryPolicy{NonRetryableErrorTypes: []string{handoffError}},
			},
		}
		a := newWFADriver(t, env, cfg).driveTrace(t, nil)

		task, err := client.PollActivityTaskQueue(a.testContext(), &workflowservice.PollActivityTaskQueueRequest{
			Namespace:              ns,
			TaskQueue:              &taskqueuepb.TaskQueue{Name: a.taskQueue},
			WorkerControlTaskQueue: controlQueue,
		})
		require.NoError(t, err)
		require.Equal(t, []string{activityError}, task.GetRetryPolicy().GetNonRetryableErrorTypes())
		require.Equal(t, []string{handoffError}, task.GetHandoffOptions().GetRetryPolicy().GetNonRetryableErrorTypes())

		_, err = client.PauseActivityExecution(a.testContext(), &workflowservice.PauseActivityExecutionRequest{
			Namespace:  ns,
			WorkflowId: a.workflowID,
			RunId:      a.runID,
			ActivityId: a.activityID,
			RequestId:  pauseID,
			Reason:     reason,
		})
		require.NoError(t, err)

		storedState := func() []byte {
			t.Helper()
			response, err := env.AdminClient().DescribeMutableState(a.testContext(), &adminservice.DescribeMutableStateRequest{
				Namespace: ns,
				Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
			})
			require.NoError(t, err)
			data, err := proto.Marshal(response.GetDatabaseMutableState())
			require.NoError(t, err)
			return data
		}

		// Count distinct values across the workflow and child, including serialized CHASM nodes.
		paused := storedState()
		for _, value := range []string{activityError, handoffError, controlQueue, reason, pauseID} {
			require.Equal(t, 1, bytes.Count(paused, []byte(value)), "stored copies of %q", value)
		}

		require.NoError(t, a.rpc(t, model.Unpause))
		require.False(t, bytes.Contains(storedState(), []byte(reason)), "unpause must release the pause reason")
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
		}, await.Timeout(activityDriverTimeout), await.PollFixed(activityDriverPollInterval))

		a.driveEvent(t, model.ScheduleToCloseElapses)
		timedOut := a.terminalEvent().GetActivityTaskTimedOutEventAttributes()
		require.Zero(t, timedOut.GetStartedEventId(), "the timeout must not reference a start for an unpicked retry")

		execution := &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID}
		history := env.RequireHistoryWithT(t, execution)
		require.False(t, slices.ContainsFunc(history, func(event *historypb.HistoryEvent) bool {
			started := event.GetActivityTaskStartedEventAttributes()
			return started.GetScheduledEventId() == a.scheduledEventID && started.GetAttempt() == 2
		}), "history must not record a start for the unpicked retry")
	})

	s.Run("WorkerPrincipalOnlyInHistory", func(s *ActivityTestSuite) {
		t := s.T()
		env := newActivityParityEnv(
			t,
			testcore.WithDedicatedCluster(),
			testcore.WithDynamicConfig(dynamicconfig.EnablePrincipalPropagation, true),
			testcore.WithDynamicConfig(dynamicconfig.EnableStandaloneActivityPrincipalPropagation, true),
		)

		principal := &commonpb.Principal{Type: "jwt", Name: "worker-subject"}
		env.SetOnAuthorize(func(context.Context, *authorization.Claims, *authorization.CallTarget) (authorization.Result, error) {
			return authorization.Result{Decision: authorization.DecisionAllow, Principal: principal}, nil
		})

		cfg := activityConfig{HandoffOptions: &activitypb.HandoffOptions{}}
		a := newWFADriver(t, env, cfg).driveTrace(t, []model.Event{model.Poll})
		path := "Activities$" + strconv.FormatInt(a.scheduledEventID, 10) + "$LastAttempt"
		checkStoredWorker := func(identity string) {
			t.Helper()

			state, err := env.AdminClient().DescribeMutableState(
				a.testContext(),
				&adminservice.DescribeMutableStateRequest{
					Namespace: env.Namespace().String(),
					Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
				},
			)
			require.NoError(t, err)

			node := state.GetDatabaseMutableState().GetChasmNodes()[path]
			require.NotNil(t, node)

			var attempt activitystatepb.ActivityAttemptState
			require.NoError(t, serialization.Decode(node.GetData(), &attempt))
			require.Equal(t, identity, attempt.GetLastWorkerIdentity())
			require.Nil(t, attempt.GetLastWorkerPrincipal())
		}
		checkStoredWorker(env.Tv().WorkerIdentity())

		_, err := env.FrontendClient().RespondActivityTaskHandoff(
			a.testContext(),
			&workflowservice.RespondActivityTaskHandoffRequest{
				Namespace: env.Namespace().String(),
				TaskToken: a.taskResponse().GetTaskToken(),
				Identity:  "handoff-worker",
			},
		)
		require.NoError(t, err)
		checkStoredWorker("handoff-worker")

		require.NoError(t, a.rpc(t, model.Complete))
		protorequire.ProtoEqual(t, principal, a.terminalEvent().GetPrincipal())
	})
}

func (s *ActivityTestSuite) TestWorkflowUnpausePreservesActivityResetJitter() {
	for _, tc := range []struct {
		name    string
		handoff *activitypb.HandoffOptions
	}{
		{name: "MutableState"},
		{name: "CHASM", handoff: &activitypb.HandoffOptions{}},
	} {
		s.Run(tc.name, func(s *ActivityTestSuite) {
			t := s.T()
			env := newActivityParityEnv(t, testcore.WithDynamicConfig(dynamicconfig.WorkflowPauseEnabled, true))
			a := newWFADriver(t, env, activityConfig{MaxAttempts: 3, HandoffOptions: tc.handoff}).driveTrace(t, nil)
			client := env.FrontendClient()
			_, err := client.PauseWorkflowExecution(a.testContext(), &workflowservice.PauseWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: uuid.NewString(),
			})
			s.NoError(err)

			loadDispatchTime := func() time.Time {
				t.Helper()
				state, err := env.AdminClient().DescribeMutableState(a.testContext(), &adminservice.DescribeMutableStateRequest{
					Namespace: env.Namespace().String(), Execution: &commonpb.WorkflowExecution{WorkflowId: a.workflowID, RunId: a.runID},
				})
				s.NoError(err)
				if tc.handoff == nil {
					for _, info := range state.GetDatabaseMutableState().GetActivityInfos() {
						if info.GetActivityId() == a.activityID {
							s.NotNil(info.GetScheduledTime())
							return info.GetScheduledTime().AsTime()
						}
					}
					t.Fatal("Mutable State Workflow Activity record not found")
					return time.Time{}
				}
				var attempt *activitystatepb.ActivityAttemptState
				for path, node := range state.GetDatabaseMutableState().GetChasmNodes() {
					if strings.HasPrefix(path, "Activities$") && strings.HasSuffix(path, "$LastAttempt") {
						s.Nil(attempt, "expected exactly one Workflow Activity attempt")
						attempt = &activitystatepb.ActivityAttemptState{}
						s.NoError(serialization.Decode(node.GetData(), attempt))
					}
				}
				s.NotNil(attempt, "CHASM Workflow Activity attempt must be persisted")
				s.NotNil(attempt.GetDispatchTime())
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
				s.NoError(err)
				dispatchTime = loadDispatchTime()
				if time.Until(dispatchTime) > time.Minute {
					break
				}
			}
			s.Greater(time.Until(dispatchTime), time.Minute, "Activity reset must select a future dispatch time")
			description, err := env.SdkClient().DescribeWorkflow(a.testContext(), a.workflowID, a.runID)
			s.NoError(err)
			s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED, description.Status)
			s.Equal(enumspb.PENDING_ACTIVITY_STATE_SCHEDULED, a.pendingActivityInfo(t).GetState())

			_, err = client.UnpauseWorkflowExecution(a.testContext(), &workflowservice.UnpauseWorkflowExecutionRequest{
				Namespace: env.Namespace().String(), WorkflowId: a.workflowID, RunId: a.runID, RequestId: uuid.NewString(),
			})
			s.NoError(err)
			s.Equal(dispatchTime, loadDispatchTime(), "Workflow unpause must retain the Activity reset dispatch time")
			pollCtx, cancel := context.WithTimeout(a.testContext(), 10*time.Second)
			defer cancel()
			task, err := client.PollActivityTaskQueue(pollCtx, &workflowservice.PollActivityTaskQueueRequest{
				Namespace: env.Namespace().String(), TaskQueue: &taskqueuepb.TaskQueue{Name: a.taskQueue}, Identity: "activity-reset-jitter-test",
			})
			if err != nil {
				s.Equal(codes.DeadlineExceeded, status.Code(err))
				return
			}
			s.Empty(task.GetTaskToken(), "Worker must not pick up Workflow Activity before its reset dispatch time")
		})
	}
}

type corruptRefreshCapture struct {
	armed        atomic.Bool
	loaded       atomic.Bool
	legacyWrites atomic.Int64
	workflowID   string
	runID        string
	scheduledID  int64
}

type corruptRefreshFactory struct {
	persistenceclient.Factory
	capture *corruptRefreshCapture
}

func (f *corruptRefreshFactory) NewExecutionManager() (persistence.ExecutionManager, error) {
	manager, err := f.Factory.NewExecutionManager()
	if err != nil {
		return nil, err
	}
	return &corruptRefreshManager{ExecutionManager: manager, capture: f.capture}, nil
}

type corruptRefreshManager struct {
	persistence.ExecutionManager
	capture *corruptRefreshCapture
}

// GetWorkflowExecution injects corruption on reload without modifying the persisted row.
func (m *corruptRefreshManager) GetWorkflowExecution(ctx context.Context, request *persistence.GetWorkflowExecutionRequest) (*persistence.GetWorkflowExecutionResponse, error) {
	response, err := m.ExecutionManager.GetWorkflowExecution(ctx, request)
	if err != nil || !m.capture.armed.Load() || request.WorkflowID != m.capture.workflowID || request.RunID != m.capture.runID {
		return response, err
	}
	response.State = proto.CloneOf(response.State)
	for encoded, node := range response.State.ChasmNodes {
		path, decodeErr := chasm.DefaultPathEncoder.Decode(encoded)
		if decodeErr == nil && len(path) == 2 && path[0] == "Activities" && path[1] == strconv.FormatInt(m.capture.scheduledID, 10) {
			node.GetMetadata().GetComponentAttributes().TypeId = ^uint32(0)
			m.capture.loaded.Store(true)
		}
	}
	return response, nil
}

func (m *corruptRefreshManager) recordLegacyTasks(workflowID string, batch map[historytasks.Category][]historytasks.Task) {
	if !m.capture.armed.Load() || workflowID != m.capture.workflowID {
		return
	}
	for _, task := range batch[historytasks.CategoryTransfer] {
		if activityTask, ok := task.(*historytasks.ActivityTask); ok && activityTask.ScheduledEventID == m.capture.scheduledID {
			m.capture.legacyWrites.Add(1)
		}
	}
	for _, task := range batch[historytasks.CategoryTimer] {
		if retry, ok := task.(*historytasks.ActivityRetryTimerTask); ok && retry.EventID == m.capture.scheduledID {
			m.capture.legacyWrites.Add(1)
		}
	}
}

func (m *corruptRefreshManager) UpdateWorkflowExecution(ctx context.Context, request *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
	response, err := m.ExecutionManager.UpdateWorkflowExecution(ctx, request)
	if err == nil {
		m.recordLegacyTasks(request.UpdateWorkflowMutation.ExecutionInfo.GetWorkflowId(), request.UpdateWorkflowMutation.Tasks)
	}
	return response, err
}

func (m *corruptRefreshManager) AddHistoryTasks(ctx context.Context, request *persistence.AddHistoryTasksRequest) error {
	err := m.ExecutionManager.AddHistoryTasks(ctx, request)
	if err == nil {
		m.recordLegacyTasks(request.WorkflowID, request.Tasks)
	}
	return err
}

func (s *ActivityTestSuite) TestTaskRefreshWithCorruptChasmActivity() {
	t := s.T()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	capture := &corruptRefreshCapture{}
	provider := func(p persistenceclient.NewFactoryParams) persistenceclient.Factory {
		base := servertemporal.PersistenceFactoryProvider()(p)
		if p.ServiceName != primitives.HistoryService {
			return base
		}
		return &corruptRefreshFactory{Factory: base, capture: capture}
	}
	cluster, err := testcore.NewTestClusterFactory().NewCluster(t, &testcore.TestClusterConfig{
		HistoryConfig: testcore.HistoryConfig{NumHistoryShards: 1},
		WorkerConfig:  testcore.WorkerConfig{DisableWorker: true},
		DynamicConfigOverrides: map[dynamicconfig.Key]any{
			dynamicconfig.EnableChasm.Key():                    true,
			dynamicconfig.EnableTransitionHistory.Key():        true,
			dynamicconfig.WorkflowActivityHandoffEnabled.Key(): true,
		},
		AdditionalServerOptions: []servertemporal.ServerOption{servertemporal.WithPersistenceFactoryProvider(provider)},
	}, log.NewNoopLogger())
	s.NoError(err)
	defer func() { s.NoError(cluster.TearDownCluster()) }()
	client := cluster.FrontendClient()
	ns := "corrupt-refresh-" + uuid.NewString()
	_, err = client.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	s.NoError(err)
	await.Require(ctx, t, func(t *await.T) {
		_, err := client.DescribeNamespace(t.Context(), &workflowservice.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, err)
	}, await.Timeout(10*time.Second), await.PollFixed(200*time.Millisecond))
	workflowID := "corrupt-refresh-" + uuid.NewString()
	workflowQueue := &taskqueuepb.TaskQueue{Name: workflowID + "-workflow"}
	started, err := client.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: workflowID, WorkflowType: &commonpb.WorkflowType{Name: "corrupt-refresh"},
		TaskQueue: workflowQueue, RequestId: uuid.NewString(),
	})
	s.NoError(err)
	wft, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: workflowQueue})
	s.NoError(err)
	_, err = client.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, TaskToken: wft.GetTaskToken(), Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId: "chasm", ActivityType: &commonpb.ActivityType{Name: "chasm"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: workflowID + "-activity"},
				StartToCloseTimeout: durationpb.New(time.Hour), HandoffOptions: &activitypb.HandoffOptions{},
			}},
		}},
	})
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: started.GetRunId()}
	history, err := client.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution})
	s.NoError(err)
	for _, event := range history.GetHistory().GetEvents() {
		if event.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
			capture.scheduledID = event.GetEventId()
		}
	}
	s.Positive(capture.scheduledID)
	state, err := cluster.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: ns, Execution: execution})
	s.NoError(err)
	s.Contains(state.GetDatabaseMutableState().GetChasmNodes(), "Activities#"+strconv.FormatInt(capture.scheduledID, 10))
	nsInfo, err := client.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	s.NoError(err)
	capture.workflowID, capture.runID = workflowID, started.GetRunId()
	capture.armed.Store(true)
	_, err = cluster.AdminClient().CloseShard(ctx, &adminservice.CloseShardRequest{ShardId: 1})
	s.NoError(err)
	_, err = cluster.AdminClient().RefreshWorkflowTasks(ctx, &adminservice.RefreshWorkflowTasksRequest{
		NamespaceId: nsInfo.GetNamespaceInfo().GetId(), Execution: execution, ArchetypeId: chasm.WorkflowArchetypeID,
	})
	s.True(capture.loaded.Load(), "the refresh must read the damaged child")
	s.Zero(capture.legacyWrites.Load(), "refresh must not create legacy dispatch or retry tasks for the CHASM activity; refresh error: %v", err)
	s.ErrorAs(err, new(*serviceerror.Internal))
	s.ErrorContains(err, "load workflow activity for recovery")
}
