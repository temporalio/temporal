package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	activitypb "go.temporal.io/api/activity/v1"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	workerpb "go.temporal.io/api/worker/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	chasmworker "go.temporal.io/server/chasm/lib/worker"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testcontext"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	workerLease = 2 * time.Second
	// Long enough that only the worker lease can end an attempt during the test.
	activityStartToClose = 5 * time.Minute
)

type workerHeartbeatSuite struct {
	parallelsuite.Suite[*workerHeartbeatSuite]
}

func TestWorkerHeartbeat(t *testing.T) {
	parallelsuite.Run(t, &workerHeartbeatSuite{})
}

func (s *workerHeartbeatSuite) TestLiveWorkerKeepsActivities() {
	t := s.T()
	env := newWorkerHeartbeatEnv(t)
	worker, otherWorker := env.Tv().WorkerInstanceKey(), env.Tv().WorkerIdentity()
	workflowTask, standaloneTask := env.pollActivities(worker)
	ack := env.heartbeat(worker, 1, nil, workflowTask.GetTaskToken(), standaloneTask.GetTaskToken())

	// Another worker polling while the first one is healthy gets nothing.
	otherPoll := make(chan error, 1)
	go func() {
		response, err := env.poll(otherWorker, 3*workerLease)
		if err == nil && len(response.GetTaskToken()) > 0 {
			err = fmt.Errorf("%s got activity %s attempt %d", otherWorker, response.GetActivityId(), response.GetAttempt())
		}
		otherPoll <- err
	}()
	healthyUntil := time.Now().Add(3 * workerLease)
	for version := int64(2); time.Now().Before(healthyUntil); version++ {
		time.Sleep(workerLease / 4)
		ack = env.heartbeat(worker, version, ack)
	}
	require.NoError(t, await.Rcv(t, otherPoll))

	require.EqualValues(t, 1, env.describeWorkflowActivity().GetAttempt())
	require.EqualValues(t, 1, env.describeStandaloneActivity().GetAttempt())
	env.completeActivities(worker, workflowTask, standaloneTask)
}

func (s *workerHeartbeatSuite) TestDeadWorkerActivitiesAreRescheduled() {
	t := s.T()
	env := newWorkerHeartbeatEnv(t)
	deadWorker, newWorker := env.Tv().WorkerInstanceKey(), env.Tv().WorkerIdentity()
	workflowTask, standaloneTask := env.pollActivities(deadWorker)
	env.heartbeat(deadWorker, 1, nil, workflowTask.GetTaskToken(), standaloneTask.GetTaskToken())
	lastHeartbeat := time.Now()

	// The first worker stops heartbeating and never finishes its attempts.
	workflowRetry, standaloneRetry := env.pollActivities(newWorker)
	require.Less(t, time.Since(lastHeartbeat), activityStartToClose/10)
	require.EqualValues(t, 2, workflowRetry.GetAttempt())
	require.EqualValues(t, 2, standaloneRetry.GetAttempt())

	workflowActivity := env.describeWorkflowActivity()
	require.EqualValues(t, 2, workflowActivity.GetAttempt())
	require.Equal(t, enumspb.TIMEOUT_TYPE_HEARTBEAT, workflowActivity.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
	standaloneActivity := env.describeStandaloneActivity()
	require.EqualValues(t, 2, standaloneActivity.GetAttempt())
	require.Equal(t, enumspb.TIMEOUT_TYPE_HEARTBEAT, standaloneActivity.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())

	env.completeActivities(newWorker, workflowRetry, standaloneRetry)
}

// workerHeartbeatEnv runs one workflow activity and one standalone activity on the same task queue.
type workerHeartbeatEnv struct {
	*testcore.TestEnv
	t               *testing.T
	workflowRunID   string
	standaloneID    string
	standaloneRunID string
}

func newWorkerHeartbeatEnv(t *testing.T) *workerHeartbeatEnv {
	env := &workerHeartbeatEnv{
		TestEnv: testcore.NewEnv(t,
			testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
			testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
			testcore.WithDynamicConfig(chasmworker.EnableDurableWorkerHeartbeats, true),
			testcore.WithDynamicConfig(chasmworker.MinWorkerHeartbeatTimeout, workerLease),
		),
		t: t,
	}
	ctx := testcontext.For(t)
	tv := env.Tv()
	env.standaloneID = tv.WithActivityIDNumber(2).ActivityID()
	retryPolicy := &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2}

	started, err := env.FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:    env.Namespace().String(),
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
		RequestId:    tv.Any().String(),
	})
	require.NoError(t, err)
	env.workflowRunID = started.GetRunId()
	_, err = env.TaskPoller().PollAndHandleWorkflowTask(tv, func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId:          tv.ActivityID(),
					ActivityType:        tv.ActivityType(),
					TaskQueue:           tv.TaskQueue(),
					StartToCloseTimeout: durationpb.New(activityStartToClose),
					RetryPolicy:         retryPolicy,
				},
			},
		}}}, nil
	}, taskpoller.WithContext(ctx))
	require.NoError(t, err)

	standalone, err := env.FrontendClient().StartActivityExecution(ctx, &workflowservice.StartActivityExecutionRequest{
		Namespace:           env.Namespace().String(),
		ActivityId:          env.standaloneID,
		ActivityType:        tv.ActivityType(),
		TaskQueue:           tv.TaskQueue(),
		StartToCloseTimeout: durationpb.New(activityStartToClose),
		RetryPolicy:         retryPolicy,
		RequestId:           tv.Any().String(),
	})
	require.NoError(t, err)
	env.standaloneRunID = standalone.GetRunId()
	return env
}

func (env *workerHeartbeatEnv) poll(worker string, timeout time.Duration) (*workflowservice.PollActivityTaskQueueResponse, error) {
	ctx, cancel := context.WithTimeout(testcontext.For(env.t), timeout)
	defer cancel()
	return env.FrontendClient().PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace:         env.Namespace().String(),
		TaskQueue:         env.Tv().TaskQueue(),
		Identity:          worker,
		WorkerInstanceKey: worker,
	})
}

func (env *workerHeartbeatEnv) pollActivities(worker string) (workflowTask, standaloneTask *workflowservice.PollActivityTaskQueueResponse) {
	t := env.t
	t.Helper()
	for range 2 {
		response, err := env.poll(worker, 30*time.Second)
		require.NoError(t, err)
		require.NotEmpty(t, response.GetTaskToken())
		if response.GetActivityId() == env.standaloneID {
			standaloneTask = response
		} else {
			workflowTask = response
		}
	}
	require.NotNil(t, workflowTask)
	require.NotNil(t, standaloneTask)
	return workflowTask, standaloneTask
}

// heartbeat reports tokens as new activities of worker and returns the acknowledgment.
func (env *workerHeartbeatEnv) heartbeat(worker string, version int64, lastAck []byte, tokens ...[]byte) []byte {
	t := env.t
	t.Helper()
	bindings := make([]*workerpb.TaskBinding, len(tokens))
	for i, token := range tokens {
		bindings[i] = &workerpb.TaskBinding{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: token}
	}
	groupKey := env.Tv().WorkflowID()
	response, err := env.FrontendClient().RecordWorkerHeartbeat(testcontext.For(t), &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace:        env.Namespace().String(),
		Identity:         worker,
		ResourceId:       "worker:" + groupKey,
		Version:          &workerpb.HeartbeatVersion{CurrentVersion: version, LastAckToken: lastAck},
		HeartbeatTimeout: durationpb.New(workerLease),
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
			WorkerInstanceKey: worker,
			WorkerIdentity:    worker,
			TaskQueue:         env.Tv().TaskQueue().GetName(),
			HostInfo:          &workerpb.WorkerHostInfo{WorkerGroupingKey: groupKey},
			ActivityInfo: &workerpb.WorkerActivityInfo{Report: &workerpb.WorkerActivityInfo_Delta{
				Delta: &workerpb.TaskBindingDelta{Bindings: bindings},
			}},
		}},
	})
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED, response.GetStatus())
	return response.GetAckToken()
}

func (env *workerHeartbeatEnv) describeWorkflowActivity() *workflowpb.PendingActivityInfo {
	t := env.t
	t.Helper()
	response, err := env.FrontendClient().DescribeWorkflowExecution(testcontext.For(t), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: env.Namespace().String(),
		Execution: &commonpb.WorkflowExecution{WorkflowId: env.Tv().WorkflowID(), RunId: env.workflowRunID},
	})
	require.NoError(t, err)
	require.Len(t, response.GetPendingActivities(), 1)
	return response.GetPendingActivities()[0]
}

func (env *workerHeartbeatEnv) describeStandaloneActivity() *activitypb.ActivityExecutionInfo {
	t := env.t
	t.Helper()
	response, err := env.FrontendClient().DescribeActivityExecution(testcontext.For(t), &workflowservice.DescribeActivityExecutionRequest{
		Namespace:          env.Namespace().String(),
		ActivityId:         env.standaloneID,
		RunId:              env.standaloneRunID,
		IncludeLastFailure: true,
	})
	require.NoError(t, err)
	return response.GetInfo()
}

// completeActivities completes both tasks, then checks that the workflow and the standalone activity completed.
func (env *workerHeartbeatEnv) completeActivities(worker string, workflowTask, standaloneTask *workflowservice.PollActivityTaskQueueResponse) {
	t := env.t
	t.Helper()
	ctx := testcontext.For(t)
	for _, task := range []*workflowservice.PollActivityTaskQueueResponse{workflowTask, standaloneTask} {
		_, err := env.FrontendClient().RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
			Namespace: env.Namespace().String(),
			Identity:  worker,
			TaskToken: task.GetTaskToken(),
		})
		require.NoError(t, err)
	}
	_, err := env.TaskPoller().PollAndHandleWorkflowTask(env.Tv(), taskpoller.CompleteWorkflowHandler, taskpoller.WithContext(ctx))
	require.NoError(t, err)
	require.NoError(t, env.SdkClient().GetWorkflow(ctx, env.Tv().WorkflowID(), env.workflowRunID).Get(ctx, nil))
	require.Equal(t, enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED, env.describeStandaloneActivity().GetStatus())
}

// TestWorkerHeartbeatDescribeWorker verifies that heartbeat updates remain
// available through DescribeWorker with and without durable heartbeats.
func TestWorkerHeartbeatDescribeWorker(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		enabled  bool
		groupKey string
	}{
		{name: "durable heartbeats enabled", enabled: true, groupKey: "group"},
		{name: "durable heartbeats disabled", groupKey: "group"},
		{name: "missing grouping key", enabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := testcore.NewEnv(t,
				testcore.WithDedicatedCluster(),
				testcore.WithWorkerService("delete namespace workflow"),
				testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true),
				testcore.WithDynamicConfig(dynamicconfig.WorkerHeartbeatsEnabled, true),
				testcore.WithDynamicConfig(chasmworker.EnableDurableWorkerHeartbeats, tc.enabled),
				testcore.WithDynamicConfig(chasmworker.MinWorkerHeartbeatTimeout, time.Minute),
			)
			heartbeat := &workerpb.WorkerHeartbeat{
				WorkerInstanceKey: "worker",
				WorkerIdentity:    "initial-identity",
				TaskQueue:         "worker-heartbeats",
				HostInfo:          &workerpb.WorkerHostInfo{WorkerGroupingKey: tc.groupKey},
			}
			request := &workflowservice.RecordWorkerHeartbeatRequest{
				Namespace:       env.Namespace().String(),
				WorkerHeartbeat: []*workerpb.WorkerHeartbeat{heartbeat},
			}
			_, err := env.FrontendClient().RecordWorkerHeartbeat(t.Context(), request)
			require.NoError(t, err)

			// A later heartbeat updates the worker information returned by DescribeWorker.
			heartbeat.WorkerIdentity = "updated-identity"
			_, err = env.FrontendClient().RecordWorkerHeartbeat(t.Context(), request)
			require.NoError(t, err)
			response, err := env.FrontendClient().DescribeWorker(t.Context(), &workflowservice.DescribeWorkerRequest{
				Namespace: env.Namespace().String(), WorkerInstanceKey: heartbeat.WorkerInstanceKey,
			})
			require.NoError(t, err)
			require.Equal(t, heartbeat.WorkerIdentity, response.GetWorkerInfo().GetWorkerHeartbeat().GetWorkerIdentity())
			require.Equal(t, heartbeat.TaskQueue, response.GetWorkerInfo().GetWorkerHeartbeat().GetTaskQueue())
		})
	}
}
