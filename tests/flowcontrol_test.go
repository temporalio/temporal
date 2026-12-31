package tests

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkactivity "go.temporal.io/sdk/activity"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	flowControlConcurrencyLimit = int32(5)
	flowControlTaskCount        = 50
	flowControlWorkerCount      = 10
)

type flowControlTestSuite struct {
	parallelsuite.Suite[*flowControlTestSuite]
}

func TestFlowControlTestSuite(t *testing.T) {
	parallelsuite.Run(t, &flowControlTestSuite{})
}

type concurrencyTracker struct {
	running atomic.Int32
	maximum atomic.Int32
	done    sync.WaitGroup
}

func newConcurrencyTracker(taskCount int) *concurrencyTracker {
	t := &concurrencyTracker{}
	t.done.Add(taskCount)
	return t
}

func (t *concurrencyTracker) run() {
	running := t.running.Add(1)
	// set t.maximum to max of running
	for maximum := t.maximum.Load(); running > maximum && !t.maximum.CompareAndSwap(maximum, running); maximum = t.maximum.Load() {
	}
	defer t.running.Add(-1)

	// take some time to simulate an activity
	time.Sleep(time.Duration(200+rand.IntN(800)) * time.Millisecond) //nolint:forbidigo
}

func (t *concurrencyTracker) execute() {
	t.run()
	t.done.Done()
}

func (t *concurrencyTracker) wait(timeout time.Duration) bool {
	return common.AwaitWaitGroup(&t.done, timeout)
}

func newRetryingActivity(
	tracker *concurrencyTracker,
	retryCount *atomic.Int32,
) func(context.Context) error {
	return func(ctx context.Context) error {
		tracker.run()
		if sdkactivity.GetInfo(ctx).Attempt == 1 && rand.IntN(2) == 0 {
			retryCount.Add(1)
			return errors.New("retry activity")
		}
		tracker.done.Done()
		return nil
	}
}

func (s *flowControlTestSuite) TestActivityTaskConcurrencyLimit() {
	env := s.newFlowControlEnv(
		// default pending activities limit is very low, raise it
		testcore.WithDynamicConfig(dynamicconfig.NumPendingActivitiesLimitError, flowControlTaskCount+1),
	)
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.scheduleWorkflowActivities(env, tv, flowControlTaskCount, time.Minute, nil)

	tracker := newConcurrencyTracker(flowControlTaskCount)
	activityType := tv.ActivityType().GetName()
	activityFn := func(context.Context) error {
		tracker.execute()
		return nil
	}
	workers := s.startActivityWorkers(env, taskQueue, activityType, activityFn)
	defer stopWorkers(workers)

	s.waitAndVerifyConcurrency(tracker)
}

// History saves the start of every activity, but Matching does not get the first response and has to ask again. The
// activities must keep their slots meanwhile, or they would exceed the limit or be dropped.
func (s *flowControlTestSuite) TestLostStartResponsesKeepSlots() {
	const activityCount = int(flowControlConcurrencyLimit * 2)

	env := s.newFlowControlEnv(
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingRecordTaskStartedRetryDelay, time.Second),
	)
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY)

	// Matching learns from a first activity that there are free slots. Before that it sync matches one activity only.
	var warm atomic.Bool
	var responsesLost, callerTimeouts atomic.Int32
	var lostRequests sync.Map
	env.InjectFailpoint(grpcfaults.UnaryCall.After(), testcore.OnEndpoint(historyservice.HistoryService_RecordActivityTaskStarted_FullMethodName)).
		CallWith(func(ctx context.Context, result grpcfaults.Result) error {
			if !warm.Load() || result.Err != nil {
				return nil
			}
			requestID := result.Request.(*historyservice.RecordActivityTaskStartedRequest).GetRequestId()
			if _, repeated := lostRequests.LoadOrStore(requestID, true); repeated {
				return nil
			}
			responsesLost.Add(1)
			<-ctx.Done()
			return ctx.Err()
		})
	env.InjectFailpoint(grpcfaults.UnaryCall.After(), testcore.OnEndpoint(matchingservice.MatchingService_AddActivityTask_FullMethodName)).
		CallWith(func(_ context.Context, result grpcfaults.Result) error {
			if common.IsContextDeadlineExceededErr(result.Err) {
				callerTimeouts.Add(1)
			}
			return nil
		})

	warmUpTracker := newConcurrencyTracker(1)
	tracker := newConcurrencyTracker(activityCount)
	activityFn := func(context.Context) error {
		if !warm.Load() {
			warmUpTracker.execute()
			return nil
		}
		tracker.execute()
		return nil
	}
	workers := s.startActivityWorkers(env, taskQueue, tv.ActivityType().GetName(), activityFn)
	defer stopWorkers(workers)
	s.Await(func(s *flowControlTestSuite) {
		resp, err := env.FrontendClient().DescribeTaskQueue(s.Context(), &workflowservice.DescribeTaskQueueRequest{
			Namespace:     env.Namespace().String(),
			TaskQueue:     tv.TaskQueue(),
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		})
		s.NoError(err)
		s.Len(resp.GetPollers(), 1) // all workers of a process have the same identity
	})

	s.scheduleWorkflowActivities(env, tv.WithWorkflowIDNumber(1), 1, time.Minute, nil)
	s.True(warmUpTracker.wait(30 * time.Second))
	warm.Store(true)

	s.scheduleWorkflowActivities(env, tv.WithWorkflowIDNumber(2), activityCount, time.Minute, nil)
	s.waitAndVerifyConcurrency(tracker)
	s.Equal(int32(activityCount), responsesLost.Load())
	s.Positive(callerTimeouts.Load(), "no activity was sync matched")
}

func (s *flowControlTestSuite) TestActivityTimeoutReleasesSlots() {
	const activityCount = int(flowControlConcurrencyLimit * 2)

	env := s.newFlowControlEnv()
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.scheduleWorkflowActivities(env, tv, activityCount, time.Second, nil)

	activitiesStarted := atomic.Int32{}
	unblockActivities := make(chan struct{})
	activityFn := func(context.Context) error {
		activitiesStarted.Add(1)
		<-unblockActivities
		return nil
	}
	workers := s.startActivityWorkers(env, taskQueue, tv.ActivityType().GetName(), activityFn)
	defer stopWorkers(workers)
	defer close(unblockActivities)

	s.AwaitTrue(
		func() bool { return activitiesStarted.Load() == int32(activityCount) },
		await.Timeout(10*time.Second),
		await.PollFixed(100*time.Millisecond),
	)
}

func (s *flowControlTestSuite) TestActivityRetriesReleaseAttemptSlots() {
	env := s.newFlowControlEnv(
		testcore.WithDynamicConfig(dynamicconfig.NumPendingActivitiesLimitError, flowControlTaskCount+1),
	)
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY)
	s.scheduleWorkflowActivities(env, tv, flowControlTaskCount, time.Minute, s.retryPolicy())

	tracker := newConcurrencyTracker(flowControlTaskCount)
	retryCount := atomic.Int32{}
	workers := s.startActivityWorkers(
		env,
		taskQueue,
		tv.ActivityType().GetName(),
		newRetryingActivity(tracker, &retryCount),
	)
	defer stopWorkers(workers)

	s.waitAndVerifyConcurrency(tracker)
	s.Positive(retryCount.Load())
}

func (s *flowControlTestSuite) TestWorkflowCloseReleasesRunningActivitySlots() {
	const firstWorkflowActivityCount = int32(3)

	env := s.newFlowControlEnv()
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY)

	activityType := tv.ActivityType().GetName()
	activitiesStarted := atomic.Int32{}
	unblockActivities := make(chan struct{})
	activityFn := func(context.Context) error {
		activitiesStarted.Add(1)
		<-unblockActivities
		return nil
	}
	workflowType := tv.WorkflowType().GetName()
	workflowFn := func(ctx workflow.Context, activityCount int32) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			TaskQueue:              taskQueue,
			ScheduleToCloseTimeout: time.Minute,
			StartToCloseTimeout:    time.Minute,
		})
		for range activityCount {
			workflow.ExecuteActivity(ctx, activityType)
		}
		return workflow.Await(ctx, func() bool { return false })
	}

	workflowWorker := worker.New(env.SdkClient(), taskQueue, worker.Options{LocalActivityWorkerOnly: true})
	workflowWorker.RegisterWorkflowWithOptions(workflowFn, workflow.RegisterOptions{Name: workflowType})
	s.NoError(workflowWorker.Start())
	workers := append([]worker.Worker{workflowWorker}, s.startActivityWorkers(env, taskQueue, activityType, activityFn)...)
	defer stopWorkers(workers)
	defer close(unblockActivities)

	firstRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), sdkclient.StartWorkflowOptions{
		ID:        tv.WithWorkflowIDNumber(1).WorkflowID(),
		TaskQueue: taskQueue,
	}, workflowType, firstWorkflowActivityCount)
	s.NoError(err)
	s.AwaitTrue(
		func() bool { return activitiesStarted.Load() == firstWorkflowActivityCount },
		await.Timeout(10*time.Second),
		await.PollFixed(100*time.Millisecond),
	)

	err = env.SdkClient().TerminateWorkflow(s.Context(), firstRun.GetID(), firstRun.GetRunID(), "test workflow closure")
	s.NoError(err)

	secondRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), sdkclient.StartWorkflowOptions{
		ID:        tv.WithWorkflowIDNumber(2).WorkflowID(),
		TaskQueue: taskQueue,
	}, workflowType, flowControlConcurrencyLimit)
	s.NoError(err)
	s.AwaitTrue(
		func() bool {
			return activitiesStarted.Load() == firstWorkflowActivityCount+flowControlConcurrencyLimit
		},
		await.Timeout(10*time.Second),
		await.PollFixed(100*time.Millisecond),
	)
	s.NoError(env.SdkClient().TerminateWorkflow(
		s.Context(),
		secondRun.GetID(),
		secondRun.GetRunID(),
		"test cleanup",
	))
}

func (s *flowControlTestSuite) newFlowControlEnv(
	opts ...testcore.TestOption,
) *testcore.TestEnv {
	opts = append([]testcore.TestOption{
		testcore.WithDynamicConfig(dynamicconfig.MatchingEnableTaskQueueConcurrencyLimits, true),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 5),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 5),
	}, opts...)
	return testcore.NewEnv(s.T(), opts...)
}

func (s *flowControlTestSuite) scheduleWorkflowActivities(
	env *testcore.TestEnv,
	tv *testvars.TestVars,
	activityCount int,
	startToCloseTimeout time.Duration,
	retryPolicy *commonpb.RetryPolicy,
) {
	_, err := env.SdkClient().ExecuteWorkflow(s.Context(), sdkclient.StartWorkflowOptions{
		ID:        tv.WorkflowID(),
		TaskQueue: tv.TaskQueue().GetName(),
	}, tv.WorkflowType().GetName())
	s.NoError(err)

	_, err = env.TaskPoller().PollAndHandleWorkflowTask(
		tv,
		func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			commands := make([]*commandpb.Command, 0, activityCount)
			for i := range activityCount {
				commands = append(commands, &commandpb.Command{
					CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
					Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
						ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
							ActivityId:             fmt.Sprintf("%s-%d", tv.ActivityID(), i),
							ActivityType:           tv.ActivityType(),
							TaskQueue:              tv.TaskQueue(),
							ScheduleToCloseTimeout: durationpb.New(time.Minute),
							StartToCloseTimeout:    durationpb.New(startToCloseTimeout),
							RetryPolicy:            retryPolicy,
						},
					},
				})
			}
			return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: commands}, nil
		},
		taskpoller.WithContext(s.Context()),
	)
	s.NoError(err)
}

func (s *flowControlTestSuite) setConcurrencyLimit(
	env *testcore.TestEnv,
	taskQueue string,
	taskQueueType enumspb.TaskQueueType,
) {
	_, err := env.FrontendClient().UpdateTaskQueueConfig(s.Context(), &workflowservice.UpdateTaskQueueConfigRequest{
		Namespace:     env.Namespace().String(),
		TaskQueue:     taskQueue,
		TaskQueueType: taskQueueType,
		UpdateQueueConcurrencyLimit: &workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{
			ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: flowControlConcurrencyLimit},
			Reason:           "functional test",
		},
	})
	s.NoError(err)
}

func (s *flowControlTestSuite) startActivityWorkers(
	env *testcore.TestEnv,
	taskQueue string,
	activityType string,
	activityFn func(context.Context) error,
) []worker.Worker {
	workers := make([]worker.Worker, 0, flowControlWorkerCount)
	for range flowControlWorkerCount {
		w := worker.New(env.SdkClient(), taskQueue, worker.Options{
			MaxConcurrentActivityExecutionSize: 1,
			DisableWorkflowWorker:              true,
		})
		w.RegisterActivityWithOptions(activityFn, sdkactivity.RegisterOptions{Name: activityType})
		s.NoError(w.Start())
		workers = append(workers, w)
	}
	return workers
}

func (s *flowControlTestSuite) waitAndVerifyConcurrency(tracker *concurrencyTracker) {
	s.True(tracker.wait(30 * time.Second))
	s.Equal(flowControlConcurrencyLimit, tracker.maximum.Load())
}

func (s *flowControlTestSuite) retryPolicy() *commonpb.RetryPolicy {
	return &commonpb.RetryPolicy{
		InitialInterval:    durationpb.New(100 * time.Millisecond),
		BackoffCoefficient: 1,
		MaximumInterval:    durationpb.New(100 * time.Millisecond),
		MaximumAttempts:    2,
	}
}

func stopWorkers(workers []worker.Worker) {
	for _, w := range workers {
		w.Stop()
	}
}
