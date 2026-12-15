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
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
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
	// How long a started-activity count must stay put to show that the limit is holding back
	// further dispatch.
	flowControlHoldDuration = time.Second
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
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, flowControlConcurrencyLimit)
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

func (s *flowControlTestSuite) TestActivityTimeoutReleasesSlots() {
	const activityCount = int(flowControlConcurrencyLimit * 2)
	// Long enough that the limit is observed holding for flowControlHoldDuration before the
	// first activities time out.
	const startToCloseTimeout = 4 * time.Second

	env := s.newFlowControlEnv()
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, flowControlConcurrencyLimit)
	s.scheduleWorkflowActivities(env, tv, activityCount, startToCloseTimeout, nil)

	activitiesStarted := atomic.Int32{}
	releaseActivity := make(chan struct{})
	activityFn := func(context.Context) error {
		activitiesStarted.Add(1)
		<-releaseActivity
		return nil
	}
	workers := s.startActivityWorkers(env, taskQueue, tv.ActivityType().GetName(), activityFn)
	defer stopWorkers(workers)
	defer close(releaseActivity)

	// Activities never complete, so only the limit's worth start until they time out.
	s.awaitStartedAndHeld(&activitiesStarted, flowControlConcurrencyLimit)
	// Timeouts release the slots, letting the rest start.
	s.AwaitTrue(
		func() bool { return activitiesStarted.Load() == int32(activityCount) },
		await.Timeout(startToCloseTimeout+10*time.Second),
		await.PollFixed(100*time.Millisecond),
	)
}

func (s *flowControlTestSuite) TestActivityRetriesReleaseAttemptSlots() {
	env := s.newFlowControlEnv(
		testcore.WithDynamicConfig(dynamicconfig.NumPendingActivitiesLimitError, flowControlTaskCount+1),
	)
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, flowControlConcurrencyLimit)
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

func (s *flowControlTestSuite) TestConcurrencyLimitDecrease() {
	const activityCount = 10
	const decreasedLimit = int32(2)

	env := s.newFlowControlEnv()
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, flowControlConcurrencyLimit)
	s.scheduleWorkflowActivities(env, tv, activityCount, time.Minute, nil)

	activitiesStarted := atomic.Int32{}
	releaseActivity := make(chan struct{})
	activityFn := func(context.Context) error {
		activitiesStarted.Add(1)
		<-releaseActivity
		return nil
	}
	workers := s.startActivityWorkers(env, taskQueue, tv.ActivityType().GetName(), activityFn)
	defer stopWorkers(workers)
	defer close(releaseActivity)

	s.awaitStartedAndHeld(&activitiesStarted, flowControlConcurrencyLimit)
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, decreasedLimit)

	// Completing activities down to the new limit must not let any more start.
	for range flowControlConcurrencyLimit - decreasedLimit {
		s.Snd(releaseActivity, struct{}{})
	}
	s.awaitStartedAndHeld(&activitiesStarted, flowControlConcurrencyLimit)

	// Going below the new limit lets exactly one more start.
	s.Snd(releaseActivity, struct{}{})
	s.awaitStartedAndHeld(&activitiesStarted, flowControlConcurrencyLimit+1)
}

func (s *flowControlTestSuite) TestConcurrencyLimitIncrease() {
	// TODO(fc): fix and remove skip: raising the limit doesn't yet let blocked tasks dispatch
	// until some running activity releases its slot.
	s.T().Skip("raising the concurrency limit doesn't wake blocked tasks yet")

	const activityCount = 10
	const increasedLimit = int32(7)

	env := s.newFlowControlEnv()
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, flowControlConcurrencyLimit)
	s.scheduleWorkflowActivities(env, tv, activityCount, time.Minute, nil)

	activitiesStarted := atomic.Int32{}
	releaseActivity := make(chan struct{})
	activityFn := func(context.Context) error {
		activitiesStarted.Add(1)
		<-releaseActivity
		return nil
	}
	workers := s.startActivityWorkers(env, taskQueue, tv.ActivityType().GetName(), activityFn)
	defer stopWorkers(workers)
	defer close(releaseActivity)

	s.awaitStartedAndHeld(&activitiesStarted, flowControlConcurrencyLimit)

	// Raising the limit lets more start without any running activity completing.
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, increasedLimit)
	s.awaitStartedAndHeld(&activitiesStarted, increasedLimit)
}

func (s *flowControlTestSuite) TestWorkflowCloseReleasesRunningActivitySlots() {
	const firstWorkflowActivityCount = int32(3)

	env := s.newFlowControlEnv()
	tv := testvars.New(s.T())
	taskQueue := tv.TaskQueue().GetName()
	s.setConcurrencyLimit(env, taskQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, flowControlConcurrencyLimit)

	activityType := tv.ActivityType().GetName()
	activitiesStarted := atomic.Int32{}
	releaseActivity := make(chan struct{})
	activityFn := func(context.Context) error {
		activitiesStarted.Add(1)
		<-releaseActivity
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
	defer close(releaseActivity)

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

	// The first workflow's activities hold their slots, so only the remainder of the second
	// workflow's activities can start.
	secondRun, err := env.SdkClient().ExecuteWorkflow(s.Context(), sdkclient.StartWorkflowOptions{
		ID:        tv.WithWorkflowIDNumber(2).WorkflowID(),
		TaskQueue: taskQueue,
	}, workflowType, flowControlConcurrencyLimit)
	s.NoError(err)
	s.awaitStartedAndHeld(&activitiesStarted, flowControlConcurrencyLimit)

	// Closing the first workflow releases its slots, letting the rest of the second workflow's
	// activities start.
	err = env.SdkClient().TerminateWorkflow(s.Context(), firstRun.GetID(), firstRun.GetRunID(), "test workflow closure")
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
	limit int32,
) {
	_, err := env.FrontendClient().UpdateTaskQueueConfig(s.Context(), &workflowservice.UpdateTaskQueueConfigRequest{
		Namespace:     env.Namespace().String(),
		TaskQueue:     taskQueue,
		TaskQueueType: taskQueueType,
		UpdateQueueConcurrencyLimit: &workflowservice.UpdateTaskQueueConfigRequest_ConcurrencyLimitUpdate{
			ConcurrencyLimit: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: limit},
			Reason:           "functional test",
		},
	})
	s.NoError(err)

	// The limit is stored in the root workflow partition's user data and applied by each
	// partition from its own copy, so wait for it to reach all of them. Partitions apply it to
	// tasks they already hold asynchronously after that, so there's still a small window where
	// the old limit may be used.
	// TODO(fc): once the limiter can be described, wait until it reports the new limit instead.
	matchingClient := env.GetTestCluster().MatchingClient()
	userData, err := matchingClient.GetTaskQueueUserData(s.Context(), &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:   env.NamespaceID().String(),
		TaskQueue:     taskQueue,
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
	})
	s.NoError(err)
	_, err = matchingClient.CheckTaskQueueUserDataPropagation(s.Context(), &matchingservice.CheckTaskQueueUserDataPropagationRequest{
		NamespaceId: env.NamespaceID().String(),
		TaskQueue:   taskQueue,
		Version:     userData.GetUserData().GetVersion(),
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

// awaitStartedAndHeld waits for started to reach expected, then checks that it stays there for
// flowControlHoldDuration, i.e. that no further tasks are being dispatched.
func (s *flowControlTestSuite) awaitStartedAndHeld(started *atomic.Int32, expected int32) {
	s.AwaitTrue(
		func() bool { return started.Load() >= expected },
		await.Timeout(10*time.Second),
		await.PollFixed(100*time.Millisecond),
	)
	s.Never(
		func() bool { return started.Load() != expected },
		flowControlHoldDuration,
		50*time.Millisecond,
		"expected exactly %d started activities while the concurrency limit is held",
		expected,
	)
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
