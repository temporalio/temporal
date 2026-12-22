package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	matchingclient "go.temporal.io/server/client/matching"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

type EagerActivityDispatchSuite struct {
	parallelsuite.Suite[*EagerActivityDispatchSuite]
}

func TestEagerActivityDispatchSuite(t *testing.T) {
	parallelsuite.Run(t, &EagerActivityDispatchSuite{})
}

func (s *EagerActivityDispatchSuite) TestEagerActivityWithMatchingGrant_Unversioned() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, true),
		testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerDispatchCheck, true),
		testcore.WithDynamicConfig(dynamicconfig.MetricsBreakdownByPartition, true),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 4),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 4),
	)
	env.InjectFailpoint(matchingclient.MatchingLBForceWritePartition).Return(1)
	env.InjectFailpoint(matchingclient.MatchingLBForceReadPartition).Return(1)

	tv := env.Tv()
	startEagerActivityTestWorkflow(s.T(), env, tv)
	capture := env.StartNamespaceMetricCapture()

	poller := env.TaskPoller()
	response, err := poller.PollAndHandleWorkflowTask(
		tv,
		scheduleActivityForEagerDispatchTest(s.T(), tv, true),
	)
	s.NoError(err)
	s.Len(response.GetActivityTasks(), 1)
	requireEagerDispatchGrantPartition(s.T(), capture, "1")

	eagerActivity := response.GetActivityTasks()[0]
	s.Equal(tv.ActivityID(), eagerActivity.GetActivityId())
	_, err = poller.HandleActivityTask(tv, eagerActivity, taskpoller.CompleteActivityTask(tv))
	s.NoError(err)

	_, err = poller.PollAndHandleWorkflowTask(
		tv,
		taskpoller.CompleteWorkflowHandler,
		taskpoller.WithTimeout(20*time.Second),
	)
	s.NoError(err)
}

func requireEagerDispatchGrantPartition(t *testing.T, capture *testcore.NamespaceMetricCapture, partition string) {
	t.Helper()

	grants := capture.CollectMetric(metrics.EagerDispatchResults.Name(), func(recording *metricstest.CapturedRecording) bool {
		return recording.Tags["outcome"] == "granted"
	})
	require.Len(t, grants, 1)
	require.Equal(t, partition, grants[0].Tags[metrics.PartitionTagName])
}

func (s *EagerActivityDispatchSuite) TestEagerActivityBatchWithRateLimit() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, true),
		testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerDispatchCheck, true),
		testcore.WithDynamicConfig(dynamicconfig.AdminMatchingNamespaceTaskqueueToPartitionDispatchRate, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
	)
	tv := env.Tv()
	lowPriority := tv.WithActivityIDNumber(1)
	mediumPriority := tv.WithActivityIDNumber(2)
	highPriority := tv.WithActivityIDNumber(3)
	startEagerActivityTestWorkflow(s.T(), env, tv)
	capture := env.StartNamespaceMetricCapture()
	poller := env.TaskPoller()
	response, err := poller.PollAndHandleWorkflowTask(tv,
		func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{
					eagerActivityDispatchTestCommand(lowPriority, true, 5),
					eagerActivityDispatchTestCommand(mediumPriority, true, 3),
					eagerActivityDispatchTestCommand(highPriority, true, 1),
				},
			}, nil
		},
	)
	s.NoError(err)
	// A one-second burst at one task per second admits two initial grants.
	s.Len(response.GetActivityTasks(), 2)
	s.Equal(mediumPriority.ActivityID(), response.GetActivityTasks()[0].GetActivityId())
	s.Equal(highPriority.ActivityID(), response.GetActivityTasks()[1].GetActivityId())
	for _, metric := range []string{metrics.EagerDispatchRequestsSent.Name(), metrics.EagerDispatchRequests.Name()} {
		recordings := capture.Metric(metric)
		s.Len(recordings, 1, "all three activities should share one grant RPC")
		s.Equal(int64(3), recordings[0].Value)
	}
	for _, eagerActivity := range response.GetActivityTasks() {
		_, err := poller.HandleActivityTask(tv, eagerActivity, taskpoller.CompleteActivityTask(tv))
		s.NoError(err)
	}
	_, err = poller.PollAndHandleActivityTask(lowPriority,
		func(task *workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
			s.Equal(lowPriority.ActivityID(), task.GetActivityId())
			return &workflowservice.RespondActivityTaskCompletedRequest{}, nil
		},
		taskpoller.WithTimeout(20*time.Second),
	)
	s.NoError(err)
	_, err = poller.PollAndHandleWorkflowTask(tv, taskpoller.CompleteWorkflowHandler)
	s.NoError(err)
}

func (s *EagerActivityDispatchSuite) TestEagerActivityFallsBackWhenBacklogExists() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerExecution, true),
		testcore.WithDynamicConfig(dynamicconfig.EnableActivityEagerDispatchCheck, true),
		testcore.WithDynamicConfig(dynamicconfig.MatchingBacklogNegligibleAge, time.Duration(0)),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
	)

	tvBacklogged := env.Tv().WithWorkflowIDNumber(1).WithActivityIDNumber(1)
	tvEager := env.Tv().WithWorkflowIDNumber(2).WithActivityIDNumber(2)
	tvHighPriority := tvEager.WithActivityIDNumber(3)
	poller := env.TaskPoller()

	startEagerActivityTestWorkflow(s.T(), env, tvBacklogged)
	response, err := poller.PollAndHandleWorkflowTask(
		tvBacklogged,
		scheduleActivityForEagerDispatchTest(s.T(), tvBacklogged, false),
	)
	s.NoError(err)
	s.Empty(response.GetActivityTasks())

	s.AwaitTrue(func() bool {
		response, err := env.FrontendClient().DescribeTaskQueue(s.Context(), &workflowservice.DescribeTaskQueueRequest{
			Namespace:     env.Namespace().String(),
			TaskQueue:     tvBacklogged.TaskQueue(),
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
			ReportStats:   true,
		})
		return err == nil && response.GetStats().GetApproximateBacklogCount() >= 1
	}, await.Timeout(10*time.Second), await.Messagef("first activity never reached the matching backlog"))

	startEagerActivityTestWorkflow(s.T(), env, tvEager)
	response, err = poller.PollAndHandleWorkflowTask(
		tvEager,
		func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			s.Equal(tvEager.WorkflowID(), task.GetWorkflowExecution().GetWorkflowId())
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{
					eagerActivityDispatchTestCommand(tvEager, true, 5),
					eagerActivityDispatchTestCommand(tvHighPriority, true, 1),
				},
			}, nil
		},
	)
	s.NoError(err)
	s.Len(response.GetActivityTasks(), 1, "only the high-priority activity may jump the backlog")
	eagerActivity := response.GetActivityTasks()[0]
	s.Equal(tvHighPriority.ActivityID(), eagerActivity.GetActivityId())
	_, err = poller.HandleActivityTask(tvHighPriority, eagerActivity, taskpoller.CompleteActivityTask(tvHighPriority))
	s.NoError(err)

	activityIDs := make([]string, 0, 2)
	for _, tv := range []*testvars.TestVars{tvBacklogged, tvEager} {
		_, err := poller.PollAndHandleActivityTask(tv,
			func(task *workflowservice.PollActivityTaskQueueResponse) (*workflowservice.RespondActivityTaskCompletedRequest, error) {
				activityIDs = append(activityIDs, task.GetActivityId())
				return &workflowservice.RespondActivityTaskCompletedRequest{}, nil
			},
			taskpoller.WithTimeout(20*time.Second),
		)
		s.NoError(err)
	}
	s.Equal([]string{tvBacklogged.ActivityID(), tvEager.ActivityID()}, activityIDs)
}

func startEagerActivityTestWorkflow(t *testing.T, env *testcore.TestEnv, tv *testvars.TestVars) {
	t.Helper()
	_, err := env.FrontendClient().StartWorkflowExecution(t.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:                tv.RequestID(),
		Namespace:                env.Namespace().String(),
		WorkflowId:               tv.WorkflowID(),
		WorkflowType:             tv.WorkflowType(),
		TaskQueue:                tv.TaskQueue(),
		Identity:                 tv.WorkerIdentity(),
		WorkflowExecutionTimeout: durationpb.New(time.Minute),
		WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
	})
	require.NoError(t, err)
}

func scheduleActivityForEagerDispatchTest(
	t *testing.T,
	tv *testvars.TestVars,
	eager bool,
) func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
	t.Helper()
	return func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		require.Equal(t, tv.WorkflowID(), task.GetWorkflowExecution().GetWorkflowId())
		return &workflowservice.RespondWorkflowTaskCompletedRequest{
			Commands: []*commandpb.Command{eagerActivityDispatchTestCommand(tv, eager, 0)},
		}, nil
	}
}

func eagerActivityDispatchTestCommand(tv *testvars.TestVars, eager bool, priority int32) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId:             tv.ActivityID(),
				ActivityType:           tv.ActivityType(),
				TaskQueue:              tv.TaskQueue(),
				ScheduleToCloseTimeout: durationpb.New(time.Minute),
				StartToCloseTimeout:    durationpb.New(time.Minute),
				RequestEagerExecution:  eager,
				Priority:               &commonpb.Priority{PriorityKey: priority},
			},
		},
	}
}
