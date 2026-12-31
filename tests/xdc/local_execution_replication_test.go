package xdc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// LocalExecutionReplicationSuite covers replication of a Workflow Task completed with local execution
// commands: the batch carries events whose times precede the Workflow Task Completed event, and the
// Workflow Task Started event records the offer.
type LocalExecutionReplicationSuite struct {
	xdcBaseSuite
	stateBased bool
}

func TestLocalExecutionReplicationSuite(t *testing.T) {
	for _, stateBased := range []bool{false, true} {
		t.Run(fmt.Sprintf("stateBased=%v", stateBased), func(t *testing.T) {
			suite.Run(t, &LocalExecutionReplicationSuite{stateBased: stateBased})
		})
	}
}

func (s *LocalExecutionReplicationSuite) SetupSuite() {
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableLocalWorkflowExecution.Key(): true,
	}
	s.enableTransitionHistory = s.stateBased
	s.setupSuite()
}

func (s *LocalExecutionReplicationSuite) SetupTest() {
	s.setupTest()
}

func (s *LocalExecutionReplicationSuite) TearDownSuite() {
	s.tearDownSuite()
}

func (s *LocalExecutionReplicationSuite) history(
	ctx context.Context, t require.TestingT, cluster int, ns string, execution *commonpb.WorkflowExecution,
) []*historypb.HistoryEvent {
	resp, err := s.clusters[cluster].FrontendClient().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns, Execution: execution,
	})
	require.NoError(t, err)
	return resp.GetHistory().GetEvents()
}

func (s *LocalExecutionReplicationSuite) requireHistoriesEqual(
	ctx context.Context, ns string, execution *commonpb.WorkflowExecution, wantLast enumspb.EventType,
) []*historypb.HistoryEvent {
	var active []*historypb.HistoryEvent
	await.Require(ctx, s.T(), func(t *await.T) {
		events := s.history(ctx, t, 0, ns, execution)
		other := s.history(ctx, t, 1, ns, execution)
		require.NotEmpty(t, events)
		require.Len(t, other, len(events), "clusters have not converged")
		require.Equal(t, wantLast, events[len(events)-1].GetEventType())
		for i := range events {
			require.Truef(t, proto.Equal(events[i], other[i]),
				"event %d differs:\n%v\n%v", events[i].GetEventId(), events[i], other[i])
		}
		active = events
	}, replicationAwait)
	return active
}

func (s *LocalExecutionReplicationSuite) persistedOffer(
	ctx context.Context, cluster int, ns string, execution *commonpb.WorkflowExecution,
) bool {
	return s.describeDBMutableState(ctx, cluster, ns, execution).GetDatabaseMutableState().GetExecutionInfo().GetWorkflowTaskLocalWorkflowExecution()
}

func (s *LocalExecutionReplicationSuite) describeDBMutableState(
	ctx context.Context, cluster int, ns string, execution *commonpb.WorkflowExecution,
) *adminservice.DescribeMutableStateResponse {
	resp, err := s.clusters[cluster].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns, Execution: execution, Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	return resp
}

func localSchedule(queue *taskqueuepb.TaskQueue, id string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_SCHEDULED,
		Attributes: &commandpb.Command_LocalExecutionActivityScheduledCommandAttributes{
			LocalExecutionActivityScheduledCommandAttributes: &commandpb.LocalExecutionActivityScheduledCommandAttributes{
				ScheduleTimeOffset: durationpb.New(0),
				Activity: &commandpb.ScheduleActivityTaskCommandAttributes{
					ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "read"}, TaskQueue: queue,
					StartToCloseTimeout: durationpb.New(time.Minute),
				},
			},
		},
	}
}

func localResolved(id string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_ACTIVITY_RESOLVED, ActivationIndex: proto.Int32(0),
		Attributes: &commandpb.Command_LocalExecutionActivityResolvedCommandAttributes{
			LocalExecutionActivityResolvedCommandAttributes: &commandpb.LocalExecutionActivityResolvedCommandAttributes{
				ActivityId:           id,
				LastAttempt:          &commandpb.LocalExecutionActivityAttempt{Attempt: 1, StartTimeOffset: durationpb.New(0)},
				ResolutionTimeOffset: durationpb.New(0),
				Outcome: &commandpb.LocalExecutionActivityResolvedCommandAttributes_Completed_{
					Completed: &commandpb.LocalExecutionActivityResolvedCommandAttributes_Completed{Result: payloads.EncodeString("result")},
				},
			},
		},
	}
}

func localTimer(id string, d time.Duration) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_LOCAL_EXECUTION_TIMER_STARTED,
		Attributes: &commandpb.Command_LocalExecutionTimerStartedCommandAttributes{
			LocalExecutionTimerStartedCommandAttributes: &commandpb.LocalExecutionTimerStartedCommandAttributes{
				Timer:           &commandpb.StartTimerCommandAttributes{TimerId: id, StartToFireTimeout: durationpb.New(d)},
				StartTimeOffset: durationpb.New(0),
			},
		},
	}
}

func (s *LocalExecutionReplicationSuite) pollOffered(
	ctx context.Context, cluster int, ns string, queue *taskqueuepb.TaskQueue,
) *workflowservice.PollWorkflowTaskQueueResponse {
	var task *workflowservice.PollWorkflowTaskQueueResponse
	await.Require(ctx, s.T(), func(t *await.T) {
		resp, err := s.clusters[cluster].FrontendClient().PollWorkflowTaskQueue(t.Context(), &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: ns, TaskQueue: queue, Identity: "worker",
		})
		require.NoError(t, err)
		require.NotEmpty(t, resp.GetTaskToken())
		task = resp
	}, await.Timeout(time.Minute))
	return task
}

func (s *LocalExecutionReplicationSuite) completeLocally(
	ctx context.Context, cluster int, ns string, task *workflowservice.PollWorkflowTaskQueueResponse, commands ...*commandpb.Command,
) {
	_, err := s.clusters[cluster].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: ns, Identity: "worker", TaskToken: task.GetTaskToken(), Commands: commands,
		SdkMetadata: &sdkpb.WorkflowTaskCompletedMetadata{
			LocalExecutionActivations: []*sdkpb.WorkflowTaskCompletedMetadata_LocalExecutionActivation{{WorkflowTime: task.GetStartedTime()}},
		},
	})
	s.NoError(err)
}

func (s *LocalExecutionReplicationSuite) TestReplicatesLocalBatchAndContinuesAfterFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()

	ns := s.createGlobalNamespace()
	queue := &taskqueuepb.TaskQueue{Name: "local-exec-xdc-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	start, err := s.clusters[0].FrontendClient().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		RequestId: uuid.NewString(), Namespace: ns, WorkflowId: queue.Name,
		WorkflowType: &commonpb.WorkflowType{Name: "local-execution"}, TaskQueue: queue,
		WorkflowRunTimeout: durationpb.New(10 * time.Minute), Identity: "worker",
	})
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: queue.Name, RunId: start.GetRunId()}

	// A started, offered task replicates with its offer.
	task := s.pollOffered(ctx, 0, ns, queue)
	s.True(task.GetLocalWorkflowExecution())
	s.True(s.persistedOffer(ctx, 0, ns, execution))
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Len(t, s.history(ctx, t, 1, ns, execution), 3)
	}, replicationAwait)
	s.True(s.history(ctx, s.T(), 1, ns, execution)[2].GetWorkflowTaskStartedEventAttributes().GetLocalWorkflowExecution())
	s.True(s.persistedOffer(ctx, 1, ns, execution), "standby mutable state keeps the offer of the started task")

	// Complete with local commands: Activity schedule/start/complete events with times before the completion, and a timer.
	s.completeLocally(ctx, 0, ns, task, localSchedule(queue, "activity"), localResolved("activity"), localTimer("timer", time.Hour))
	events := s.requireHistoriesEqual(ctx, ns, execution, enumspb.EVENT_TYPE_TIMER_STARTED)
	s.Contains(eventTypes(events), enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
	s.False(s.persistedOffer(ctx, 0, ns, execution))
	s.False(s.persistedOffer(ctx, 1, ns, execution))

	// Fail over and continue on the former standby.
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	_, err = s.clusters[1].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: execution, SignalName: "continue", Identity: "worker", RequestId: uuid.NewString(),
	})
	s.NoError(err)
	task = s.pollOffered(ctx, 1, ns, queue)
	s.True(task.GetLocalWorkflowExecution())
	s.completeLocally(ctx, 1, ns, task, localSchedule(queue, "activity-2"), localResolved("activity-2"),
		&commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: payloads.EncodeString("done")},
			},
		})
	events = s.requireHistoriesEqual(ctx, ns, execution, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)

	// Reset on the new active at the first Workflow Task Completed event, then check the reset run replicates back.
	var firstCompleted int64
	for _, event := range events {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			firstCompleted = event.GetEventId()
			break
		}
	}
	s.NotZero(firstCompleted)
	reset, err := s.clusters[1].FrontendClient().ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: execution, Reason: "local execution replication test",
		WorkflowTaskFinishEventId: firstCompleted, RequestId: uuid.NewString(),
	})
	s.NoError(err)
	resetExecution := &commonpb.WorkflowExecution{WorkflowId: execution.GetWorkflowId(), RunId: reset.GetRunId()}
	await.Require(ctx, s.T(), func(t *await.T) {
		a := s.history(ctx, t, 0, ns, resetExecution)
		b := s.history(ctx, t, 1, ns, resetExecution)
		require.NotEmpty(t, a)
		require.Len(t, b, len(a))
		for i := range a {
			require.Truef(t, proto.Equal(a[i], b[i]), "reset run event %d differs:\n%v\n%v", a[i].GetEventId(), a[i], b[i])
		}
	}, replicationAwait)
}

func eventTypes(events []*historypb.HistoryEvent) []enumspb.EventType {
	out := make([]enumspb.EventType, len(events))
	for i, event := range events {
		out[i] = event.GetEventType()
	}
	return out
}
