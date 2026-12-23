package tests

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/await"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type UserTimersTestSuite struct {
	parallelsuite.Suite[*UserTimersTestSuite]
}

func TestUserTimersTestSuite(t *testing.T) {
	parallelsuite.Run(t, &UserTimersTestSuite{})
}

func (s *UserTimersTestSuite) TestUserTimersSequential() {
	env := testcore.NewEnv(s.T())

	id := "functional-user-timers-sequential-test"
	wt := "functional-user-timers-sequential-test-type"
	tl := "functional-user-timers-sequential-test-taskqueue"
	identity := "worker1"

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          id,
		WorkflowType:        &commonpb.WorkflowType{Name: wt},
		TaskQueue:           &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)

	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	workflowComplete := false
	timerCount := int32(4)
	timerCounter := int32(0)
	wtHandler := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if timerCounter < timerCount {
			timerCounter++
			buf := new(bytes.Buffer)
			s.NoError(binary.Write(buf, binary.LittleEndian, timerCounter))
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
					TimerId:            fmt.Sprintf("timer-id-%d", timerCounter),
					StartToFireTimeout: durationpb.New(1 * time.Second),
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

	poller := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           &taskqueuepb.TaskQueue{Name: tl, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:            identity,
		WorkflowTaskHandler: wtHandler,
		ActivityTaskHandler: nil,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	for range 4 {
		_, err := poller.PollAndProcessWorkflowTask()
		env.Logger.Info("PollAndProcessWorkflowTask: completed")
		s.NoError(err)
	}

	s.False(workflowComplete)
	_, err := poller.PollAndProcessWorkflowTask(testcore.WithDumpHistory)
	s.NoError(err)
	s.True(workflowComplete)
}

// A timer over limit.maxTimerDuration fails the workflow task, and the retry succeeds once the limit is raised.
func (s *UserTimersTestSuite) TestMaxTimerDuration() {
	env := testcore.NewEnv(s.T())
	env.OverrideDynamicConfig(dynamicconfig.MaxTimerDuration, time.Hour)

	tv := env.Tv()
	_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:    tv.RequestID(),
		Namespace:    env.Namespace().String(),
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
	})
	s.NoError(err)

	startTimer := func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		return &workflowservice.RespondWorkflowTaskCompletedRequest{
			Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
					TimerId:            tv.TimerID(),
					StartToFireTimeout: durationpb.New(2 * time.Hour),
				}},
			}},
		}, nil
	}

	_, err = env.TaskPoller().PollAndHandleWorkflowTask(tv, startTimer)
	s.ErrorContains(err, "exceeds the maximum timer duration")
	history := env.RequireHistory(s, tv.WorkflowExecution())
	failed := s.RequireHistoryEvent(history, enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED)
	s.Equal(enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_TIMER_ATTRIBUTES, failed.GetWorkflowTaskFailedEventAttributes().GetCause())
	s.RequireNoHistoryEvent(history, enumspb.EVENT_TYPE_TIMER_STARTED)

	env.OverrideDynamicConfig(dynamicconfig.MaxTimerDuration, 3*time.Hour)
	_, err = env.TaskPoller().PollAndHandleWorkflowTask(tv, startTimer)
	s.NoError(err)
	s.RequireHistoryEvent(env.RequireHistory(s, tv.WorkflowExecution()), enumspb.EVENT_TYPE_TIMER_STARTED)
}

// limit.maxTimerDuration does not apply to schedules, which are server workflows in the user's namespace.
func (s *UserTimersTestSuite) TestMaxTimerDurationScheduleExempt() {
	env := testcore.NewEnv(s.T(),
		testcore.WithWorkerService("V1 scheduler"),
		testcore.WithDynamicConfig(dynamicconfig.EnableCHASMSchedulerCreation, false),
		testcore.WithDynamicConfig(dynamicconfig.MaxTimerDuration, time.Hour),
	)

	tv := env.Tv()
	scheduleID := tv.Any().String()
	_, err := env.FrontendClient().CreateSchedule(s.Context(), &workflowservice.CreateScheduleRequest{
		Namespace:  env.Namespace().String(),
		ScheduleId: scheduleID,
		RequestId:  tv.RequestID(),
		Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{
				Interval:  []*schedulepb.IntervalSpec{{Interval: durationpb.New(24 * time.Hour)}},
				StartTime: timestamppb.New(time.Now().Add(24 * time.Hour)),
			},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId:   tv.WorkflowID(),
					WorkflowType: tv.WorkflowType(),
					TaskQueue:    tv.TaskQueue(),
				},
			}},
		},
	})
	s.NoError(err)

	s.Await(func(s *UserTimersTestSuite) {
		history := env.RequireHistory(s, &commonpb.WorkflowExecution{WorkflowId: primitives.ScheduleWorkflowIDPrefix + scheduleID})
		s.RequireHistoryEvent(history, enumspb.EVENT_TYPE_TIMER_STARTED)
	}, await.Timeout(30*time.Second))
}
