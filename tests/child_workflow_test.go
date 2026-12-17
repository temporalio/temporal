package tests

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	filterpb "go.temporal.io/api/filter/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type ChildWorkflowSuite struct {
	parallelsuite.Suite[*ChildWorkflowSuite]
}

func TestChildWorkflowSuite(t *testing.T) {
	parallelsuite.Run(t, &ChildWorkflowSuite{})
}

func (s *ChildWorkflowSuite) TestChildWorkflowExecution() {
	env := testcore.NewEnv(s.T())

	parentID := "functional-child-workflow-test-parent"
	childID := "functional-child-workflow-test-child"
	grandchildID := "functional-child-workflow-test-grandchild"
	wtParent := "functional-child-workflow-test-parent-type"
	wtChild := "functional-child-workflow-test-child-type"
	wtGrandchild := "functional-child-workflow-test-grandchild-type"
	tlParent := "functional-child-workflow-test-parent-taskqueue"
	tlChild := "functional-child-workflow-test-child-taskqueue"
	tlGrandchild := "functional-child-workflow-test-grandchild-taskqueue"
	identity := "worker1"
	saName := "CustomKeywordField"
	// Uncomment this line to test with mapper.
	// saName = "AliasForCustomKeywordField"

	parentWorkflowType := &commonpb.WorkflowType{Name: wtParent}
	childWorkflowType := &commonpb.WorkflowType{Name: wtChild}
	grandchildWorkflowType := &commonpb.WorkflowType{Name: wtGrandchild}

	taskQueueParent := &taskqueuepb.TaskQueue{Name: tlParent, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	taskQueueChild := &taskqueuepb.TaskQueue{Name: tlChild, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	taskQueueGrandchild := &taskqueuepb.TaskQueue{Name: tlGrandchild, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	header := &commonpb.Header{
		Fields: map[string]*commonpb.Payload{"tracing": payload.EncodeString("sample payload")},
	}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          parentID,
		WorkflowType:        parentWorkflowType,
		TaskQueue:           taskQueueParent,
		Input:               nil,
		Header:              header,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)
	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	// workflow logic
	childComplete := false
	childExecutionStarted := false
	grandchildComplete := false
	grandchildExecutionStarted := false
	var parentStartedEvent *historypb.HistoryEvent
	var childStartedEventFromParent *historypb.HistoryEvent
	var childCompletedEventFromParent *historypb.HistoryEvent

	memo := &commonpb.Memo{
		Fields: map[string]*commonpb.Payload{
			"Info": payload.EncodeString("memo"),
		},
	}
	searchAttr := &commonpb.SearchAttributes{
		IndexedFields: map[string]*commonpb.Payload{
			saName: sadefs.MustEncodeValue("attrVal", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
		},
	}

	// Parent workflow logic
	wtHandlerParent := func(
		task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		env.Logger.Info("Processing workflow task for Parent", tag.WorkflowID(task.WorkflowExecution.WorkflowId))
		parentStartedEvent = task.History.Events[0]

		if task.WorkflowExecution.WorkflowId == parentID {
			if !childExecutionStarted {
				env.Logger.Info("Starting child execution")
				childExecutionStarted = true

				return []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
						StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
							WorkflowId:          childID,
							WorkflowType:        childWorkflowType,
							TaskQueue:           taskQueueChild,
							Input:               payloads.EncodeString("child-workflow-input"),
							Header:              header,
							WorkflowRunTimeout:  durationpb.New(200 * time.Second),
							WorkflowTaskTimeout: durationpb.New(2 * time.Second),
							Control:             "",
							Memo:                memo,
							SearchAttributes:    searchAttr,
						},
					},
				}}, nil
			} else if task.PreviousStartedEventId > 0 {
				for _, event := range task.History.Events[task.PreviousStartedEventId:] {
					if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED {
						childStartedEventFromParent = event
						return []*commandpb.Command{}, nil
					}

					if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED {
						childCompletedEventFromParent = event
						return []*commandpb.Command{{
							CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
							Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
								CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
									Result: payloads.EncodeString("Done"),
								},
							},
						}}, nil
					}
				}
			}
		}

		return nil, nil
	}

	var childStartedEvent *historypb.HistoryEvent
	var childRunID string
	// Child workflow logic
	wtHandlerChild := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if task.PreviousStartedEventId <= 0 {
			childStartedEvent = task.History.Events[0]
			childRunID = task.WorkflowExecution.GetRunId()
		}

		env.Logger.Info("Processing workflow task for Child", tag.WorkflowID(task.WorkflowExecution.WorkflowId))
		if !grandchildExecutionStarted {
			env.Logger.Info("Starting grandchild execution")
			grandchildExecutionStarted = true

			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:          grandchildID,
						WorkflowType:        grandchildWorkflowType,
						TaskQueue:           taskQueueGrandchild,
						Input:               payloads.EncodeString("grandchild-workflow-input"),
						Header:              header,
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(2 * time.Second),
						Control:             "",
						Memo:                memo,
						SearchAttributes:    searchAttr,
					},
				},
			}}, nil
		}
		if task.PreviousStartedEventId > 0 {
			for _, event := range task.History.Events[task.PreviousStartedEventId:] {
				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED {
					return []*commandpb.Command{}, nil
				}

				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED {
					childComplete = true
					return []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
						Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
							CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
								Result: payloads.EncodeString("Child Done"),
							},
						},
					}}, nil
				}
			}
		}

		return nil, nil
	}

	var grandchildStartedEvent *historypb.HistoryEvent
	// Grandchild workflow logic to check root workflow execution is carried correctly
	wtHandlerGrandchild := func(
		task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if task.PreviousStartedEventId <= 0 {
			grandchildStartedEvent = task.History.Events[0]
		}

		env.Logger.Info("Processing workflow task for Grandchild", tag.WorkflowID(task.WorkflowExecution.WorkflowId))
		grandchildComplete = true
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: payloads.EncodeString("Grandchild Done"),
				},
			},
		}}, nil
	}

	pollerParent := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueParent,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerParent,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	pollerChild := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueChild,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerChild,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	pollerGrandchild := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueGrandchild,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerGrandchild,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	// Make first workflow task to start child execution
	_, err := pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(childExecutionStarted)
	s.NotNil(parentStartedEvent)
	parentStartedEventAttrs := parentStartedEvent.GetWorkflowExecutionStartedEventAttributes()
	// top-level workflow doesn't have parent, and root is itself (nil in history event)
	s.Nil(parentStartedEventAttrs.GetParentWorkflowExecution())
	s.Nil(parentStartedEventAttrs.GetRootWorkflowExecution())

	// Process ChildExecution Started event and Process Child Execution and complete it
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)

	// Process Child workflow to start grandchild execution
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.NotNil(childStartedEventFromParent)
	s.NotNil(childStartedEvent)
	childStartedEventAttrsFromParent := childStartedEventFromParent.GetChildWorkflowExecutionStartedEventAttributes()
	childStartedEventAttrs := childStartedEvent.GetWorkflowExecutionStartedEventAttributes()
	childStartedEventSearchAttrs := childStartedEventAttrs.GetSearchAttributes()
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, childStartedEvent.GetEventType())
	// check parent of child workflow is the top-level workflow
	s.Equal(env.Namespace().String(), childStartedEventAttrs.GetParentWorkflowNamespace())
	s.Equal(parentID, childStartedEventAttrs.ParentWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.ParentWorkflowExecution.GetRunId())
	s.Equal(
		childStartedEventAttrsFromParent.GetInitiatedEventId(),
		childStartedEventAttrs.GetParentInitiatedEventId(),
	)
	// check root of child workflow is the top-level workflow
	s.NotNil(childStartedEventAttrs.GetRootWorkflowExecution())
	s.Equal(parentID, childStartedEventAttrs.RootWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.RootWorkflowExecution.GetRunId())
	s.ProtoEqual(header, childStartedEventAttrsFromParent.Header)
	s.ProtoEqual(header, childStartedEventAttrs.Header)
	s.ProtoEqual(memo, childStartedEventAttrs.GetMemo())
	s.Equal(
		searchAttr.GetIndexedFields()[saName].GetData(),
		childStartedEventSearchAttrs.GetIndexedFields()[saName].GetData(),
	)
	s.Equal(
		"Keyword",
		string(childStartedEventSearchAttrs.GetIndexedFields()[saName].GetMetadata()["type"]),
	)
	s.Equal(time.Duration(0), childStartedEventAttrs.GetWorkflowExecutionTimeout().AsDuration())
	s.Equal(200*time.Second, childStartedEventAttrs.GetWorkflowRunTimeout().AsDuration())

	// Process GrandchildExecution Started event and Process Grandchild Execution and complete it
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)

	// Process Grandchild workflow
	_, err = pollerGrandchild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(grandchildComplete)
	s.NotNil(grandchildStartedEvent)
	grandchildStartedEventAttrs := grandchildStartedEvent.GetWorkflowExecutionStartedEventAttributes()
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, grandchildStartedEvent.GetEventType())
	// check parent of grandchild workflow is the child workflow
	s.NotNil(grandchildStartedEventAttrs.GetParentWorkflowExecution())
	s.Equal(childID, grandchildStartedEventAttrs.ParentWorkflowExecution.GetWorkflowId())
	s.Equal(childRunID, grandchildStartedEventAttrs.ParentWorkflowExecution.GetRunId())
	// check root of grandchild workflow is the top-level workflow
	s.NotNil(grandchildStartedEventAttrs.GetRootWorkflowExecution())
	s.Equal(parentID, grandchildStartedEventAttrs.RootWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), grandchildStartedEventAttrs.RootWorkflowExecution.GetRunId())

	// Process GrandchildExecution completed event and complete child execution
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(childComplete)

	// Process ChildExecution completed event and complete parent execution
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.NotNil(childCompletedEventFromParent)
	completedAttributes := childCompletedEventFromParent.GetChildWorkflowExecutionCompletedEventAttributes()
	s.Equal(env.Namespace().String(), completedAttributes.Namespace)
	s.Equal(env.NamespaceID().String(), completedAttributes.NamespaceId)
	s.NotEmpty(completedAttributes.NamespaceId)
	s.Equal(childID, completedAttributes.WorkflowExecution.WorkflowId)
	s.Equal(wtChild, completedAttributes.WorkflowType.Name)
	var childResult string
	s.NoError(payloads.Decode(completedAttributes.GetResult(), &childResult))
	s.Equal("Child Done", childResult)
}

// TestChildWorkflowExecution_Identity verifies that a child workflow's WorkflowExecutionStarted.identity
// is populated from the identity of the worker that completed the parent's workflow task which issued the
// StartChildWorkflowExecution command, not from whichever worker happens to poll the child's task queue.
func (s *ChildWorkflowSuite) TestChildWorkflowExecution_Identity() {
	env := testcore.NewEnv(s.T())
	tvParent := env.Tv().Sub("parent")
	tvChild := env.Tv().Sub("child")

	_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           tvParent.RequestID(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          tvParent.WorkflowID(),
		WorkflowType:        tvParent.WorkflowType(),
		TaskQueue:           tvParent.TaskQueue(),
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		Identity:            tvParent.WorkerIdentity(),
	})
	s.NoError(err)

	childExecutionStarted := false
	var childCompletedEventFromParent *historypb.HistoryEvent
	wtHandlerParent := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if !childExecutionStarted {
			childExecutionStarted = true
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:          tvChild.WorkflowID(),
						WorkflowType:        tvChild.WorkflowType(),
						TaskQueue:           tvChild.TaskQueue(),
						Input:               payloads.EncodeString("child-workflow-input"),
						WorkflowRunTimeout:  durationpb.New(100 * time.Second),
						WorkflowTaskTimeout: durationpb.New(10 * time.Second),
					},
				},
			}}, nil
		}
		if task.PreviousStartedEventId > 0 {
			for _, event := range task.History.Events[task.PreviousStartedEventId:] {
				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED {
					// no-op: just acknowledge, keep waiting for the child to complete.
					return []*commandpb.Command{}, nil
				}
				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED {
					childCompletedEventFromParent = event
					return []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
						Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
							CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
								Result: payloads.EncodeString("Done"),
							},
						},
					}}, nil
				}
			}
		}
		return nil, nil
	}

	var childStartedEvent *historypb.HistoryEvent
	wtHandlerChild := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if task.PreviousStartedEventId <= 0 {
			childStartedEvent = task.History.Events[0]
		}
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: payloads.EncodeString("Child Done"),
				},
			},
		}}, nil
	}

	pollerParent := taskpoller.New(s.T(), env.FrontendClient(), env.Namespace().String())
	pollerChild := taskpoller.New(s.T(), env.FrontendClient(), env.Namespace().String())

	// First workflow task: parent issues StartChildWorkflowExecution.
	_, err = pollerParent.PollAndHandleWorkflowTask(tvParent, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerParent(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)
	s.True(childExecutionStarted)

	// Second parent workflow task: acknowledge ChildWorkflowExecutionStarted, keep waiting.
	_, err = pollerParent.PollAndHandleWorkflowTask(tvParent, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerParent(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)

	// Child's first (and only) workflow task carries its WorkflowExecutionStarted event, and
	// completes the child. Note the child poller uses its own identity (tvChild.WorkerIdentity()),
	// distinct from the parent's, to prove the started event's identity doesn't just leak in from
	// whoever happens to poll/complete the child's own workflow task.
	_, err = pollerChild.PollAndHandleWorkflowTask(tvChild, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerChild(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)
	s.NotNil(childStartedEvent)
	childStartedEventAttrs := childStartedEvent.GetWorkflowExecutionStartedEventAttributes()
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, childStartedEvent.GetEventType())
	// The child's start identity should come from the parent's WorkflowTaskCompleted event
	// (i.e. whoever issued the StartChildWorkflowExecution command), not from the worker that
	// happens to poll the child's task queue.
	s.Equal(tvParent.WorkerIdentity(), childStartedEventAttrs.GetIdentity())
	s.NotEqual(tvChild.WorkerIdentity(), childStartedEventAttrs.GetIdentity())

	// Third parent workflow task: process ChildWorkflowExecutionCompleted and complete the parent.
	_, err = pollerParent.PollAndHandleWorkflowTask(tvParent, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerParent(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)
	s.NotNil(childCompletedEventFromParent)
}

func (s *ChildWorkflowSuite) TestCronChildWorkflowExecution() {
	env := testcore.NewEnv(s.T())

	parentID := "functional-cron-child-workflow-test-parent"
	childID := "functional-cron-child-workflow-test-child"
	wtParent := "functional-cron-child-workflow-test-parent-type"
	wtChild := "functional-cron-child-workflow-test-child-type"
	tlParent := "functional-cron-child-workflow-test-parent-taskqueue"
	tlChild := "functional-cron-child-workflow-test-child-taskqueue"
	identity := "worker1"

	cronSchedule := "@every 3s"
	targetBackoffDuration := time.Second * 3

	parentWorkflowType := &commonpb.WorkflowType{Name: wtParent}
	childWorkflowType := &commonpb.WorkflowType{Name: wtChild}

	taskQueueParent := &taskqueuepb.TaskQueue{Name: tlParent, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	taskQueueChild := &taskqueuepb.TaskQueue{Name: tlChild, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          parentID,
		WorkflowType:        parentWorkflowType,
		TaskQueue:           taskQueueParent,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	// Because of rounding in GetBackoffForNextSchedule, we'll tend to stay aligned to whatever
	// phase we start in relative to second boundaries, but drift slightly later within the second
	// over time. If we cross a second boundary, one of our intervals will end up being 2s instead
	// of 3s. To avoid this, wait until we can start early in the second.
	for time.Now().Nanosecond()/int(time.Millisecond) > 150 {
		time.Sleep(50 * time.Millisecond) //nolint:forbidigo
	}

	startParentWorkflowTS := time.Now().UTC()
	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)
	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	// workflow logic
	childExecutionStarted := false
	seenChildStarted := false
	var terminatedEvent *historypb.HistoryEvent
	// Parent workflow logic
	wtHandlerParent := func(
		task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		env.Logger.Info("Processing workflow task for", tag.WorkflowID(task.WorkflowExecution.WorkflowId))

		if !childExecutionStarted {
			env.Logger.Info("Starting child execution")
			childExecutionStarted = true
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:          childID,
						WorkflowType:        childWorkflowType,
						TaskQueue:           taskQueueChild,
						Input:               nil,
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(2 * time.Second),
						Control:             "",
						CronSchedule:        cronSchedule,
					},
				},
			}}, nil
		}
		for _, event := range task.History.Events[task.PreviousStartedEventId:] {
			if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED {
				seenChildStarted = true
			} else if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED {
				terminatedEvent = event
				return []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
							Result: payloads.EncodeString("Done"),
						},
					},
				}}, nil
			}
		}
		return nil, nil
	}

	var childStartedEvent *historypb.HistoryEvent
	// Child workflow logic
	wtHandlerChild := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		env.Logger.Info("Processing workflow task for Child", tag.WorkflowID(task.WorkflowExecution.WorkflowId))
		childStartedEvent = task.History.Events[0]
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
			},
		}}, nil
	}

	pollerParent := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueParent,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerParent,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	pollerChild := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueChild,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerChild,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	// Make first workflow task to start child execution
	_, err := pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(childExecutionStarted)

	// Process ChildExecution Started event
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(seenChildStarted)

	// Run through three executions of the child workflow
	for i := range 3 {
		_, err = pollerChild.PollAndProcessWorkflowTask()
		env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err), tag.Counter(i))
		s.NoError(err)
		s.NotNil(childStartedEvent)
		childStartedEventAttrs := childStartedEvent.GetWorkflowExecutionStartedEventAttributes()
		s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, childStartedEvent.GetEventType())
		s.Equal(env.Namespace().String(), childStartedEventAttrs.GetParentWorkflowNamespace())
		s.Equal(parentID, childStartedEventAttrs.ParentWorkflowExecution.GetWorkflowId())
		s.Equal(we.GetRunId(), childStartedEventAttrs.ParentWorkflowExecution.GetRunId())
		s.NotNil(childStartedEventAttrs.GetRootWorkflowExecution())
		s.Equal(parentID, childStartedEventAttrs.RootWorkflowExecution.GetWorkflowId())
		s.Equal(we.GetRunId(), childStartedEventAttrs.RootWorkflowExecution.GetRunId())
		// clean up to make sure the next poll will update this var and assert correctly
		childStartedEvent = nil
	}

	// terminate the child workflow
	_, terminateErr := env.FrontendClient().TerminateWorkflowExecution(s.Context(), &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: env.Namespace().String(),
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: childID,
		},
	})
	s.NoError(terminateErr)

	// Process ChildExecution terminated event and complete parent execution
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.NotNil(terminatedEvent)
	terminatedAttributes := terminatedEvent.GetChildWorkflowExecutionTerminatedEventAttributes()
	s.Equal(childID, terminatedAttributes.WorkflowExecution.WorkflowId)
	s.Equal(wtChild, terminatedAttributes.WorkflowType.Name)

	startFilter := &filterpb.StartTimeFilter{}
	startFilter.EarliestTime = timestamppb.New(startParentWorkflowTS)
	startFilter.LatestTime = timestamppb.New(time.Now().UTC())
	var closedExecutions []*workflowpb.WorkflowExecutionInfo
	for range 10 {
		resp, err := env.FrontendClient().ListClosedWorkflowExecutions(s.Context(), &workflowservice.ListClosedWorkflowExecutionsRequest{
			Namespace:       env.Namespace().String(),
			MaximumPageSize: 100,
			StartTimeFilter: startFilter,
		})
		s.NoError(err)
		if len(resp.GetExecutions()) == 5 {
			closedExecutions = resp.GetExecutions()
			break
		}
		time.Sleep(200 * time.Millisecond) //nolint:forbidigo
	}
	s.NotNil(closedExecutions)
	sort.Slice(closedExecutions, func(i, j int) bool {
		return closedExecutions[i].GetStartTime().AsTime().Before(closedExecutions[j].GetStartTime().AsTime())
	})
	// Execution 0 is the parent, 1, 2, 3 are the child (cron) that completed, 4 is the child that was
	// terminated. Even though it was terminated, ExecutionTime will be set correctly (in the future).
	lastExecution := closedExecutions[1]
	for i := 2; i < 5; i++ {
		executionInfo := closedExecutions[i]
		// Round up the time precision to seconds
		expectedBackoff := executionInfo.GetExecutionTime().AsTime().Sub(lastExecution.GetExecutionTime().AsTime())
		// The execution time calculated based on last execution close time.
		// However, the current execution time is based on the current start time.
		// This code is to remove the diff between current start time and last execution close time.
		// TODO: Remove this line once we unify the time source.
		executionTimeDiff := executionInfo.GetStartTime().AsTime().Sub(lastExecution.GetCloseTime().AsTime())
		// The backoff between any two executions should be a multiplier of the target backoff duration which is 3 in this test
		s.Equal(0, int(expectedBackoff.Seconds()-executionTimeDiff.Seconds())%int(targetBackoffDuration.Seconds()))
		lastExecution = executionInfo
	}
}

func (s *ChildWorkflowSuite) TestRetryChildWorkflowExecution() {
	env := testcore.NewEnv(s.T())

	parentID := "functional-retry-child-workflow-test-parent"
	childID := "functional-retry-child-workflow-test-child"
	wtParent := "functional-retry-child-workflow-test-parent-type"
	wtChild := "functional-retry-child-workflow-test-child-type"
	tlParent := "functional-retry-child-workflow-test-parent-taskqueue"
	tlChild := "functional-retry-child-workflow-test-child-taskqueue"
	identity := "worker1"

	parentWorkflowType := &commonpb.WorkflowType{Name: wtParent}
	childWorkflowType := &commonpb.WorkflowType{Name: wtChild}
	taskQueueParent := &taskqueuepb.TaskQueue{Name: tlParent, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	taskQueueChild := &taskqueuepb.TaskQueue{Name: tlChild, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          parentID,
		WorkflowType:        parentWorkflowType,
		TaskQueue:           taskQueueParent,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)
	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	// workflow logic
	childComplete := false
	childExecutionStarted := false
	var startedEvent *historypb.HistoryEvent
	var completedEvent *historypb.HistoryEvent

	// Parent workflow logic
	wtHandlerParent := func(
		task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		env.Logger.Info("Processing workflow task for Parent", tag.WorkflowID(task.WorkflowExecution.WorkflowId))

		if !childExecutionStarted {
			env.Logger.Info("Starting child execution")
			childExecutionStarted = true

			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:          childID,
						WorkflowType:        childWorkflowType,
						TaskQueue:           taskQueueChild,
						Input:               payloads.EncodeString("child-workflow-input"),
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(2 * time.Second),
						Control:             "",
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval:    durationpb.New(1 * time.Millisecond),
							BackoffCoefficient: 2.0,
						},
					},
				},
			}}, nil
		} else if task.PreviousStartedEventId > 0 {
			for _, event := range task.History.Events[task.PreviousStartedEventId:] {
				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED {
					startedEvent = event
					return []*commandpb.Command{}, nil
				}

				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED {
					completedEvent = event
					return []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
						Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
							CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
								Result: payloads.EncodeString("Done"),
							},
						},
					}}, nil
				}
			}
		}

		return nil, nil
	}

	var childStartedEvent *historypb.HistoryEvent
	// Child workflow logic
	wtHandlerChild := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		env.Logger.Info(
			"Processing workflow task for Child",
			tag.WorkflowID(task.WorkflowExecution.WorkflowId),
			tag.WorkflowRunID(task.WorkflowExecution.RunId),
		)

		childStartedEvent = task.History.Events[0]
		attempt := task.History.Events[0].GetWorkflowExecutionStartedEventAttributes().Attempt
		// Fail twice, succeed on third attempt
		if attempt < 3 {
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{
					FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{
						Failure: &failurepb.Failure{
							Message: fmt.Sprintf("Failed attempt %d", attempt),
						},
					}},
			}}, nil
		}
		childComplete = true
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: payloads.EncodeString("Child Done"),
				},
			},
		}}, nil
	}

	pollerParent := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueParent,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerParent,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	pollerChild := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueChild,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerChild,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	// Make first workflow task to start child execution
	_, err := pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(childExecutionStarted)

	// Process ChildExecution Started event
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.NotNil(startedEvent)

	// Process Child Execution #1
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.False(childComplete)
	s.NotNil(childStartedEvent)
	childStartedEventAttrs := childStartedEvent.GetWorkflowExecutionStartedEventAttributes()
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, childStartedEvent.GetEventType())
	s.Equal(env.Namespace().String(), childStartedEventAttrs.GetParentWorkflowNamespace())
	s.Equal(parentID, childStartedEventAttrs.ParentWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.ParentWorkflowExecution.GetRunId())
	s.NotNil(childStartedEventAttrs.GetRootWorkflowExecution())
	s.Equal(parentID, childStartedEventAttrs.RootWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.RootWorkflowExecution.GetRunId())
	// clean up to make sure the next poll will update this var and assert correctly
	childStartedEvent = nil

	// Process Child Execution #2
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.False(childComplete)
	s.NotNil(childStartedEvent)
	childStartedEventAttrs = childStartedEvent.GetWorkflowExecutionStartedEventAttributes()
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, childStartedEvent.GetEventType())
	s.Equal(env.Namespace().String(), childStartedEventAttrs.GetParentWorkflowNamespace())
	s.Equal(parentID, childStartedEventAttrs.ParentWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.ParentWorkflowExecution.GetRunId())
	s.NotNil(childStartedEventAttrs.GetRootWorkflowExecution())
	s.Equal(parentID, childStartedEventAttrs.RootWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.RootWorkflowExecution.GetRunId())
	// clean up to make sure the next poll will update this var and assert correctly
	childStartedEvent = nil

	// Process Child Execution #3
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(childComplete)
	s.NotNil(childStartedEvent)
	childStartedEventAttrs = childStartedEvent.GetWorkflowExecutionStartedEventAttributes()
	s.Equal(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, childStartedEvent.GetEventType())
	s.Equal(env.Namespace().String(), childStartedEventAttrs.GetParentWorkflowNamespace())
	s.Equal(parentID, childStartedEventAttrs.ParentWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.ParentWorkflowExecution.GetRunId())
	s.NotNil(childStartedEventAttrs.GetRootWorkflowExecution())
	s.Equal(parentID, childStartedEventAttrs.RootWorkflowExecution.GetWorkflowId())
	s.Equal(we.GetRunId(), childStartedEventAttrs.RootWorkflowExecution.GetRunId())
	// clean up to make sure the next poll will update this var and assert correctly
	childStartedEvent = nil

	// Parent should see child complete
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)

	// Child result should be present in completion event
	s.NotNil(completedEvent)
	completedAttributes := completedEvent.GetChildWorkflowExecutionCompletedEventAttributes()
	var childResult string
	s.NoError(payloads.Decode(completedAttributes.GetResult(), &childResult))
	s.Equal("Child Done", childResult)
}

func (s *ChildWorkflowSuite) TestRetryFailChildWorkflowExecution() {
	env := testcore.NewEnv(s.T())

	parentID := "functional-retry-fail-child-workflow-test-parent"
	childID := "functional-retry-fail-child-workflow-test-child"
	wtParent := "functional-retry-fail-child-workflow-test-parent-type"
	wtChild := "functional-retry-fail-child-workflow-test-child-type"
	tlParent := "functional-retry-fail-child-workflow-test-parent-taskqueue"
	tlChild := "functional-retry-fail-child-workflow-test-child-taskqueue"
	identity := "worker1"

	parentWorkflowType := &commonpb.WorkflowType{Name: wtParent}
	childWorkflowType := &commonpb.WorkflowType{Name: wtChild}
	taskQueueParent := &taskqueuepb.TaskQueue{Name: tlParent, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	taskQueueChild := &taskqueuepb.TaskQueue{Name: tlChild, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          parentID,
		WorkflowType:        parentWorkflowType,
		TaskQueue:           taskQueueParent,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(1 * time.Second),
		Identity:            identity,
	}

	we, err0 := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err0)
	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	// workflow logic
	childExecutionStarted := false
	var startedEvent *historypb.HistoryEvent
	var completedEvent *historypb.HistoryEvent

	// Parent workflow logic
	wtHandlerParent := func(
		task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		env.Logger.Info("Processing workflow task for Parent", tag.WorkflowID(task.WorkflowExecution.WorkflowId))

		if !childExecutionStarted {
			env.Logger.Info("Starting child execution")
			childExecutionStarted = true

			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:          childID,
						WorkflowType:        childWorkflowType,
						TaskQueue:           taskQueueChild,
						Input:               payloads.EncodeString("child-workflow-input"),
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(2 * time.Second),
						Control:             "",
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval:    durationpb.New(1 * time.Millisecond),
							BackoffCoefficient: 2.0,
							MaximumAttempts:    3,
						},
					},
				},
			}}, nil
		} else if task.PreviousStartedEventId > 0 {
			for _, event := range task.History.Events[task.PreviousStartedEventId:] {
				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED {
					startedEvent = event
					return []*commandpb.Command{}, nil
				}
				if event.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED {
					completedEvent = event
					return []*commandpb.Command{{
						CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
						Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
							CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
								Result: payloads.EncodeString("Done"),
							},
						},
					}}, nil
				}
			}
		}

		return nil, nil
	}

	// Child workflow logic
	wtHandlerChild := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		env.Logger.Info(
			"Processing workflow task for Child",
			tag.WorkflowID(task.WorkflowExecution.WorkflowId),
			tag.WorkflowRunID(task.WorkflowExecution.RunId),
		)

		attempt := task.History.Events[0].GetWorkflowExecutionStartedEventAttributes().Attempt
		// We shouldn't see more than 3 attempts
		s.LessOrEqual(int(attempt), 3)

		// Always fail
		return []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{
				FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{
					Failure: &failurepb.Failure{
						Message: fmt.Sprintf("Failed attempt %d", attempt),
					},
				}},
		}}, nil
	}

	pollerParent := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueParent,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerParent,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	pollerChild := &testcore.TaskPoller{
		Client:              env.FrontendClient(),
		Namespace:           env.Namespace().String(),
		TaskQueue:           taskQueueChild,
		Identity:            identity,
		WorkflowTaskHandler: wtHandlerChild,
		Logger:              env.Logger,
		T:                   s.T(),
	}

	// Make first workflow task to start child execution
	_, err := pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.True(childExecutionStarted)

	// Process ChildExecution Started event
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)
	s.NotNil(startedEvent)

	// Process Child Execution #1
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)

	// Process Child Execution #2
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)

	// Process Child Execution #3
	_, err = pollerChild.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)

	// Parent should see child complete
	_, err = pollerParent.PollAndProcessWorkflowTask()
	env.Logger.Info("PollAndProcessWorkflowTask", tag.Error(err))
	s.NoError(err)

	// Child failure should be present in completion event
	s.NotNil(completedEvent)
	attrs := completedEvent.GetChildWorkflowExecutionFailedEventAttributes()
	s.Equal("Failed attempt 3", attrs.Failure.Message)
}

func (s *ChildWorkflowSuite) TestChildWorkflowExecution_AlreadyRunning_RecordsFailedEvent() {
	env := testcore.NewEnv(s.T())
	tvParent := env.Tv().Sub("parent")
	tvChild := env.Tv().Sub("child")

	// Start a child workflow directly and leave it running so the parent's child-start transfer task
	// hits a running workflow ID conflict with the default child conflict policy.
	_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           tvChild.RequestID(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          tvChild.WorkflowID(),
		WorkflowType:        tvChild.WorkflowType(),
		TaskQueue:           tvChild.TaskQueue(),
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		Identity:            tvParent.WorkerIdentity(),
	})
	s.NoError(err)

	_, err = env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           tvParent.RequestID(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          tvParent.WorkflowID(),
		WorkflowType:        tvParent.WorkflowType(),
		TaskQueue:           tvParent.TaskQueue(),
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		Identity:            tvParent.WorkerIdentity(),
	})
	s.NoError(err)

	startedChild := false
	var failedAttrs *historypb.StartChildWorkflowExecutionFailedEventAttributes
	wtHandlerParent := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if !startedChild {
			startedChild = true
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:          tvChild.WorkflowID(),
						WorkflowType:        tvChild.WorkflowType(),
						TaskQueue:           tvChild.TaskQueue(),
						Input:               payloads.EncodeString("duplicate-child"),
						WorkflowRunTimeout:  durationpb.New(100 * time.Second),
						WorkflowTaskTimeout: durationpb.New(10 * time.Second),
					},
				},
			}}, nil
		}

		for _, event := range task.History.Events[task.PreviousStartedEventId:] {
			if event.GetEventType() == enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED {
				failedAttrs = event.GetStartChildWorkflowExecutionFailedEventAttributes()
				return []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
							Result: payloads.EncodeString("Done"),
						},
					},
				}}, nil
			}
		}

		return nil, nil
	}

	pollerParent := taskpoller.New(s.T(), env.FrontendClient(), env.Namespace().String())

	_, err = pollerParent.PollAndHandleWorkflowTask(tvParent, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerParent(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)

	_, err = pollerParent.PollAndHandleWorkflowTask(tvParent, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerParent(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)
	s.NotNil(failedAttrs)
	s.Equal(enumspb.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS, failedAttrs.GetCause())
	s.Equal(tvChild.WorkflowID(), failedAttrs.GetWorkflowId())
	s.Equal(tvChild.WorkflowType().GetName(), failedAttrs.GetWorkflowType().GetName())
}

func (s *ChildWorkflowSuite) TestChildWorkflowExecution_AlreadyRunning_TerminateIfRunningStartsNewChild() {
	env := testcore.NewEnv(s.T())
	tvParent := env.Tv().Sub("parent")
	tvChild := env.Tv().Sub("child")

	// Pre-create the child workflow ID so the parent's StartChild transfer task has to resolve
	// a duplicate child ID through the history StartWorkflowExecution path.
	existingChildResp, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           tvChild.RequestID(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          tvChild.WorkflowID(),
		WorkflowType:        tvChild.WorkflowType(),
		TaskQueue:           tvChild.TaskQueue(),
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		Identity:            tvParent.WorkerIdentity(),
	})
	s.NoError(err)

	_, err = env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           tvParent.RequestID(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          tvParent.WorkflowID(),
		WorkflowType:        tvParent.WorkflowType(),
		TaskQueue:           tvParent.TaskQueue(),
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		Identity:            tvParent.WorkerIdentity(),
	})
	s.NoError(err)

	startedChild := false
	var startedAttrs *historypb.ChildWorkflowExecutionStartedEventAttributes
	var failedAttrs *historypb.StartChildWorkflowExecutionFailedEventAttributes
	wtHandlerParent := func(task *workflowservice.PollWorkflowTaskQueueResponse) ([]*commandpb.Command, error) {
		if !startedChild {
			startedChild = true
			// This deprecated policy is the compatibility case under test. Without the history-side
			// migration, child start handling will not preserve the old terminate-and-restart behavior.
			return []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:          tvChild.WorkflowID(),
						WorkflowType:        tvChild.WorkflowType(),
						TaskQueue:           tvChild.TaskQueue(),
						Input:               payloads.EncodeString("duplicate-child"),
						WorkflowRunTimeout:  durationpb.New(100 * time.Second),
						WorkflowTaskTimeout: durationpb.New(10 * time.Second),
						//nolint:staticcheck // SA1019: intentional compatibility coverage for deprecated policy
						WorkflowIdReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
					},
				},
			}}, nil
		}

		for _, event := range task.History.Events[task.PreviousStartedEventId:] {
			switch event.GetEventType() {
			case enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED:
				startedAttrs = event.GetChildWorkflowExecutionStartedEventAttributes()
				return []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
							Result: payloads.EncodeString("Done"),
						},
					},
				}}, nil
			case enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED:
				failedAttrs = event.GetStartChildWorkflowExecutionFailedEventAttributes()
				return []*commandpb.Command{{
					CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
						CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
							Result: payloads.EncodeString("Done"),
						},
					},
				}}, nil
			default:
			}
		}

		return nil, nil
	}

	pollerParent := taskpoller.New(s.T(), env.FrontendClient(), env.Namespace().String())

	_, err = pollerParent.PollAndHandleWorkflowTask(tvParent, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerParent(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)

	_, err = pollerParent.PollAndHandleWorkflowTask(tvParent, func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		cmds, err := wtHandlerParent(task)
		return &workflowservice.RespondWorkflowTaskCompletedRequest{Commands: cmds}, err
	})
	s.NoError(err)

	s.Nil(failedAttrs)
	s.NotNil(startedAttrs)
	s.Equal(tvChild.WorkflowID(), startedAttrs.GetWorkflowExecution().GetWorkflowId())
	s.Equal(tvChild.WorkflowType().GetName(), startedAttrs.GetWorkflowType().GetName())
	s.NotEqual(existingChildResp.GetRunId(), startedAttrs.GetWorkflowExecution().GetRunId())

	// The old execution should be terminated once the child start is migrated to
	// conflict=TERMINATE_EXISTING for the running-workflow case.
	s.Eventually(func() bool {
		resp, err := env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: env.Namespace().String(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: tvChild.WorkflowID(),
				RunId:      existingChildResp.GetRunId(),
			},
		})
		return err == nil && resp.GetWorkflowExecutionInfo().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
	}, 10*time.Second, 200*time.Millisecond)
}

func (s *ChildWorkflowSuite) TestStartChildWorkflowWithInternalTaskQueue_Blocked() {
	env := testcore.NewEnv(s.T())

	parentID := testcore.RandomizeStr(s.T().Name())
	childID := testcore.RandomizeStr(s.T().Name())
	wtParent := "test-child-workflow-start-internal-taskqueue-parent-type"
	wtChild := "test-child-workflow-start-internal-taskqueue-child-type"
	tlParent := "test-child-workflow-start-internal-taskqueue-parent-taskqueue"
	identity := "worker1"

	parentWorkflowType := &commonpb.WorkflowType{Name: wtParent}
	childWorkflowType := &commonpb.WorkflowType{Name: wtChild}
	taskQueueParent := &taskqueuepb.TaskQueue{Name: tlParent, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}

	request := &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           uuid.NewString(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          parentID,
		WorkflowType:        parentWorkflowType,
		TaskQueue:           taskQueueParent,
		Input:               nil,
		WorkflowRunTimeout:  durationpb.New(100 * time.Second),
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		Identity:            identity,
	}

	we, err := env.FrontendClient().StartWorkflowExecution(s.Context(), request)
	s.NoError(err)
	env.Logger.Info("StartWorkflowExecution", tag.WorkflowRunID(we.RunId))

	// Parent workflow logic: try to start child workflow on internal task queue
	tv := testvars.New(s.T()).WithTaskQueue(tlParent)
	childExecutionStarted := false
	wtHandlerParent := func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
		env.Logger.Info("Processing workflow task for Parent", tag.WorkflowID(task.WorkflowExecution.WorkflowId))

		if !childExecutionStarted {
			env.Logger.Info("Starting child execution on internal task queue")
			childExecutionStarted = true

			commands := []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
					StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
						WorkflowId:   childID,
						WorkflowType: childWorkflowType,
						TaskQueue: &taskqueuepb.TaskQueue{
							Name: primitives.PerNSWorkerTaskQueue,
							Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
						},
						Input:               payloads.EncodeString("child-workflow-input"),
						WorkflowRunTimeout:  durationpb.New(200 * time.Second),
						WorkflowTaskTimeout: durationpb.New(2 * time.Second),
					},
				},
			}}
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: commands,
			}, nil
		}
		return &workflowservice.RespondWorkflowTaskCompletedRequest{}, nil
	}

	pollerParent := taskpoller.New(s.T(), env.FrontendClient(), env.Namespace().String())

	// Process parent workflow task - should fail when trying to start child on internal task queue
	_, err = pollerParent.PollAndHandleWorkflowTask(tv, wtHandlerParent)
	s.Error(err, "Expected error when starting child workflow on internal task queue")
	var invalidArgument *serviceerror.InvalidArgument
	s.ErrorAs(err, &invalidArgument)

	// Verify workflow task failed
	historyEvents := env.RequireHistory(s, &commonpb.WorkflowExecution{
		WorkflowId: parentID,
		RunId:      we.RunId,
	})

	var foundTaskFailed bool
	for _, event := range historyEvents {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED {
			foundTaskFailed = true
			attrs := event.GetWorkflowTaskFailedEventAttributes()
			s.Equal(enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES, attrs.GetCause())
			s.Contains(attrs.GetFailure().GetMessage(), "internal per-namespace task queue")
			break
		}
	}
	s.True(foundTaskFailed, "WorkflowTaskFailed event should be recorded")
}

// TestStartChildWorkflow_CrossRunRequestIDDedup: the parent starts a child
// workflow. The start creates child run C1, but its response is lost. Before
// the parent retries the start with the same request ID, another start of the
// child workflow ID terminates C1 and starts C2. With EnableCrossRunRequestIDDedup,
// the retry returns C1 and the parent records C1 as started and then terminated.
// Without it, the retry fails with WorkflowExecutionAlreadyStarted and the parent
// never learns that C1 ran.
func (s *ChildWorkflowSuite) TestStartChildWorkflow_CrossRunRequestIDDedup() {
	for _, tc := range []struct {
		name    string
		enabled bool
		// Expected parent history; %[1]s is the child workflow ID, %[2]s is the run ID the first attempt created.
		parentHistory string
		// Expected error of RecordChildExecutionCompleted for the superseded run.
		closeNotFound bool
	}{
		{
			name:    "enabled: retry dedups to the run the first attempt created",
			enabled: true,
			parentHistory: `
  1 WorkflowExecutionStarted
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 StartChildWorkflowExecutionInitiated
  6 ChildWorkflowExecutionStarted {"WorkflowExecution":{"WorkflowId":"%[1]s","RunId":"%[2]s"}}
  7 WorkflowTaskScheduled
  8 ChildWorkflowExecutionTerminated {"WorkflowExecution":{"WorkflowId":"%[1]s","RunId":"%[2]s"}}`,
		},
		{
			name:    "disabled: retry fails and the created run is orphaned",
			enabled: false,
			parentHistory: `
  1 WorkflowExecutionStarted
  2 WorkflowTaskScheduled
  3 WorkflowTaskStarted
  4 WorkflowTaskCompleted
  5 StartChildWorkflowExecutionInitiated
  6 StartChildWorkflowExecutionFailed {"WorkflowId":"%[1]s","Cause":1}
  7 WorkflowTaskScheduled`,
			closeNotFound: true,
		},
	} {
		s.Run(tc.name, func(s *ChildWorkflowSuite) {
			env := testcore.NewEnv(s.T(),
				testcore.WithDynamicConfig(dynamicconfig.EnableCrossRunRequestIDDedup, tc.enabled),
				testcore.WithDynamicConfig(dynamicconfig.WorkflowIdReuseMinimalInterval, 0))
			tv := env.Tv()
			childID := tv.WithWorkflowIDNumber(1).WorkflowID()

			parent, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
				RequestId:    uuid.NewString(),
				Namespace:    env.Namespace().String(),
				WorkflowId:   tv.WorkflowID(),
				WorkflowType: tv.WorkflowType(),
				TaskQueue:    tv.TaskQueue(),
			})
			s.NoError(err)

			// Terminating C1 makes its close task notify the parent. If that notification arrives first,
			// the parent records C1 as started and terminated whatever the flag is, and the start-child
			// retry finds no pending child and does nothing. Hold the notification until the parent has
			// recorded the retry's outcome.
			var releaseChildClose atomic.Bool
			childCloseHeld := make(chan struct{})
			var childCloseHeldOnce sync.Once
			recordChildCompleted := testcore.OnEndpoint(historyservice.HistoryService_RecordChildExecutionCompleted_FullMethodName)
			env.InjectFailpoint(grpcfaults.UnaryCall.Before(), recordChildCompleted).CallWith(func(_ context.Context, _ *historyservice.RecordChildExecutionCompletedRequest) error {
				if releaseChildClose.Load() {
					return nil
				}
				childCloseHeldOnce.Do(func() { close(childCloseHeld) })
				return serviceerror.NewUnavailable("hold child close notification")
			})

			type supersede struct {
				firstRunID, currentRunID string
				err                      error
			}
			supersededCh := make(chan supersede, 1)
			childCloseErrCh := make(chan error, 1)
			var firstChildStart atomic.Bool
			startChild := testcore.OnEndpoint(historyservice.HistoryService_StartWorkflowExecution_FullMethodName)
			env.InjectFailpoint(grpcfaults.UnaryCall.After(), startChild).CallWith(func(_ context.Context, result grpcfaults.Result) error {
				r := result.Request.(*historyservice.StartWorkflowExecutionRequest)
				if r.GetParentExecutionInfo() == nil || result.Err != nil || !firstChildStart.CompareAndSwap(false, true) {
					return nil
				}
				// The child run is created. Supersede it with another start of the same workflow ID, then
				// fail the response so the start-child transfer task retries with the same request ID.
				startResp, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
					RequestId:                uuid.NewString(),
					Namespace:                env.Namespace().String(),
					WorkflowId:               childID,
					WorkflowType:             tv.WorkflowType(),
					TaskQueue:                tv.TaskQueue(),
					WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING,
				})
				supersededCh <- supersede{
					firstRunID:   result.Response.(*historyservice.StartWorkflowExecutionResponse).GetRunId(),
					currentRunID: startResp.GetRunId(),
					err:          err,
				}
				// Keep the start-child retry behind the superseded run's close notification.
				if err == nil {
					select {
					case <-childCloseHeld:
					case <-s.Context().Done():
					}
				}
				return serviceerror.NewUnavailable("lost start child response")
			})
			env.InjectFailpoint(grpcfaults.UnaryCall.After(), recordChildCompleted).CallWith(func(_ context.Context, result grpcfaults.Result) error {
				select {
				case childCloseErrCh <- result.Err:
				default:
				}
				return nil
			})

			_, err = env.TaskPoller().PollAndHandleWorkflowTask(tv,
				func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
					return &workflowservice.RespondWorkflowTaskCompletedRequest{
						Commands: []*commandpb.Command{{
							CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
							Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
								StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
									WorkflowId:   childID,
									WorkflowType: tv.WorkflowType(),
									TaskQueue:    tv.TaskQueue(),
								},
							},
						}},
					}, nil
				})
			s.NoError(err)

			superseded := s.Rcv(supersededCh)
			s.NoError(superseded.err)
			s.NotEqual(superseded.firstRunID, superseded.currentRunID)

			parentExecution := &commonpb.WorkflowExecution{WorkflowId: tv.WorkflowID(), RunId: parent.RunId}
			s.Await(func(s *ChildWorkflowSuite) {
				events := env.RequireHistory(s, parentExecution)
				s.GreaterOrEqual(len(events), 6)
				s.Contains([]enumspb.EventType{
					enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
					enumspb.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
				}, events[5].GetEventType())
			}, await.Timeout(30*time.Second), await.PollBackoff(200*time.Millisecond))

			releaseChildClose.Store(true)
			childCloseErr := s.Rcv(childCloseErrCh)
			if tc.closeNotFound {
				var notFound *serviceerror.NotFound
				s.ErrorAs(childCloseErr, &notFound)
			} else {
				s.NoError(childCloseErr)
			}

			s.EqualHistoryEvents(fmt.Sprintf(tc.parentHistory, childID, superseded.firstRunID),
				env.RequireHistory(s, parentExecution))

			desc, err := env.FrontendClient().DescribeWorkflowExecution(s.Context(), &workflowservice.DescribeWorkflowExecutionRequest{
				Namespace: env.Namespace().String(),
				Execution: &commonpb.WorkflowExecution{WorkflowId: childID},
			})
			s.NoError(err)
			s.Equal(superseded.currentRunID, desc.GetWorkflowExecutionInfo().GetExecution().GetRunId())
			s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, desc.GetWorkflowExecutionInfo().GetStatus())
		})
	}
}
