package tests

import (
	"fmt"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/taskpoller"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

func (s *CancelWorkflowSuite) TestCancelExistingChildAfterStartingSameIDInDifferentNamespace() {
	env := testcore.NewEnv(s.T(),
		testcore.WithDedicatedCluster(),
		testcore.WithDynamicConfig(dynamicconfig.EnableCrossNamespaceCommands, true),
	)
	parent := env.Tv().Sub("parent")
	child := env.Tv().Sub("child")

	_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:           parent.RequestID(),
		Namespace:           env.Namespace().String(),
		WorkflowId:          parent.WorkflowID(),
		WorkflowType:        parent.WorkflowType(),
		TaskQueue:           parent.TaskQueue(),
		WorkflowRunTimeout:  durationpb.New(time.Minute),
		WorkflowTaskTimeout: durationpb.New(10 * time.Second),
	})
	s.NoError(err)

	startChild := func(targetNamespace string) *commandpb.Command {
		return &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_StartChildWorkflowExecutionCommandAttributes{
				StartChildWorkflowExecutionCommandAttributes: &commandpb.StartChildWorkflowExecutionCommandAttributes{
					Namespace:    targetNamespace, //nolint:staticcheck // Exercise the namespace field sent by workers.
					WorkflowId:   child.WorkflowID(),
					WorkflowType: child.WorkflowType(),
					TaskQueue:    child.TaskQueue(),
				},
			},
		}
	}
	poller := taskpoller.New(s.T(), env.FrontendClient(), env.Namespace().String())
	_, err = poller.PollAndHandleWorkflowTask(parent,
		func(*workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{startChild(env.Namespace().String())},
			}, nil
		}, taskpoller.WithContext(s.Context()))
	s.NoError(err)

	_, err = poller.PollAndHandleWorkflowTask(parent,
		func(task *workflowservice.PollWorkflowTaskQueueResponse) (*workflowservice.RespondWorkflowTaskCompletedRequest, error) {
			s.ContainsHistoryEvents("ChildWorkflowExecutionStarted", task.GetHistory().GetEvents())
			cancelChild := &commandpb.Command{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_RequestCancelExternalWorkflowExecutionCommandAttributes{
					RequestCancelExternalWorkflowExecutionCommandAttributes: &commandpb.RequestCancelExternalWorkflowExecutionCommandAttributes{
						Namespace:         env.Namespace().String(), //nolint:staticcheck // Exercise the namespace field sent by workers.
						WorkflowId:        child.WorkflowID(),
						ChildWorkflowOnly: true,
					},
				},
			}
			return &workflowservice.RespondWorkflowTaskCompletedRequest{
				Commands: []*commandpb.Command{startChild(env.ExternalNamespace().String()), cancelChild},
			}, nil
		}, taskpoller.WithContext(s.Context()))
	s.NoError(err)

	s.ContainsHistoryEvents(fmt.Sprintf(`
WorkflowTaskCompleted
StartChildWorkflowExecutionInitiated {"Namespace":%q,"WorkflowId":%q}
RequestCancelExternalWorkflowExecutionInitiated {"Namespace":%q,"WorkflowExecution":{"WorkflowId":%q},"ChildWorkflowOnly":true}`,
		env.ExternalNamespace().String(), child.WorkflowID(), env.Namespace().String(), child.WorkflowID()),
		env.RequireHistory(s, parent.WorkflowExecution()))
}
