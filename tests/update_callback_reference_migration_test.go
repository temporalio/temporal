package tests

import (
	"fmt"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	chasmworkflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
)

type UpdateCallbackReferenceMigrationSuite struct {
	parallelsuite.Suite[*UpdateCallbackReferenceMigrationSuite]
}

func TestUpdateCallbackReferenceMigrationSuite(t *testing.T) {
	parallelsuite.Run(t, &UpdateCallbackReferenceMigrationSuite{})
}

func (s *UpdateCallbackReferenceMigrationSuite) TestWorkflowUpdateCallbackWithLegacyOnlyReference() {
	t := s.T()
	ctx := s.Context()
	env := testcore.NewEnv(t, append(enableUpdateCallbacksOpts(), testcore.WithDedicatedCluster())...)
	namespace := env.Namespace().String()
	const updateID, requestID = "update-id", "callback-request-id"
	const eventType = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED

	receiver, callbackURL := newNexusCompletionHandler(t)
	wf := newUpdateChildWorkflow(true)
	env.SdkWorker().RegisterWorkflow(wf)
	run, err := env.SdkClient().ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{TaskQueue: env.WorkerTaskQueue()}, wf, "initial")
	s.NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	request := &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace:         namespace,
		WorkflowExecution: execution,
		WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
		Request: &updatepb.Request{
			Meta:      &updatepb.Meta{UpdateId: updateID},
			Input:     &updatepb.Input{Name: "update", Args: &commonpb.Payloads{Payloads: []*commonpb.Payload{testcore.MustToPayload(t, "test")}}},
			RequestId: requestID,
			CompletionCallbacks: []*commonpb.Callback{{
				Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: callbackURL + "/callback"}},
			}},
		},
	}
	_, err = env.FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.NoError(err)

	assertStoredReference := func(wantCHASM bool) int64 {
		t.Helper()
		description, err := env.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: namespace, Execution: execution, Archetype: chasm.WorkflowArchetype,
		})
		s.NoError(err)
		state := description.GetDatabaseMutableState()
		legacy := state.GetExecutionState().GetRequestIds()[requestID]
		s.Equal(eventType, legacy.GetEventType())
		s.Positive(legacy.GetEventId())
		callbackNode := state.GetChasmNodes()["Updates$"+updateID+"$Callbacks#"+requestID+"-0"]
		s.NotNil(callbackNode.GetMetadata().GetComponentAttributes(), "expected the attached callback in persisted CHASM state")
		node := state.GetChasmNodes()["Updates#"+updateID]
		s.NotNil(node)
		var updateState chasmworkflowpb.UpdateState
		s.NoError(serialization.Decode(node.GetData(), &updateState))
		reference, found := updateState.GetCallbackAttachmentEventReferences()[requestID]
		s.Equal(wantCHASM, found)
		if wantCHASM {
			s.Equal(eventType, reference.GetEventType())
			s.Equal(legacy.GetEventId(), reference.GetEventId())
		}
		return legacy.GetEventId()
	}
	originalEventID := assertStoredReference(true)

	// Before the migration, the callback was stored in CHASM and its event reference was stored only in legacy state.
	chasmCtx, err := env.GetTestCluster().Host().ChasmContext(ctx)
	s.NoError(err)
	ref := chasm.NewComponentRef[*chasmworkflow.Workflow](chasm.ExecutionKey{
		NamespaceID: env.NamespaceID().String(), BusinessID: run.GetID(), RunID: run.GetRunID(),
	})
	_, _, err = chasm.UpdateComponent(chasmCtx, ref, func(wf *chasmworkflow.Workflow, ctx chasm.MutableContext, _ struct{}) (struct{}, error) {
		field, ok := wf.Updates[updateID]
		if !ok {
			return struct{}{}, fmt.Errorf("missing CHASM Update %q", updateID)
		}
		delete(field.Get(ctx).CallbackAttachmentEventReferences, requestID)
		return struct{}{}, nil
	}, struct{}{})
	s.NoError(err)
	s.Equal(originalEventID, assertStoredReference(false))
	env.CloseShard(env.NamespaceID().String(), run.GetID())

	retry, err := env.FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.NoError(err)
	s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, retry.GetStage())
	retryRef := retry.GetLink().GetWorkflowEvent().GetRequestIdRef()
	s.Equal(requestID, retryRef.GetRequestId())
	s.Equal(eventType, retryRef.GetEventType())

	s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "complete-update", nil))
	completion := s.Rcv(receiver.requestCh)
	s.Equal(nexus.OperationStateSucceeded, completion.State)
	var result string
	s.NoError(completion.Result.Consume(&result))
	s.Equal("updated: test", result)
	s.Len(completion.Links, 1)
	backlink, err := commonnexus.ConvertNexusLinkToLinkWorkflowEvent(completion.Links[0])
	s.NoError(err)
	s.Equal(namespace, backlink.GetNamespace())
	s.Equal(run.GetID(), backlink.GetWorkflowId())
	s.Equal(run.GetRunID(), backlink.GetRunId())
	s.Equal(requestID, backlink.GetRequestIdRef().GetRequestId())
	s.Equal(eventType, backlink.GetRequestIdRef().GetEventType())
	s.Snd(receiver.requestCompleteCh, nil)

	s.Await(func(s *UpdateCallbackReferenceMigrationSuite) {
		description, err := env.SdkClient().DescribeWorkflowExecution(s.Context(), run.GetID(), run.GetRunID())
		s.NoError(err)
		s.Len(description.GetCallbacks(), 1)
		s.Equal(enumspb.CALLBACK_STATE_SUCCEEDED, description.GetCallbacks()[0].GetState())
		info := description.GetWorkflowExtendedInfo().GetRequestIdInfos()[requestID]
		s.Equal(originalEventID, info.GetEventId())
		s.Equal(eventType, info.GetEventType())
		s.False(info.GetBuffered())
	}, await.Timeout(20*time.Second))

	s.NoError(env.SdkClient().SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "stop", nil))
	s.NoError(run.Get(ctx, nil))
	history := env.SdkClient().GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		event, err := history.Next()
		s.NoError(err)
		for _, option := range event.GetWorkflowExecutionOptionsUpdatedEventAttributes().GetWorkflowUpdateOptions() {
			s.False(option.GetUpdateId() == updateID && option.GetAttachedRequestId() == requestID,
				"retry wrote another attachment at event %d", event.GetEventId())
		}
	}
	s.Empty(receiver.requestCh)
}
