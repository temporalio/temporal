package workflow

import (
	"context"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	chasmcallback "go.temporal.io/server/chasm/lib/callback"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/log"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/service/history/historybuilder"
	"go.temporal.io/server/service/history/hsm/callbacks"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow/update"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testCompletionCallbacks(n int) []*commonpb.Callback {
	cbs := make([]*commonpb.Callback, n)
	for i := range cbs {
		cbs[i] = &commonpb.Callback{
			Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{Url: "http://localhost/callback"},
			},
		}
	}
	return cbs
}

// enableChasmCallbacks turns on the CHASM callback path and caps the execution at
// maxCallbacks. It returns a fresh mutable state built against the reconfigured shard.
func (s *mutableStateSuite) enableChasmCallbacks(maxCallbacks int) *MutableStateImpl {
	s.mockConfig.EnableChasm = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockConfig.EnableCHASMCallbacks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockConfig.EnableWorkflowUpdateCallbacks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)

	chasmRegistry := chasm.NewRegistry(log.NewTestLogger())
	s.Require().NoError(chasmRegistry.Register(chasmworkflow.NewLibrary(chasmworkflow.NewRegistry())))
	s.mockShard.SetChasmRegistry(chasmRegistry)

	cfg := test.NewCallbacksValidatorConfig()
	cfg.MaxCallbacksPerExecution = func(string) int { return maxCallbacks }
	s.mockShard.SetCallbackValidator(test.NewCallbacksValidator(s.T(), cfg))

	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	return NewMutableState(
		s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, tests.WorkflowID, tests.RunID, time.Now().UTC(),
	)
}

func (s *mutableStateSuite) chasmWorkflowComponent(ms *MutableStateImpl) *chasmworkflow.Workflow {
	wf, _, err := ms.ChasmWorkflowComponentReadOnly(context.Background())
	s.Require().NoError(err)
	return wf
}

func (s *mutableStateSuite) TestUpdatePendingEventIDsMaintainsExistingCHASMStateAcrossGateChanges() {
	ms := s.enableChasmCallbacks(10)

	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				RequestId:           "start-request-id",
				CompletionCallbacks: testCompletionCallbacks(1),
			},
		},
	)
	s.Require().NoError(err)

	wf, chasmCtx, err := ms.ChasmWorkflowComponent(context.Background())
	s.Require().NoError(err)

	const (
		signalRequestID   = "signal-request-id"
		callbackRequestID = "callback-request-id"
	)
	s.Require().NoError(wf.AddIncomingSignalEvent(chasmCtx, signalRequestID, common.BufferedEventID))
	s.Require().NoError(wf.AddUpdateCompletionCallbacks(
		chasmCtx,
		timestamppb.Now(),
		chasmworkflow.UpdateCallbackAttachmentRequest{
			UpdateID:  "update-id",
			RequestID: callbackRequestID,
			Callbacks: testCompletionCallbacks(1),
			EventReference: &chasmworkflow.CallbackAttachmentEventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				EventID:   common.BufferedEventID,
			},
		},
	))

	// Update callback references are finalized independently of the signal-backlink preview.
	s.mockConfig.EnableCHASMSignalBacklinks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	s.Require().NoError(ms.updatePendingEventIDs(historybuilder.BufferedEventIDs{
		UpdateCallbackEventIDs: map[historybuilder.UpdateCallbackRequestKey]int64{
			{UpdateID: "update-id", RequestID: callbackRequestID, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED}: 12,
		},
	}))
	s.Require().NoError(ms.repairSignalBacklinks(map[string]int64{signalRequestID: 11}))
	s.Equal(common.BufferedEventID, wf.IncomingSignals[signalRequestID].Get(chasmCtx).GetEventId())
	callbackReference, found := wf.CallbackAttachmentEventReference(chasmCtx, "update-id", callbackRequestID)
	s.True(found)
	s.Equal(int64(12), callbackReference.EventID)

	const (
		secondSignalRequestID   = "second-signal-request-id"
		secondCallbackRequestID = "second-callback-request-id"
	)
	s.Require().NoError(wf.AddIncomingSignalEvent(chasmCtx, secondSignalRequestID, common.BufferedEventID))
	s.Require().NoError(wf.AddUpdateCompletionCallbacks(
		chasmCtx,
		timestamppb.Now(),
		chasmworkflow.UpdateCallbackAttachmentRequest{
			UpdateID:  "update-id",
			RequestID: secondCallbackRequestID,
			Callbacks: testCompletionCallbacks(1),
			EventReference: &chasmworkflow.CallbackAttachmentEventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				EventID:   common.BufferedEventID,
			},
		},
	))

	// Disabling Update callbacks stops new callback attachment but does not leave an existing
	// buffered reference inconsistent with its history event.
	s.mockConfig.EnableCHASMSignalBacklinks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	s.mockConfig.EnableWorkflowUpdateCallbacks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	s.Require().NoError(ms.updatePendingEventIDs(historybuilder.BufferedEventIDs{
		UpdateCallbackEventIDs: map[historybuilder.UpdateCallbackRequestKey]int64{
			{UpdateID: "update-id", RequestID: secondCallbackRequestID, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED}: 22,
		},
	}))
	s.Require().NoError(ms.repairSignalBacklinks(map[string]int64{secondSignalRequestID: 21}))
	s.Equal(int64(21), wf.IncomingSignals[secondSignalRequestID].Get(chasmCtx).GetEventId())
	callbackReference, found = wf.CallbackAttachmentEventReference(chasmCtx, "update-id", secondCallbackRequestID)
	s.True(found)
	s.Equal(int64(22), callbackReference.EventID)
}

func (s *mutableStateSuite) TestApplyUpdateRequestIDAndCallbacksDoesNotInventAttachmentReference() {
	ms := s.enableChasmCallbacks(10)
	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				RequestId:           "start-request-id",
				CompletionCallbacks: testCompletionCallbacks(1),
			},
		},
	)
	s.Require().NoError(err)

	wf, chasmCtx, err := ms.ChasmWorkflowComponent(context.Background())
	s.Require().NoError(err)
	const (
		updateID  = "update-id"
		requestID = "request-id"
	)
	completionCallbacks := testCompletionCallbacks(1)
	s.Require().NoError(wf.AddUpdateCompletionCallbacks(
		chasmCtx,
		timestamppb.Now(),
		chasmworkflow.UpdateCallbackAttachmentRequest{
			UpdateID:  updateID,
			RequestID: requestID,
			Callbacks: completionCallbacks,
			EventReference: &chasmworkflow.CallbackAttachmentEventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
				EventID:   11,
			},
		},
	))
	// Simulate pre-reference callback state whose legacy attachment entry is unavailable.
	wf.Updates[updateID].Get(chasmCtx).CallbackAttachmentEventReferences = nil

	s.Require().NoError(ms.applyUpdateRequestIDAndCallbacks(
		&historypb.HistoryEvent{
			EventId:   12,
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
			EventTime: timestamppb.Now(),
		},
		updateID,
		requestID,
		completionCallbacks,
	))

	_, legacyReferenceFound := ms.executionState.RequestIds[requestID]
	s.False(legacyReferenceFound)
	_, chasmReferenceFound := wf.CallbackAttachmentEventReference(chasmCtx, updateID, requestID)
	s.False(chasmReferenceFound)
}

func (s *mutableStateSuite) TestApplyUpdateRequestIDAndCallbacksPreservesOlderLegacyAttachment() {
	ms := s.enableChasmCallbacks(10)
	wf, chasmCtx, err := ms.ChasmWorkflowComponent(s.T().Context())
	s.Require().NoError(err)

	const updateID, requestID = "update-id", "request-id"
	event := &historypb.HistoryEvent{
		EventId:   11,
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
		EventTime: timestamppb.Now(),
	}
	completionCallbacks := testCompletionCallbacks(1)
	s.Require().NoError(ms.applyUpdateRequestIDAndCallbacks(event, updateID, requestID, completionCallbacks))

	// Simulate an older server that stored the callback in CHASM and its reference in legacy state.
	updateComponent := wf.Updates[updateID].Get(chasmCtx)
	updateComponent.CallbackAttachmentEventReferences = nil

	s.Require().NoError(ms.applyUpdateRequestIDAndCallbacks(event, updateID, requestID, completionCallbacks))

	s.Len(updateComponent.Callbacks, 1)
	_, found := wf.CallbackAttachmentEventReference(chasmCtx, updateID, requestID)
	s.False(found)
	legacy := ms.executionState.RequestIds[requestID]
	s.Equal(event.GetEventId(), legacy.GetEventId())
	s.Equal(event.GetEventType(), legacy.GetEventType())
}

func (s *mutableStateSuite) TestFlushBufferedCallbackReferencesWithSharedRequestID() {
	ms := s.enableChasmCallbacks(10)
	const requestID = "shared-request-id"
	addAttachment := func(updateID string) *historypb.HistoryEvent {
		event := ms.hBuilder.AddWorkflowExecutionOptionsUpdatedEvent(nil, false, "", nil, nil, "", nil, nil, false,
			[]*historypb.WorkflowExecutionOptionsUpdatedEventAttributes_WorkflowUpdateOptionsUpdate{{
				UpdateId:                    updateID,
				AttachedRequestId:           requestID,
				AttachedCompletionCallbacks: testCompletionCallbacks(1),
			}},
		)
		s.Require().Equal(common.BufferedEventID, event.GetEventId())
		s.Require().NoError(ms.ApplyWorkflowExecutionOptionsUpdatedEvent(event))
		return event
	}
	first := addAttachment("update-1")
	duplicate := addAttachment("update-1")
	second := addAttachment("update-2")
	signal := ms.hBuilder.AddWorkflowExecutionSignaledEvent("signal", nil, "", nil, nil, requestID, nil)

	// Older persistence stored buffered legacy entries without an index.
	const legacyOnlyRequestID = "legacy-only-request-id"
	legacyOnlyEvent := ms.hBuilder.AddWorkflowExecutionOptionsUpdatedEvent(nil, false, legacyOnlyRequestID, nil, nil, "", nil, nil, false, nil)
	ms.AttachRequestID(legacyOnlyRequestID, legacyOnlyEvent.GetEventType(), common.BufferedEventID)

	// Reload the persisted buffer and round trip the legacy state before assigning durable IDs.
	nextEventID := ms.GetNextEventID()
	mutation, err := ms.hBuilder.Finish(false)
	s.Require().NoError(err)
	ms.hBuilder = historybuilder.New(ms.timeSource, nil, ms.GetCurrentVersion(), nextEventID, mutation.MemBufferBatch, ms.metricsHandler, ms.config.MaximumEventBatchSizeInBytes)
	serialized, err := proto.Marshal(ms.executionState)
	s.Require().NoError(err)
	ms.executionState = &persistencespb.WorkflowExecutionState{}
	s.Require().NoError(proto.Unmarshal(serialized, ms.executionState))
	s.Equal(int32(1), ms.executionState.RequestIds[requestID].GetBufferedEventPosition())
	s.Zero(ms.executionState.RequestIds[legacyOnlyRequestID].GetBufferedEventPosition())

	s.Require().NoError(ms.updatePendingEventIDs(ms.hBuilder.FlushBufferToCurrentBatch()))
	s.Require().NoError(ms.updatePendingEventIDs(ms.hBuilder.FlushBufferToCurrentBatch()))
	legacy := ms.executionState.RequestIds[requestID]
	s.Equal(first.GetEventId(), legacy.GetEventId())
	s.Equal(first.GetEventType(), legacy.GetEventType())
	s.Zero(legacy.GetBufferedEventPosition())
	s.Positive(legacyOnlyEvent.GetEventId())
	s.Equal(legacyOnlyEvent.GetEventId(), ms.executionState.RequestIds[legacyOnlyRequestID].GetEventId())

	wf, ctx, err := ms.ChasmWorkflowComponentReadOnly(context.Background())
	s.Require().NoError(err)
	for updateID, event := range map[string]*historypb.HistoryEvent{"update-1": first, "update-2": second} {
		s.Positive(event.GetEventId())
		reference, found := wf.CallbackAttachmentEventReference(ctx, updateID, requestID)
		s.True(found)
		s.Equal(chasmworkflow.CallbackAttachmentEventReference{EventType: event.GetEventType(), EventID: event.GetEventId()}, reference)
		s.NotEqual(duplicate.GetEventId(), reference.EventID)
		s.NotEqual(signal.GetEventId(), reference.EventID)
	}
}

func (s *mutableStateSuite) TestReloadAndFlushBufferedUpdateCallbacksAfterDisablingMirroring() {
	ctx := s.T().Context()
	ms := s.enableChasmCallbacks(10)
	s.Require().NoError(s.mockShard.ChasmRegistry().Register(chasmcallback.NewNilLibrary()))
	s.startWithCompletionCallbacks(ms, 0)
	wft, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.Require().NoError(err)
	_, _, err = ms.AddWorkflowTaskStartedEvent(wft.ScheduledEventID, "", &taskqueuepb.TaskQueue{Name: "test-task-queue"}, "", nil, nil, nil, false, nil, 0, "", nil)
	s.Require().NoError(err)

	const eventType = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
	addAttachment := func(updateID, requestID string) {
		event, err := ms.AddWorkflowExecutionOptionsUpdatedEvent(nil, false, "", nil, nil, "", nil, nil, false,
			[]*historypb.WorkflowExecutionOptionsUpdatedEventAttributes_WorkflowUpdateOptionsUpdate{{
				UpdateId:                    updateID,
				AttachedRequestId:           requestID,
				AttachedCompletionCallbacks: testCompletionCallbacks(1),
			}},
		)
		s.Require().NoError(err)
		s.Equal(common.BufferedEventID, event.GetEventId())
	}
	const mirroredUpdateID, mirroredRequestID = "mirrored-update", "mirrored-request"
	const chasmOnlyUpdateID, chasmOnlyRequestID = "chasm-only-update", "chasm-only-request"
	const reusedRequestUpdateID = "reused-request-update"
	s.mockConfig.EnableUpdateCallbackRequestIDMirroring = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	addAttachment(mirroredUpdateID, mirroredRequestID)
	s.mockConfig.EnableUpdateCallbackRequestIDMirroring = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	addAttachment(chasmOnlyUpdateID, chasmOnlyRequestID)
	addAttachment(reusedRequestUpdateID, mirroredRequestID)

	mutation, _, err := ms.CloseTransactionAsMutation(ctx, historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Require().Len(mutation.NewBufferedEvents, 3)
	serialized, err := proto.Marshal(ms.CloneToProto())
	s.Require().NoError(err)
	var dbState persistencespb.WorkflowMutableState
	s.Require().NoError(proto.Unmarshal(serialized, &dbState))
	reloaded, err := NewMutableStateFromDB(s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, &dbState, 1)
	s.Require().NoError(err)

	wf, chasmCtx, err := reloaded.ChasmWorkflowComponentReadOnly(ctx)
	s.Require().NoError(err)
	mirroredKey := historybuilder.UpdateCallbackRequestKey{UpdateID: mirroredUpdateID, RequestID: mirroredRequestID, EventType: eventType}
	keys := []historybuilder.UpdateCallbackRequestKey{
		mirroredKey,
		{UpdateID: chasmOnlyUpdateID, RequestID: chasmOnlyRequestID, EventType: eventType},
		{UpdateID: reusedRequestUpdateID, RequestID: mirroredRequestID, EventType: eventType},
	}
	for _, key := range keys {
		ref, found := wf.CallbackAttachmentEventReference(chasmCtx, key.UpdateID, key.RequestID)
		s.Require().True(found)
		s.Equal(chasmworkflow.CallbackAttachmentEventReference{EventType: eventType, EventID: common.BufferedEventID}, ref)
	}
	s.Equal(int32(1), reloaded.GetExecutionState().GetRequestIds()[mirroredRequestID].GetBufferedEventPosition())
	s.NotContains(reloaded.GetExecutionState().GetRequestIds(), chasmOnlyRequestID)

	ids := reloaded.hBuilder.FlushBufferToCurrentBatch()
	s.Require().NoError(reloaded.updatePendingEventIDs(ids))
	wf, chasmCtx, err = reloaded.ChasmWorkflowComponentReadOnly(ctx)
	s.Require().NoError(err)
	for _, key := range keys {
		eventID := ids.UpdateCallbackEventIDs[key]
		s.Positive(eventID)
		ref, found := wf.CallbackAttachmentEventReference(chasmCtx, key.UpdateID, key.RequestID)
		s.Require().True(found)
		s.Equal(chasmworkflow.CallbackAttachmentEventReference{EventType: eventType, EventID: eventID}, ref)
	}
	legacy := reloaded.GetExecutionState().GetRequestIds()[mirroredRequestID]
	s.Equal(eventType, legacy.GetEventType())
	s.Equal(ids.UpdateCallbackEventIDs[mirroredKey], legacy.GetEventId())
	s.Zero(legacy.GetBufferedEventPosition())
	s.NotContains(reloaded.GetExecutionState().GetRequestIds(), chasmOnlyRequestID)
}

func (s *mutableStateSuite) TestFlushBufferedAdmittedCallbackReferenceReplacesFrameworkPlaceholder() {
	ms := s.enableChasmCallbacks(10)
	const updateID, requestID = "admitted-update", "admitted-request"
	ms.AttachChasmRequestID(requestID)
	s.Require().NotNil(ms.executionState.RequestIds[requestID].GetAttachTime())
	event, err := ms.AddWorkflowExecutionUpdateAdmittedEvent(&updatepb.Request{
		Meta:                &updatepb.Meta{UpdateId: updateID},
		RequestId:           requestID,
		CompletionCallbacks: testCompletionCallbacks(1),
	}, enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, event.GetEventId())
	s.Require().NoError(ms.updatePendingEventIDs(ms.hBuilder.FlushBufferToCurrentBatch()))
	s.Require().Positive(event.GetEventId())

	wf, ctx, err := ms.ChasmWorkflowComponentReadOnly(context.Background())
	s.Require().NoError(err)
	ref, found := wf.CallbackAttachmentEventReference(ctx, updateID, requestID)
	s.True(found)
	s.Equal(chasmworkflow.CallbackAttachmentEventReference{EventType: event.GetEventType(), EventID: event.GetEventId()}, ref)
	legacy := ms.executionState.RequestIds[requestID]
	s.Nil(legacy.GetAttachTime())
	s.Equal(event.GetEventType(), legacy.GetEventType())
	s.Equal(event.GetEventId(), legacy.GetEventId())
}

func (s *mutableStateSuite) TestAcceptedUpdateCallbackRetryUsesLegacyDedupWithoutCHASM() {
	ms := s.mutableState
	s.Require().False(ms.ChasmEnabled())
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	s.assertAcceptedUpdateCallbackRetryUsesLegacyDedup(ms)
}

func (s *mutableStateSuite) TestAcceptedUpdateCallbackRetryUsesLegacyDedupWhenRegistrationDisabled() {
	ms := s.enableChasmCallbacks(10)
	s.mockConfig.EnableWorkflowUpdateCallbacks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{RequestId: "start-request-id"},
		},
	)
	s.Require().NoError(err)
	s.Require().NotNil(s.chasmWorkflowComponent(ms))
	s.Require().False(ms.StoresUpdateCallbacksInChasm())
	s.assertAcceptedUpdateCallbackRetryUsesLegacyDedup(ms)
}

func (s *mutableStateSuite) assertAcceptedUpdateCallbackRetryUsesLegacyDedup(ms *MutableStateImpl) {
	const updateID, requestID = "accepted-update", "attachment-request"
	_, err := ms.AddWorkflowExecutionUpdateAcceptedEvent(updateID, "message-id", 1, &updatepb.Request{
		Meta: &updatepb.Meta{UpdateId: updateID},
	})
	s.Require().NoError(err)

	ctx := s.T().Context()
	upd := update.NewRegistry(ms).Find(ctx, updateID)
	s.Require().NotNil(upd)
	store := WithEffects(effect.Immediate(ctx), ms)
	request := &updatepb.Request{
		Meta:                &updatepb.Meta{UpdateId: updateID},
		RequestId:           requestID,
		CompletionCallbacks: testCompletionCallbacks(1),
	}

	before := ms.NumBufferedEvents()
	written, err := upd.AttachCallbacks(request, store)
	s.Require().NoError(err)
	s.True(written)
	s.True(ms.HasRequestID(requestID))
	s.Equal(before+1, ms.NumBufferedEvents())

	written, err = upd.AttachCallbacks(request, store)
	s.Require().NoError(err)
	s.False(written)
	s.Equal(before+1, ms.NumBufferedEvents())
}

func (s *mutableStateSuite) TestHasCallbackAttachmentUsesCHASMWithoutLegacyRequestID() {
	ms := s.enableChasmCallbacks(10)
	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				RequestId:           "start-request-id",
				CompletionCallbacks: testCompletionCallbacks(1),
			},
		},
	)
	s.Require().NoError(err)

	const (
		updateID  = "update-id"
		requestID = "request-id"
	)
	wf, chasmCtx, err := ms.ChasmWorkflowComponent(context.Background())
	s.Require().NoError(err)
	s.Require().NoError(wf.AddUpdateCompletionCallbacks(
		chasmCtx,
		timestamppb.Now(),
		chasmworkflow.UpdateCallbackAttachmentRequest{
			UpdateID:  updateID,
			RequestID: requestID,
			Callbacks: testCompletionCallbacks(1),
			EventReference: &chasmworkflow.CallbackAttachmentEventReference{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
				EventID:   12,
			},
		},
	))
	s.NotContains(ms.executionState.RequestIds, requestID)

	attached, err := (MutableStateWithEffects{MutableState: ms}).HasCallbackAttachment(updateID, requestID)
	s.Require().NoError(err)
	s.True(attached)

	// Older servers attached these callbacks in CHASM but recorded only a workflow-wide reference.
	wf.Updates[updateID].Get(chasmCtx).CallbackAttachmentEventReferences = nil
	ms.AttachRequestID(requestID, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 12)
	store := MutableStateWithEffects{MutableState: ms}
	attached, err = store.HasCallbackAttachment(updateID, requestID)
	s.Require().NoError(err)
	s.True(attached)
	attached, err = store.HasCallbackAttachment("other-update", requestID)
	s.Require().NoError(err)
	s.False(attached)
}

func (s *mutableStateSuite) addBufferedLegacyAdmission(requestID string) (*updatepb.Request, *historypb.HistoryEvent) {
	s.T().Helper()
	ms := s.mutableState
	s.Require().False(ms.ChasmEnabled())
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	request := &updatepb.Request{
		Meta:                &updatepb.Meta{UpdateId: "update-id"},
		RequestId:           requestID,
		CompletionCallbacks: testCompletionCallbacks(1),
	}
	admitted, err := ms.AddWorkflowExecutionUpdateAdmittedEvent(request, enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, admitted.GetEventId())
	return request, admitted
}

func (s *mutableStateSuite) assertLegacyRequestReference(requestID string, event *historypb.HistoryEvent) {
	s.T().Helper()
	info := s.mutableState.GetExecutionState().GetRequestIds()[requestID]
	s.Require().Positive(event.GetEventId())
	s.Equal(event.GetEventType(), info.GetEventType())
	s.Equal(event.GetEventId(), info.GetEventId())
}

func (s *mutableStateSuite) TestFlushBufferedLegacyUpdateRequestID() {
	const requestID = "admitted-request"
	_, admitted := s.addBufferedLegacyAdmission(requestID)
	s.mutableState.FlushBufferedEvents()
	s.assertLegacyRequestReference(requestID, admitted)
}

func (s *mutableStateSuite) TestFlushBufferedLegacyUpdateRequestIDSharedWithSignal() {
	const requestID = "shared-request"
	_, admitted := s.addBufferedLegacyAdmission(requestID)
	signal, err := s.mutableState.AddWorkflowExecutionSignaled("signal", nil, "", nil, requestID, nil)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, signal.GetEventId())

	s.mutableState.FlushBufferedEvents()
	s.assertLegacyRequestReference(requestID, admitted)
}

func (s *mutableStateSuite) TestFlushBufferedLegacyUpdateRequestIDSharedWithOptionsUpdated() {
	const requestID = "shared-request"
	request, _ := s.addBufferedLegacyAdmission(requestID)
	options, err := s.mutableState.AddWorkflowExecutionOptionsUpdatedEvent(nil, false, "", nil, nil, "", nil, nil, false,
		[]*historypb.WorkflowExecutionOptionsUpdatedEventAttributes_WorkflowUpdateOptionsUpdate{{
			UpdateId: request.GetMeta().GetUpdateId(), AttachedRequestId: requestID, AttachedCompletionCallbacks: request.GetCompletionCallbacks(),
		}})
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, options.GetEventId())

	s.mutableState.FlushBufferedEvents()
	s.assertLegacyRequestReference(requestID, options)
}

func (s *mutableStateSuite) TestFlushBufferedLegacyUpdateRequestIDPreservesAcceptance() {
	const requestID = "accepted-request"
	request, _ := s.addBufferedLegacyAdmission(requestID)
	accepted, err := s.mutableState.AddWorkflowExecutionUpdateAcceptedEvent(request.GetMeta().GetUpdateId(), "accepted-message", 1, request)
	s.Require().NoError(err)
	s.assertLegacyRequestReference(requestID, accepted)

	s.mutableState.FlushBufferedEvents()
	s.assertLegacyRequestReference(requestID, accepted)
}

func (s *mutableStateSuite) TestFlushBufferedRequestIDDoesNotRepairLaterAdmission() {
	ms := s.mutableState
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	const requestID = "shared-request"
	first, err := ms.AddWorkflowExecutionUpdateAdmittedEvent(&updatepb.Request{
		Meta: &updatepb.Meta{UpdateId: "first-update"}, RequestId: requestID,
	}, enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
	s.Require().NoError(err)
	ms.FlushBufferedEvents()
	s.Require().Positive(first.GetEventId())
	s.Require().Equal(first.GetEventId(), ms.GetExecutionState().GetRequestIds()[requestID].GetEventId())

	second, err := ms.AddWorkflowExecutionUpdateAdmittedEvent(&updatepb.Request{
		Meta: &updatepb.Meta{UpdateId: "second-update"}, RequestId: requestID,
	}, enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, second.GetEventId())

	// An in-flight Workflow Task leaves the second admission buffered at transaction close.
	ms.executionInfo.WorkflowTaskScheduledEventId = first.GetEventId() + 1
	ms.executionInfo.WorkflowTaskStartedEventId = first.GetEventId() + 2
	s.Require().True(ms.HasStartedWorkflowTask())
	_, _, buffered, _, err := ms.closeTransactionPrepareEvents(historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Equal([]*historypb.HistoryEvent{second}, buffered)
	s.Equal(common.BufferedEventID, ms.GetExecutionState().GetRequestIds()[requestID].GetEventId())
}

func (s *mutableStateSuite) TestFlushBufferedSignalAndLegacyUpdateWithSharedRequestID() {
	s.mockConfig.EnableCHASMSignalBacklinks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	ms := s.enableChasmCallbacks(2)
	s.Require().True(ms.ChasmSignalBacklinksEnabled())
	const requestID = "shared-request"
	signal, err := ms.AddWorkflowExecutionSignaled("signal", nil, "", nil, requestID, nil)
	s.Require().NoError(err)
	admitted, err := ms.AddWorkflowExecutionUpdateAdmittedEvent(&updatepb.Request{
		Meta: &updatepb.Meta{UpdateId: "update-id"}, RequestId: requestID,
	}, enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, signal.GetEventId())
	s.Require().Equal(common.BufferedEventID, admitted.GetEventId())

	ms.FlushBufferedEvents()
	wf, chasmCtx, err := ms.ChasmWorkflowComponentReadOnly(s.T().Context())
	s.Require().NoError(err)
	s.Require().NotEqual(signal.GetEventId(), admitted.GetEventId())
	s.Equal(admitted.GetEventId(), ms.GetExecutionState().GetRequestIds()[requestID].GetEventId())
	s.Equal(common.BufferedEventID, wf.IncomingSignals[requestID].Get(chasmCtx).GetEventId())

	_, _, _, _, err = ms.closeTransactionPrepareEvents(historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Equal(signal.GetEventId(), wf.IncomingSignals[requestID].Get(chasmCtx).GetEventId())
}

func (s *mutableStateSuite) TestCloseTransactionPersistsSignalBacklinkAfterEarlyFlush() {
	s.mockConfig.EnableCHASMSignalBacklinks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	ms := s.enableChasmCallbacks(2)
	s.Require().True(ms.ChasmSignalBacklinksEnabled())

	const requestID = "signal-request"
	signal, err := ms.AddWorkflowExecutionSignaled("signal", nil, "", nil, requestID, nil)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, signal.GetEventId())

	ms.FlushBufferedEvents()
	s.Require().Positive(signal.GetEventId())
	s.False(ms.HasBufferedEvents())

	ctx := s.T().Context()
	wf, chasmCtx, err := ms.ChasmWorkflowComponentReadOnly(ctx)
	s.Require().NoError(err)
	s.Equal(common.BufferedEventID, wf.IncomingSignals[requestID].Get(chasmCtx).GetEventId())

	mutation, workflowEvents, err := ms.CloseTransactionAsMutation(ctx, historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Require().Len(workflowEvents, 1)
	s.Contains(workflowEvents[0].Events, signal)
	reloaded, err := chasm.NewTreeFromDB(
		mutation.UpsertChasmNodes, s.mockShard.ChasmRegistry(), ms, chasm.DefaultPathEncoder, s.logger, ms.metricsHandler,
	)
	s.Require().NoError(err)
	readCtx := chasm.NewContext(ctx, reloaded)
	component, err := reloaded.ComponentByPath(readCtx, nil)
	s.Require().NoError(err)
	s.Equal(signal.GetEventId(), component.(*chasmworkflow.Workflow).IncomingSignals[requestID].Get(readCtx).GetEventId())
}

func (s *mutableStateSuite) TestTransactionCloseLogsSignalBacklinkRepairFailure() {
	s.mockConfig.EnableCHASMSignalBacklinks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
	ms := s.enableChasmCallbacks(2)
	s.Require().True(ms.ChasmSignalBacklinksEnabled())

	signal, err := ms.AddWorkflowExecutionSignaled("signal", nil, "", nil, "signal-request", nil)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, signal.GetEventId())

	// Make the root unresolvable when transaction close attempts the repair.
	treeLogger := log.NewNoopLogger()
	ms.chasmTree = chasm.NewEmptyTree(chasm.NewRegistry(treeLogger), ms, chasm.DefaultPathEncoder, treeLogger, ms.metricsHandler)
	logger := log.NewMockLogger(s.controller)
	ms.logger = logger
	ms.FlushBufferedEvents()
	s.Require().Positive(signal.GetEventId())

	logger.EXPECT().Warn("Unable to repair buffered signal backlinks", gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any())
	history, _, _, _, err := ms.closeTransactionPrepareEvents(historyi.TransactionPolicyActive)
	s.Require().NoError(err)
	s.Require().Len(history, 1)
	s.Equal([]*historypb.HistoryEvent{signal}, history[0].Events)
}

func (s *mutableStateSuite) TestChasmCompletionCallbacks_ValidateCallbackAddition() {
	ms := s.enableChasmCallbacks(2)

	s.NoError(ms.ValidateCallbackAddition(nil, chasmworkflow.CallbackAddition{
		RequestID: "req-1",
		Callbacks: testCompletionCallbacks(2),
	}))

	err := ms.ValidateCallbackAddition(nil, chasmworkflow.CallbackAddition{
		RequestID: "req-1",
		Callbacks: testCompletionCallbacks(3),
	})
	var failedPrecondition *serviceerror.FailedPrecondition
	s.ErrorAs(err, &failedPrecondition)
	s.ErrorContains(err, "cannot attach more than 2 callbacks to an execution")
}

// Validation is left to request handlers, so attaching never checks the limits, and the totals
// track exactly what was attached.
func (s *mutableStateSuite) TestChasmCompletionCallbacks_AttachingDoesNotValidate() {
	ms := s.enableChasmCallbacks(2)

	_, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				RequestId:           "req-1",
				CompletionCallbacks: testCompletionCallbacks(3),
			},
		},
	)
	s.NoError(err)

	wf := s.chasmWorkflowComponent(ms)
	s.Len(wf.Callbacks, 3)
	s.Equal(int64(3), wf.GetCallbackMetadata().GetTotalCallbacksCount())
	s.NotZero(wf.GetCallbackMetadata().GetTotalCallbacksSize())
}

// The rebuild path replays events another cluster already committed. Re-checking the limit
// there would stall the replication task instead of protecting anything, so an over-limit
// event must still apply cleanly.
func (s *mutableStateSuite) TestChasmCompletionCallbacks_LimitNotEnforcedOnRebuildPath() {
	ms := s.enableChasmCallbacks(2)

	cbs := testCompletionCallbacks(3)
	startEvent := &historypb.HistoryEvent{
		EventId:   common.FirstEventID,
		EventTime: timestamppb.New(time.Now().UTC()),
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType:        &commonpb.WorkflowType{Name: "test-workflow-type"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "test-task-queue"},
				CompletionCallbacks: cbs,
			},
		},
	}

	err := ms.ApplyWorkflowExecutionStartedEvent(
		nil,
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		"req-1",
		startEvent,
	)
	s.NoError(err)

	wf := s.chasmWorkflowComponent(ms)
	s.Len(wf.Callbacks, 3)
	s.Equal(int64(3), wf.GetCallbackMetadata().GetTotalCallbacksCount())
}

// lowerCallbackLimits drops the execution-wide limits below anything the tests attach,
// simulating callbacks that were accepted before an operator lowered the limits.
func (s *mutableStateSuite) lowerCallbackLimits() {
	cfg := test.NewCallbacksValidatorConfig()
	cfg.MaxCallbacksPerExecution = func(string) int { return 1 }
	cfg.TotalCallbacksMaxSize = func(string) int { return 1 }
	s.mockShard.SetCallbackValidator(test.NewCallbacksValidator(s.T(), cfg))
}

// startWithCompletionCallbacks starts ms with n completion callbacks and completes its first
// workflow task, leaving it ready to continue-as-new or retry.
func (s *mutableStateSuite) startWithCompletionCallbacks(
	ms *MutableStateImpl,
	n int,
) (startEvent *historypb.HistoryEvent, completedEvent *historypb.HistoryEvent) {
	tq := &taskqueuepb.TaskQueue{Name: "test-task-queue"}
	startEvent, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				RequestId:           "req-1",
				WorkflowType:        &commonpb.WorkflowType{Name: "test-workflow-type"},
				TaskQueue:           tq,
				CompletionCallbacks: testCompletionCallbacks(n),
			},
		},
	)
	s.NoError(err)
	s.mockEventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(startEvent, nil).AnyTimes()

	wft, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	_, wft, err = ms.AddWorkflowTaskStartedEvent(wft.ScheduledEventID, "", tq, "", nil, nil, nil, false, nil, 0, "", nil)
	s.NoError(err)
	completedEvent, err = ms.AddWorkflowTaskCompletedEvent(
		wft,
		&workflowservice.RespondWorkflowTaskCompletedRequest{},
		workflowTaskCompletionLimits,
	)
	s.NoError(err)
	return startEvent, completedEvent
}

// requireCarriedOverCallbacks checks that the new run kept all of the previous run's callbacks,
// and that the lowered limits still reject anything newly attached to it.
func (s *mutableStateSuite) requireCarriedOverCallbacks(newRun historyi.MutableState, want int) {
	wf, _, err := newRun.ChasmWorkflowComponentReadOnly(context.Background())
	s.NoError(err)
	s.Len(wf.Callbacks, want)
	s.Equal(int64(want), wf.GetCallbackMetadata().GetTotalCallbacksCount())

	err = newRun.ValidateCallbackAddition(nil, chasmworkflow.CallbackAddition{
		RequestID: "req-new",
		Callbacks: testCompletionCallbacks(1),
	})
	var failedPrecondition *serviceerror.FailedPrecondition
	s.ErrorAs(err, &failedPrecondition)
}

// Callbacks carried over to a new run were validated when first attached. Re-validating them
// would fail the workflow task completing the continue-as-new, wedging the workflow, so they
// are kept as-is even though the execution is now above the limits.
func (s *mutableStateSuite) TestChasmCompletionCallbacks_ContinueAsNewKeepsCallbacksOverLimit() {
	ms := s.enableChasmCallbacks(10)
	_, completedEvent := s.startWithCompletionCallbacks(ms, 3)
	s.lowerCallbackLimits()

	_, newRun, err := ms.AddContinueAsNewEvent(
		context.Background(),
		completedEvent.GetEventId(),
		"",
		&commandpb.ContinueAsNewWorkflowExecutionCommandAttributes{
			WorkflowRunTimeout: ms.GetExecutionInfo().WorkflowRunTimeout,
		},
		nil,
	)
	s.NoError(err)
	s.requireCarriedOverCallbacks(newRun, 3)
}

func (s *mutableStateSuite) TestChasmCompletionCallbacks_RetryKeepsCallbacksOverLimit() {
	ms := s.enableChasmCallbacks(10)
	startEvent, _ := s.startWithCompletionCallbacks(ms, 3)
	s.lowerCallbackLimits()

	newRunID := uuid.NewString()
	newRun, err := NewMutableStateInChain(
		s.mockShard, s.mockEventsCache, s.logger, s.namespaceEntry, tests.WorkflowID, newRunID, time.Now().UTC(), ms,
	)
	s.NoError(err)
	s.NoError(SetupNewWorkflowForRetryOrCron(
		context.Background(),
		ms,
		newRun,
		nil,
		newRunID,
		startEvent.GetWorkflowExecutionStartedEventAttributes(),
		nil,
		nil,
		&failurepb.Failure{Message: "retryable failure"},
		time.Second,
		enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY,
	))
	s.requireCarriedOverCallbacks(newRun, 3)
}

// Validation must only read the CHASM tree: the update API calls it before deciding whether
// anything will be written at all.
func (s *mutableStateSuite) TestChasmCompletionCallbacks_ValidationIsReadOnly() {
	ms := s.enableChasmCallbacks(2)
	root, ok := ms.chasmTree.(*chasm.Node)
	s.True(ok)

	s.NoError(ms.ValidateCallbackAddition(nil, chasmworkflow.CallbackAddition{
		RequestID: "req-1",
		Callbacks: testCompletionCallbacks(2),
	}))
	err := ms.ValidateCallbackAddition(nil, chasmworkflow.CallbackAddition{
		RequestID: "req-1",
		Callbacks: testCompletionCallbacks(3),
	})
	var failedPrecondition *serviceerror.FailedPrecondition
	s.ErrorAs(err, &failedPrecondition)

	s.False(root.IsDirty())
}

// The aggregate validator only governs callbacks attached to the CHASM tree. An execution whose
// callbacks go to the HSM tree keeps the HSM limit and must not consult it, even when CHASM
// itself is enabled.
func (s *mutableStateSuite) TestHsmCompletionCallbacks_AggregateValidationNotApplied() {
	ms := s.enableChasmCallbacks(1)
	s.mockConfig.EnableCHASMCallbacks = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)

	s.NoError(ms.ValidateCallbackAddition(nil, chasmworkflow.CallbackAddition{
		RequestID: "req-1",
		Callbacks: testCompletionCallbacks(3),
	}))

	s.startWithCompletionCallbacks(ms, 3)
	s.Equal(3, callbacks.MachineCollection(ms.HSM()).Size())
	wf := s.chasmWorkflowComponent(ms)
	s.Empty(wf.Callbacks)
	s.Zero(wf.GetCallbackMetadata().GetTotalCallbacksCount())
}

// An Update's callbacks are validated when the Update is admitted, before it reaches a worker.
// Once the worker has accepted it, its callbacks are attached as-is: rejecting them then would
// fail the entire workflow task completion, not just the Update. Nor are callbacks reapplied by
// reset or NDC conflict resolution checked again.
func (s *mutableStateSuite) TestChasmUpdateCallbacks_AttachingDoesNotValidate() {
	ms := s.enableChasmCallbacks(10)
	s.startWithCompletionCallbacks(ms, 0)
	_, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)
	s.lowerCallbackLimits()

	updateRequest := func(updateID string) *updatepb.Request {
		return &updatepb.Request{
			Meta:                &updatepb.Meta{UpdateId: updateID},
			RequestId:           "req-" + updateID,
			CompletionCallbacks: testCompletionCallbacks(3),
		}
	}
	_, err = ms.AddWorkflowExecutionUpdateAcceptedEvent("accepted", "msg-id", 1, updateRequest("accepted"))
	s.NoError(err)
	_, err = ms.AddWorkflowExecutionUpdateAdmittedEvent(updateRequest("reapplied"), enumspb.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY)
	s.NoError(err)
	_, err = ms.AddWorkflowExecutionOptionsUpdatedEvent(
		nil, false, "req-attach", testCompletionCallbacks(3), nil, "", nil, nil, false, nil,
	)
	s.NoError(err)

	wf, ctx, err := ms.ChasmWorkflowComponentReadOnly(context.Background())
	s.NoError(err)
	s.Len(wf.Callbacks, 3)
	s.Len(wf.Updates["accepted"].Get(ctx).Callbacks, 3)
	s.Len(wf.Updates["reapplied"].Get(ctx).Callbacks, 3)
	s.Equal(int64(9), wf.GetCallbackMetadata().GetTotalCallbacksCount())
}

// Callbacks of an Update in flight are reserved against the limits until it is accepted. Accepting
// it moves them into the persisted totals, after which the Registry no longer reports them, so
// they are counted exactly once throughout.
func (s *mutableStateSuite) TestChasmUpdateCallbacks_InFlightReservedUntilAccepted() {
	ms := s.enableChasmCallbacks(3)
	s.startWithCompletionCallbacks(ms, 1)
	_, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	s.NoError(err)

	inFlight := chasmworkflow.CallbackAddition{UpdateID: "u1", RequestID: "req-u1", Callbacks: testCompletionCallbacks(2)}
	another := chasmworkflow.CallbackAddition{UpdateID: "u2", RequestID: "req-u2", Callbacks: testCompletionCallbacks(1)}
	var failedPrecondition *serviceerror.FailedPrecondition

	// One persisted and two in flight leave no room.
	err = ms.ValidateCallbackAddition([]chasmworkflow.CallbackAddition{inFlight}, another)
	s.ErrorAs(err, &failedPrecondition)
	s.ErrorContains(err, "(3 callbacks already attached)")
	// A retry of the in-flight request is not counted twice.
	s.NoError(ms.ValidateCallbackAddition([]chasmworkflow.CallbackAddition{inFlight}, inFlight))

	_, err = ms.AddWorkflowExecutionUpdateAcceptedEvent(inFlight.UpdateID, "msg-id", 1, &updatepb.Request{
		Meta:                &updatepb.Meta{UpdateId: inFlight.UpdateID},
		RequestId:           inFlight.RequestID,
		CompletionCallbacks: inFlight.Callbacks,
	})
	s.NoError(err)
	wf := s.chasmWorkflowComponent(ms)
	s.Equal(int64(3), wf.GetCallbackMetadata().GetTotalCallbacksCount())

	err = ms.ValidateCallbackAddition(nil, another)
	s.ErrorAs(err, &failedPrecondition)
	s.ErrorContains(err, "(3 callbacks already attached)")
	// Were the Registry still to report it, the persisted copy is recognized and not recounted.
	err = ms.ValidateCallbackAddition([]chasmworkflow.CallbackAddition{inFlight}, another)
	s.ErrorContains(err, "(3 callbacks already attached)")
}
