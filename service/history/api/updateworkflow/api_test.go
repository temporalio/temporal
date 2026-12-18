package updateworkflow

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	chasmworkflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow"
	"go.temporal.io/server/service/history/workflow/update"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRequestIDLinkSelectionForDuplicates(t *testing.T) {
	t.Parallel()

	const (
		updateID                        = "update"
		requestID                       = "duplicate"
		acceptedEventID           int64 = 12
		callbackAttachmentEventID int64 = 15
		admitted                        = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED
		accepted                        = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
		completed                       = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
	)
	for _, tc := range []struct {
		name              string
		setCallbacks      bool
		setRequestID      bool
		requestIDEventID  int64
		chasmEventType    enumspb.EventType
		chasmReadErr      error
		stageAtCapture    enumspb.UpdateWorkflowExecutionLifecycleStage
		stageAtResponse   enumspb.UpdateWorkflowExecutionLifecycleStage
		rejected          bool
		failed            bool
		wantRequestIDLink bool
	}{
		{name: "admitted with callbacks - requestID link", stageAtResponse: admitted, stageAtCapture: admitted, setCallbacks: true, setRequestID: true, wantRequestIDLink: true},
		{name: "admitted without callbacks - acceptedEvent link", stageAtResponse: admitted, stageAtCapture: admitted, setRequestID: true},
		{name: "accepted with buffered callback attachment - requestID link", stageAtResponse: accepted, stageAtCapture: accepted, setCallbacks: true, setRequestID: true, chasmEventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, wantRequestIDLink: true},
		{name: "accepted without callbacks - acceptedEvent link", stageAtResponse: accepted, stageAtCapture: accepted, setRequestID: true},
		{name: "rejected with callbacks - workflow link", stageAtResponse: completed, stageAtCapture: admitted, rejected: true, setCallbacks: true, setRequestID: true, wantRequestIDLink: true},
		{name: "rejected without callbacks - workflow link", stageAtResponse: completed, stageAtCapture: admitted, rejected: true, setRequestID: true},
		{name: "completed after callback attachment - requestID link", stageAtResponse: completed, stageAtCapture: completed, setCallbacks: true, setRequestID: true, chasmEventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, wantRequestIDLink: true},
		{name: "accepted with initial callback - requestID link", stageAtResponse: accepted, stageAtCapture: accepted, setCallbacks: true, setRequestID: true, chasmEventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, wantRequestIDLink: true},
		{name: "accepted with legacy callback request ID - requestID link", stageAtResponse: accepted, stageAtCapture: accepted, setCallbacks: true, setRequestID: true, requestIDEventID: callbackAttachmentEventID, wantRequestIDLink: true},
		{name: "completed before duplicate arrives - acceptedEvent link", stageAtResponse: completed, stageAtCapture: completed, setCallbacks: true, setRequestID: true},
		{name: "accepted after projected callback attachment - requestID link", stageAtResponse: accepted, stageAtCapture: admitted, setCallbacks: true, setRequestID: true, wantRequestIDLink: true},
		{name: "CHASM lookup failure falls back to acceptedEvent link", stageAtResponse: accepted, stageAtCapture: admitted, setCallbacks: true, setRequestID: true, chasmReadErr: serviceerror.NewUnavailable("CHASM unavailable")},
		{name: "no callbacks with existing mapping - acceptedEvent link", stageAtResponse: accepted, stageAtCapture: accepted, setRequestID: true, requestIDEventID: callbackAttachmentEventID},
		{name: "accepted after admission without callbacks - acceptedEvent link", stageAtResponse: accepted, stageAtCapture: admitted, setRequestID: true},
		{name: "completed without callbacks - acceptedEvent link", stageAtResponse: completed, stageAtCapture: completed, setRequestID: true},
		{name: "no request ID - acceptedEvent link", stageAtResponse: accepted, stageAtCapture: accepted},
		{name: "handler failure after acceptance with callback attachment - requestID link", stageAtResponse: completed, stageAtCapture: completed, failed: true, setCallbacks: true, setRequestID: true, requestIDEventID: callbackAttachmentEventID, wantRequestIDLink: true},
		{name: "handler failure after acceptance without callbacks - acceptedEvent link", stageAtResponse: completed, stageAtCapture: completed, failed: true, setRequestID: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			ms := historyi.NewMockMutableState(ctrl)
			outcome := &updatepb.Outcome{}
			if tc.failed || tc.rejected {
				outcome.Value = &updatepb.Outcome_Failure{Failure: &failurepb.Failure{Message: "update failed"}}
			}
			upd := update.New(updateID)
			// Mock mutable state appropriately.
			if !tc.rejected && (tc.stageAtResponse == accepted || tc.stageAtResponse == completed) {
				ms.EXPECT().GetCurrentVersion().Return(int64(1))
				ms.EXPECT().VisitUpdates(gomock.Any()).Do(func(visitor func(string, *persistencespb.UpdateInfo)) {
					if tc.stageAtResponse == completed {
						return
					}
					visitor(updateID, &persistencespb.UpdateInfo{
						Value: &persistencespb.UpdateInfo_Acceptance{Acceptance: &persistencespb.UpdateAcceptanceInfo{EventId: acceptedEventID}},
					})
				})
				if tc.stageAtResponse == completed {
					ms.EXPECT().GetCompletedUpdate(gomock.Any(), updateID).Return(&historypb.WorkflowExecutionUpdateCompletedEventAttributes{
						Outcome:         outcome,
						AcceptedEventId: acceptedEventID,
					}, nil)
					ms.EXPECT().GetUpdateNexusSerializationContext(updateID).Return(nil)
				} else {
					ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
				}
				upd = update.NewRegistry(ms).Find(context.Background(), updateID)
			}
			req := createUpdateRequest(updateID)
			req.Request.Namespace = "namespace"
			if tc.setRequestID {
				req.Request.Request.RequestId = requestID
			}
			if tc.setCallbacks {
				req.Request.Request.CompletionCallbacks = []*commonpb.Callback{{}}
			}
			u := &Updater{req: req, upd: upd, wfKey: definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id")}
			if tc.chasmReadErr != nil {
				shardCtx := historyi.NewMockShardContext(ctrl)
				shardCtx.EXPECT().GetLogger().Return(log.NewNoopLogger())
				u.shardCtx = shardCtx
			}
			// Setup requestIDRefLink TC checks.
			if tc.setRequestID && tc.setCallbacks {
				state := &persistencespb.WorkflowExecutionState{}
				if tc.requestIDEventID != common.EmptyEventID {
					state.RequestIds = map[string]*persistencespb.RequestIDInfo{
						requestID: {EventId: tc.requestIDEventID, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED},
					}
				}
				if tc.chasmEventType == enumspb.EVENT_TYPE_UNSPECIFIED {
					ms.EXPECT().GetExecutionState().Return(state)
				}
				ms.EXPECT().ChasmEnabled().Return(true)
				if tc.chasmReadErr != nil {
					ms.EXPECT().ChasmWorkflowComponentReadOnly(gomock.Any()).Return(nil, nil, tc.chasmReadErr)
				} else {
					wf := &chasmworkflow.Workflow{}
					if tc.chasmEventType != enumspb.EVENT_TYPE_UNSPECIFIED {
						updateComponent := &chasmworkflow.WorkflowUpdate{
							UpdateState: &chasmworkflowpb.UpdateState{
								UpdateId: updateID,
								CallbackAttachmentEventReferences: map[string]*chasmworkflowpb.CallbackAttachmentEventReference{
									requestID: {
										EventType: tc.chasmEventType,
										EventId:   42,
									},
								},
							},
						}
						wf.Updates = chasm.Map[string, *chasmworkflow.WorkflowUpdate]{
							updateID: chasm.NewComponentField(&chasm.MockMutableContext{}, updateComponent),
						}
					}
					ms.EXPECT().ChasmWorkflowComponentReadOnly(gomock.Any()).Return(wf, &chasm.MockContext{}, nil)
				}
				if tc.chasmEventType == enumspb.EVENT_TYPE_UNSPECIFIED && tc.chasmReadErr == nil && tc.requestIDEventID == common.EmptyEventID {
					info := &persistencespb.UpdateInfo{}
					switch tc.stageAtCapture {
					case admitted:
					case completed:
						info.Value = &persistencespb.UpdateInfo_Completion{Completion: &persistencespb.UpdateCompletionInfo{}}
					case accepted:
						info.Value = &persistencespb.UpdateInfo_Acceptance{Acceptance: &persistencespb.UpdateAcceptanceInfo{EventId: acceptedEventID}}
					default:
						require.FailNow(t, "unexpected capture stage", "%v", tc.stageAtCapture)
					}
					ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{UpdateInfos: map[string]*persistencespb.UpdateInfo{updateID: info}})
				}
			}

			u.requestIDLink = u.captureRequestIDLink(context.Background(), ms)
			require.Equal(t, tc.wantRequestIDLink, u.requestIDLink != nil)
			link := u.responseLink(&update.Status{Stage: tc.stageAtResponse, Outcome: outcome})

			if tc.stageAtResponse == admitted {
				require.Nil(t, link)
				return
			}
			if tc.rejected {
				workflow := link.GetWorkflow()
				require.NotNil(t, workflow)
				require.Equal(t, "namespace", workflow.GetNamespace())
				require.Equal(t, "workflow-id", workflow.GetWorkflowId())
				require.Equal(t, "run-id", workflow.GetRunId())
				require.Equal(t, "Update rejected", workflow.GetReason())
				return
			}

			require.Equal(t, "namespace", link.GetWorkflowEvent().GetNamespace())
			require.Equal(t, "workflow-id", link.GetWorkflowEvent().GetWorkflowId())
			require.Equal(t, "run-id", link.GetWorkflowEvent().GetRunId())
			if tc.wantRequestIDLink {
				ref := link.GetWorkflowEvent().GetRequestIdRef()
				require.NotNil(t, ref)
				require.Equal(t, requestID, ref.GetRequestId())
				wantEventType := enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
				if tc.chasmEventType != enumspb.EVENT_TYPE_UNSPECIFIED {
					wantEventType = tc.chasmEventType
				}
				require.Equal(t, wantEventType, ref.GetEventType())
			} else {
				ref := link.GetWorkflowEvent().GetEventRef()
				require.NotNil(t, ref)
				require.Equal(t, acceptedEventID, ref.GetEventId())
				require.Equal(t, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, ref.GetEventType())
			}
		})
	}
}

func TestApplyRequest_RejectsUpdateOnPausedWorkflow(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)

	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey("ns-id", "wf-id", "run-id"))
	ms.EXPECT().IsWorkflowExecutionRunning().Return(true)
	ms.EXPECT().IsWorkflowExecutionStatusPaused().Return(true)
	// A new Update ID has no recorded outcome to return.
	ms.EXPECT().GetCompletedUpdate(gomock.Any(), "test-update-id").Return(nil, serviceerror.NewNotFound("not found"))
	// Required by update.NewRegistry
	ms.EXPECT().GetCurrentVersion().Return(int64(1))
	ms.EXPECT().VisitUpdates(gomock.Any())

	updateReg := update.NewRegistry(ms)

	updater := &Updater{
		req: createUpdateRequest("test-update-id"),
	}

	action, err := updater.ApplyRequest(context.Background(), updateReg, ms)

	require.Nil(t, action)
	require.Error(t, err)
	var failedPrecondition *serviceerror.FailedPrecondition
	require.ErrorAs(t, err, &failedPrecondition)
	require.Contains(t, err.Error(), "Workflow is paused")
}

func TestApplyRequestCountsBufferedUpdates(t *testing.T) {
	newMutableState := func(t *testing.T, bufferedEvents ...enumspb.EventType) *historyi.MockMutableState {
		ms := historyi.NewMockMutableState(gomock.NewController(t))
		ms.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey("ns-id", "wf-id", "run-id")).AnyTimes()
		ms.EXPECT().IsWorkflowExecutionRunning().Return(true).AnyTimes()
		ms.EXPECT().IsWorkflowExecutionStatusPaused().Return(false).AnyTimes()
		ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
			WorkflowTaskScheduledEventId:   5,
			WorkflowTaskStartedEventId:     6,
			WorkflowTaskWorkerControlQueue: "control-queue",
			WorkflowTaskStartedClock:       &clockspb.VectorClock{ShardId: 1, Clock: 1},
			WorkflowTaskStartedTime:        &timestamppb.Timestamp{Seconds: 100},
			WorkflowTaskAttempt:            1,
		}).AnyTimes()
		ms.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns"}, nil, "")).AnyTimes()
		ms.EXPECT().IsWorkflowCloseAttempted().Return(false).AnyTimes()
		ms.EXPECT().HasStartedWorkflowTask().Return(true).AnyTimes()
		ms.EXPECT().GetStartedWorkflowTask().Return(nil).AnyTimes()
		ms.EXPECT().HasPendingWorkflowTask().Return(true).AnyTimes()
		ms.EXPECT().HasAnyBufferedEvent(gomock.Any()).DoAndReturn(func(filter func(*historypb.HistoryEvent) bool) bool {
			for _, eventType := range bufferedEvents {
				if filter(&historypb.HistoryEvent{EventType: eventType}) {
					return true
				}
			}
			return false
		}).AnyTimes()
		ms.EXPECT().GetCurrentVersion().Return(int64(1))
		ms.EXPECT().VisitUpdates(gomock.Any())
		ms.EXPECT().GetCompletedUpdate(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("not found")).AnyTimes()
		return ms
	}
	applyUpdate := func(t *testing.T, registry update.Registry, ms historyi.MutableState, id string) *Updater {
		req := createUpdateRequest(id)
		req.Request.Request.Input = &updatepb.Input{Name: "update"}
		shard := historyi.NewMockShardContext(gomock.NewController(t))
		shard.EXPECT().GetConfig().Return(&configs.Config{
			WorkflowHeartbeatNotificationRolloutPercent: func(string) int { return 100 },
		}).AnyTimes()
		shard.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()
		updater := &Updater{shardCtx: shard, req: req}
		action, err := updater.ApplyRequest(context.Background(), registry, ms)
		require.NoError(t, err)
		require.True(t, action.Noop)
		require.True(t, updater.bufferedForWHN)
		return updater
	}

	t.Run("earlier unsent Update", func(t *testing.T) {
		ms := newMutableState(t)
		registry := update.NewRegistry(ms)
		require.True(t, applyUpdate(t, registry, ms, "first").firstBufferedForWHN)
		require.False(t, applyUpdate(t, registry, ms, "second").firstBufferedForWHN)
	})

	t.Run("buffered events", func(t *testing.T) {
		ms := newMutableState(t, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
		registry := update.NewRegistry(ms)
		require.False(t, applyUpdate(t, registry, ms, "first").firstBufferedForWHN)
	})

	t.Run("non-input buffered event allows first Update", func(t *testing.T) {
		ms := newMutableState(t, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED)
		registry := update.NewRegistry(ms)
		require.True(t, applyUpdate(t, registry, ms, "first").firstBufferedForWHN)
		require.False(t, applyUpdate(t, registry, ms, "second").firstBufferedForWHN)
	})

	t.Run("re-applied request keeps the notification", func(t *testing.T) {
		ms := newMutableState(t)
		registry := update.NewRegistry(ms)
		updater := applyUpdate(t, registry, ms, "first")
		require.NotNil(t, updater.whnSnapshot)
		_, err := updater.ApplyRequest(context.Background(), registry, ms)
		require.NoError(t, err)
		require.True(t, updater.firstBufferedForWHN)
		require.NotNil(t, updater.whnSnapshot)
	})

	t.Run("duplicate request is not counted", func(t *testing.T) {
		ms := newMutableState(t)
		registry := update.NewRegistry(ms)
		applyUpdate(t, registry, ms, "first")
		duplicate := &Updater{req: createUpdateRequest("first")}
		_, err := duplicate.ApplyRequest(context.Background(), registry, ms)
		require.NoError(t, err)
		require.False(t, duplicate.bufferedForWHN)
		require.Nil(t, duplicate.whnSnapshot)
	})
}

func TestPrepareWorkflowHeartbeatNotificationWithoutNotification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		rolloutPercent int
		controlQueue   string
		wantResult     string
	}{
		{name: "rollout disabled"},
		{name: "unsupported worker", rolloutPercent: 100, wantResult: "whn_not_supported"},
		{name: "missing started clock", rolloutPercent: 100, controlQueue: "control-queue", wantResult: "whn_build_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			ms := historyi.NewMockMutableState(ctrl)
			ms.EXPECT().GetNamespaceEntry().Return(namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns"}, nil, ""))
			shard := historyi.NewMockShardContext(ctrl)
			shard.EXPECT().GetConfig().Return(&configs.Config{
				WorkflowHeartbeatNotificationRolloutPercent: func(string) int { return tc.rolloutPercent },
			})
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			shard.EXPECT().GetMetricsHandler().Return(handler) // Handle records the buffered input metrics.
			if tc.rolloutPercent > 0 {
				ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
					WorkflowTaskStartedEventId:     6,
					WorkflowTaskWorkerControlQueue: tc.controlQueue,
				})
				shard.EXPECT().GetMetricsHandler().Return(handler) // Prepare records the result metric.
			}
			workflowKey := definition.NewWorkflowKey("ns-id", "wf-id", "run-id")
			if tc.controlQueue != "" {
				ms.EXPECT().GetWorkflowKey().Return(workflowKey)
				logger := log.NewMockLogger(ctrl)
				shard.EXPECT().GetLogger().Return(logger)
				logger.EXPECT().Warn("WHN: Unable to prepare workflow heartbeat notification", gomock.Any())
			}
			updater := &Updater{
				shardCtx:            shard,
				req:                 createUpdateRequest("update"),
				wfKey:               workflowKey,
				bufferedForWHN:      true,
				firstBufferedForWHN: true,
			}

			updater.prepareWorkflowHeartbeatNotification(ms)
			require.Nil(t, updater.whnSnapshot)
			updater.handleWorkflowHeartbeatNotification(t.Context(), "ns")

			recordings := capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationResults.Name())
			require.Empty(t, capture.SnapshotMetric(metrics.WorkflowHeartbeatNotificationDispatchLatency.Name()))
			if tc.wantResult == "" {
				require.Empty(t, recordings)
				return
			}
			require.Len(t, recordings, 1)
			require.Equal(t, map[string]string{"namespace": "ns", "event_type": "UpdateAdmitted", "result": tc.wantResult}, recordings[0].Tags)
		})
	}
}

func TestPrepareWorkflowHeartbeatNotificationRequiresMutableStateNamespace(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().GetNamespaceEntry().Return(nil)
	req := createUpdateRequest("update")
	req.Request.Namespace = "request-namespace"
	updater := &Updater{
		shardCtx:            historyi.NewMockShardContext(ctrl),
		req:                 req,
		wfKey:               definition.NewWorkflowKey("ns-id", "wf-id", "run-id"),
		firstBufferedForWHN: true,
	}

	updater.prepareWorkflowHeartbeatNotification(ms)

	require.Nil(t, updater.whnSnapshot)
}

func TestApplyRequest_MarksNewUpdateWithNexusContext(t *testing.T) {
	ms := historyi.NewMockMutableState(gomock.NewController(t))
	ms.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey("ns-id", "wf-id", "run-id")).AnyTimes()
	ms.EXPECT().IsWorkflowExecutionRunning().Return(true).AnyTimes()
	ms.EXPECT().IsWorkflowExecutionStatusPaused().Return(false).AnyTimes()
	ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{}).AnyTimes()
	ms.EXPECT().IsWorkflowCloseAttempted().Return(false).AnyTimes()
	ms.EXPECT().HasStartedWorkflowTask().Return(false).AnyTimes()
	ms.EXPECT().HasPendingWorkflowTask().Return(true).AnyTimes()
	ms.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
	ms.EXPECT().VisitUpdates(gomock.Any())
	ms.EXPECT().GetCompletedUpdate(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("not found")).AnyTimes()
	registry := update.NewRegistry(ms)

	newUpdater := func(id string, nexusContext *nexuspb.PropagatedSerializationContext) *Updater {
		req := createUpdateRequest(id)
		req.Request.Request.Input = &updatepb.Input{Name: "update"}
		req.Request.Request.PropagatedNexusSerializationContext = nexusContext
		return &Updater{req: req}
	}
	apply := func(updater *Updater) bool {
		_, err := updater.ApplyRequest(context.Background(), registry, ms)
		require.NoError(t, err)
		return updater.newUpdateWithNexusContext
	}
	nexusContext := &nexuspb.PropagatedSerializationContext{Endpoint: "endpoint", Service: "service", Operation: "operation"}

	updater := newUpdater("with-context", nexusContext)
	require.True(t, apply(updater))
	// Update-with-start can re-apply the same request on the same registry.
	require.True(t, apply(updater), "re-applying the request that admitted the Update keeps it marked")
	require.False(t, apply(newUpdater("with-context", nexusContext)), "a duplicate request for an existing Update is not new")
	require.False(t, apply(newUpdater("without-context", nil)))
}

// An Update whose callbacks would breach the execution's limits must be rejected before it is
// admitted and dispatched to a worker: once accepted there, its callbacks are attached without
// further checks.
func TestApplyRequest_RejectsUpdateOverCallbackLimits(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)

	const updateID = "test-update-id"
	req := createUpdateRequestWithCallbacks(updateID, "test-request-id")
	limitErr := serviceerror.NewFailedPrecondition("cannot attach more than 1 callbacks to an execution")

	ms := newRunningMutableStateForCallbacks(ctrl)
	ms.EXPECT().GetCompletedUpdate(gomock.Any(), updateID).Return(nil, serviceerror.NewNotFound("not found"))
	ms.EXPECT().ValidateCallbackAddition(nil, chasmworkflow.CallbackAddition{
		UpdateID:  updateID,
		RequestID: "test-request-id",
		Callbacks: req.Request.Request.CompletionCallbacks,
	}).Return(limitErr)

	updateReg := update.NewRegistry(ms)
	updater := &Updater{req: req}

	action, err := updater.ApplyRequest(context.Background(), updateReg, ms)

	require.Nil(t, action)
	require.ErrorIs(t, err, limitErr)
	require.Zero(t, updateReg.Len(), "update must not be admitted")
}

// Updates admitted but not yet accepted hold callbacks that are not yet persisted. They must be
// reserved against the limits, or concurrent Updates could each pass admission and then jointly
// breach the limits on acceptance.
func TestApplyRequest_ReservesInFlightCallbacks(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	ms := newRunningMutableStateForCallbacks(ctrl)
	ms.EXPECT().GetCompletedUpdate(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("not found")).AnyTimes()

	updateReg := update.NewRegistry(ms)
	inFlightReq := createUpdateRequestWithCallbacks("in-flight-update-id", "in-flight-request-id")
	inFlightUpd, _, err := updateReg.FindOrCreate(ctx, "in-flight-update-id")
	require.NoError(t, err)
	require.NoError(t, inFlightUpd.Admit(inFlightReq.Request.Request, workflow.WithEffects(effect.Immediate(ctx), ms)))

	const updateID = "test-update-id"
	req := createUpdateRequestWithCallbacks(updateID, "test-request-id")
	limitErr := serviceerror.NewFailedPrecondition("cannot attach more than 1 callbacks to an execution")
	// The in-flight request round-trips through the Registry's serialized copy.
	ms.EXPECT().ValidateCallbackAddition(
		protomock.Eq([]chasmworkflow.CallbackAddition{{
			UpdateID:  "in-flight-update-id",
			RequestID: "in-flight-request-id",
			Callbacks: inFlightReq.Request.Request.CompletionCallbacks,
		}}),
		chasmworkflow.CallbackAddition{
			UpdateID:  updateID,
			RequestID: "test-request-id",
			Callbacks: req.Request.Request.CompletionCallbacks,
		},
	).Return(limitErr)

	updater := &Updater{req: req}
	action, err := updater.ApplyRequest(ctx, updateReg, ms)

	require.Nil(t, action)
	require.ErrorIs(t, err, limitErr)
	require.Equal(t, 1, updateReg.Len(), "only the in-flight update is admitted")
}

// A request for an Update that has already completed receives its outcome and attaches nothing,
// so no limit applies to it, even one the execution is now at.
func TestApplyRequest_SkipsCallbackValidationForCompletedUpdate(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)

	const (
		acceptedEventID = int64(123)
		updateID        = "test-update-id"
	)
	ms := newRunningMutableStateForCallbacks(ctrl)
	ms.EXPECT().GetExecutionState().AnyTimes()
	ms.EXPECT().GetCompletedUpdate(gomock.Any(), updateID).
		Return(&historypb.WorkflowExecutionUpdateCompletedEventAttributes{
			Outcome:         &updatepb.Outcome{Value: &updatepb.Outcome_Success{}},
			AcceptedEventId: acceptedEventID,
		}, nil).AnyTimes()
	ms.EXPECT().GetUpdateNexusSerializationContext(updateID).Return(nil).AnyTimes()
	ms.EXPECT().ChasmEnabled().Return(false)
	ms.EXPECT().ValidateCallbackAddition(gomock.Any(), gomock.Any()).Times(0)

	updateReg := update.NewRegistry(ms)
	updater := &Updater{req: createUpdateRequestWithCallbacks(updateID, "another-request-id")}

	action, err := updater.ApplyRequest(context.Background(), updateReg, ms)

	require.NoError(t, err)
	require.NotNil(t, action)
	require.True(t, action.Noop, "a completed Update has nothing to persist")
	require.False(t, action.CreateWorkflowTask)
}

// TestApplyRequest_CompletedUpdateBypassesAdmissionGates covers a retry of an Update whose outcome is
// already durable. The admission gates protect new Updates, so they must not hide a recorded result
// from a caller that retries with the same Update ID.
func TestApplyRequest_CompletedUpdateBypassesAdmissionGates(t *testing.T) {
	t.Parallel()

	const (
		completedUpdateID = "completed-update-id"
		newUpdateID       = "new-update-id"
		acceptedEventID   = int64(5)
	)
	completedOutcome := &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: &commonpb.Payloads{}}}

	type gate struct {
		paused        bool
		attempt       int32
		closeAttempts bool
	}
	newMutableState := func(ctrl *gomock.Controller, g gate) *historyi.MockMutableState {
		ms := historyi.NewMockMutableState(ctrl)
		ms.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey("ns-id", "wf-id", "run-id")).AnyTimes()
		ms.EXPECT().IsWorkflowExecutionRunning().Return(true).AnyTimes()
		ms.EXPECT().IsWorkflowExecutionStatusPaused().Return(g.paused).AnyTimes()
		ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{WorkflowTaskAttempt: g.attempt}).AnyTimes()
		ms.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{}).AnyTimes()
		ms.EXPECT().IsWorkflowCloseAttempted().Return(g.closeAttempts).AnyTimes()
		ms.EXPECT().HasStartedWorkflowTask().Return(g.closeAttempts).AnyTimes()
		ms.EXPECT().GetCompletedUpdate(gomock.Any(), completedUpdateID).
			Return(&historypb.WorkflowExecutionUpdateCompletedEventAttributes{
				Outcome:         completedOutcome,
				AcceptedEventId: acceptedEventID,
			}, nil).AnyTimes()
		ms.EXPECT().GetCompletedUpdate(gomock.Any(), newUpdateID).
			Return(nil, serviceerror.NewNotFound("update not found")).AnyTimes()
		ms.EXPECT().GetUpdateNexusSerializationContext(gomock.Any()).Return(nil).AnyTimes()
		// Required by update.NewRegistry
		ms.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
		ms.EXPECT().VisitUpdates(gomock.Any()).AnyTimes()
		return ms
	}

	// The gates log the rejection, so the shard context only needs a logger.
	newShardContext := func(ctrl *gomock.Controller) *historyi.MockShardContext {
		shardCtx := historyi.NewMockShardContext(ctrl)
		shardCtx.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
		return shardCtx
	}

	testCases := []struct {
		name   string
		gate   gate
		newErr func(t *testing.T, err error)
	}{
		{
			name: "paused workflow",
			gate: gate{paused: true},
			newErr: func(t *testing.T, err error) {
				var failedPrecondition *serviceerror.FailedPrecondition
				require.ErrorAs(t, err, &failedPrecondition)
				require.ErrorContains(t, err, "Workflow is paused")
			},
		},
		{
			name: "failing workflow task",
			gate: gate{attempt: failUpdateWorkflowTaskAttemptCount},
			newErr: func(t *testing.T, err error) {
				var notReady *serviceerror.WorkflowNotReady
				require.ErrorAs(t, err, &notReady)
			},
		},
		{
			name: "workflow closing",
			gate: gate{closeAttempts: true},
			newErr: func(t *testing.T, err error) {
				require.ErrorIs(t, err, consts.ErrWorkflowClosing)
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			t.Run("retry of completed Update returns its outcome", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				ms := newMutableState(ctrl, tc.gate)
				updater := &Updater{req: createUpdateRequest(completedUpdateID), shardCtx: newShardContext(ctrl)}

				action, err := updater.ApplyRequest(context.Background(), update.NewRegistry(ms), ms)
				require.NoError(t, err)
				require.True(t, action.Noop, "a completed Update has nothing to persist")
				require.False(t, action.CreateWorkflowTask)

				status, err := updater.upd.WaitLifecycleStage(context.Background(), enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED, 0)
				require.NoError(t, err)
				require.Equal(t, enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED, status.Stage)
				protorequire.ProtoEqual(t, completedOutcome, status.Outcome)
			})

			t.Run("new Update is still rejected", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				ms := newMutableState(ctrl, tc.gate)
				updater := &Updater{req: createUpdateRequest(newUpdateID), shardCtx: newShardContext(ctrl)}

				action, err := updater.ApplyRequest(context.Background(), update.NewRegistry(ms), ms)
				require.Nil(t, action)
				tc.newErr(t, err)
			})
		})
	}
}

// newRunningMutableStateForCallbacks returns a mock of a running workflow that passes every
// admission check ahead of callback validation.
func newRunningMutableStateForCallbacks(ctrl *gomock.Controller) *historyi.MockMutableState {
	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().GetWorkflowKey().Return(definition.NewWorkflowKey("ns-id", "wf-id", "run-id")).AnyTimes()
	ms.EXPECT().IsWorkflowExecutionRunning().Return(true).AnyTimes()
	ms.EXPECT().IsWorkflowExecutionStatusPaused().Return(false).AnyTimes()
	ms.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{}).AnyTimes()
	ms.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{}).AnyTimes()
	ms.EXPECT().IsWorkflowCloseAttempted().Return(false).AnyTimes()
	ms.EXPECT().HasStartedWorkflowTask().Return(false).AnyTimes()
	// Required by update.NewRegistry
	ms.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
	ms.EXPECT().VisitUpdates(gomock.Any()).AnyTimes()
	return ms
}

func createUpdateRequestWithCallbacks(updateID string, requestID string) *historyservice.UpdateWorkflowExecutionRequest {
	req := createUpdateRequest(updateID)
	req.Request.Request.RequestId = requestID
	req.Request.Request.Input = &updatepb.Input{Name: "not_empty"}
	req.Request.Request.CompletionCallbacks = []*commonpb.Callback{{
		Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: "http://localhost/callback"}},
	}}
	return req
}

func createUpdateRequest(updateID string) *historyservice.UpdateWorkflowExecutionRequest {
	return &historyservice.UpdateWorkflowExecutionRequest{
		Request: &workflowservice.UpdateWorkflowExecutionRequest{
			Request: &updatepb.Request{
				Meta: &updatepb.Meta{
					UpdateId: updateID,
				},
			},
		},
	}
}

/*
TestSpeculativeDispatchFallsBackWhenStickyWorkerUnavailable tests ordinary speculative dispatch fallback:
1. Dispatch the task to sticky queue S and return StickyWorkerUnavailable from Matching.
2. Retry dispatch on the original normal queue foo and accept the task.
3. Reach the later namespace lookup, whose injected error confirms dispatch continued past fallback.
*/
func TestSpeculativeDispatchFallsBackWhenStickyWorkerUnavailable(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	client := matchingservicemock.NewMockMatchingServiceClient(ctrl)
	shard := historyi.NewMockShardContext(ctrl)
	registry := namespace.NewMockRegistry(ctrl)
	namespaceErr := serviceerror.NewNamespaceNotFound("namespace")
	registry.EXPECT().GetNamespaceByID(gomock.Any()).Return(nil, namespaceErr)
	shard.EXPECT().GetNamespaceRegistry().Return(registry)
	shard.EXPECT().NewVectorClock().Return(&clockspb.VectorClock{}, nil).AnyTimes()
	shard.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
	count := 0
	client.EXPECT().AddWorkflowTask(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *matchingservice.AddWorkflowTaskRequest, _ ...grpc.CallOption) (*matchingservice.AddWorkflowTaskResponse, error) {
			count++
			if count == 1 {
				require.Equal(t, "S", req.GetTaskQueue().GetName())
				return nil, &serviceerrors.StickyWorkerUnavailable{}
			}
			require.Equal(t, "foo", req.GetTaskQueue().GetName())
			return &matchingservice.AddWorkflowTaskResponse{}, nil
		}).Times(2)
	u := &Updater{
		req: createUpdateRequest("update"), shardCtx: shard, matchingClient: client,
		scheduledEventID: 5, taskQueue: &taskqueuepb.TaskQueue{Name: "S", Kind: enumspb.TASK_QUEUE_KIND_STICKY},
		normalTaskQueueName: "foo",
	}
	_, err := u.OnSuccess(context.Background())
	require.ErrorIs(t, err, namespaceErr)
}

/*
TestSpeculativeDispatchUnbindsSessionWorkflowWhenWorkerUnavailable tests speculative dispatch for a workflow bound to a
single-session or multi-session worker:
 1. Dispatch the task to the bound worker's sticky queue S and return StickyWorkerUnavailable from Matching.
 2. Unbind the workflow instead of retrying on the normal queue: the unbind looks up the workflow's namespace, whose
    injected error stops it, so the task is not dispatched again.
 3. Reach the later namespace lookup, whose injected error confirms dispatch continued past the failed unbind.
*/
func TestSpeculativeDispatchUnbindsSessionWorkflowWhenWorkerUnavailable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		sessionState *persistencespb.SessionState
	}{
		{name: "single-session", sessionState: &persistencespb.SessionState{ExclusiveWorker: true}},
		{name: "multi-session", sessionState: &persistencespb.SessionState{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			client := matchingservicemock.NewMockMatchingServiceClient(ctrl)
			shard := historyi.NewMockShardContext(ctrl)
			registry := namespace.NewMockRegistry(ctrl)
			namespaceErr := serviceerror.NewNamespaceNotFound("namespace")
			wfKey := definition.NewWorkflowKey(namespace.NewID().String(), "workflow", "run")
			var lookups []namespace.ID
			registry.EXPECT().GetNamespaceByID(gomock.Any()).DoAndReturn(func(id namespace.ID) (*namespace.Namespace, error) {
				lookups = append(lookups, id)
				return nil, namespaceErr
			}).Times(2)
			shard.EXPECT().GetNamespaceRegistry().Return(registry).AnyTimes()
			shard.EXPECT().NewVectorClock().Return(&clockspb.VectorClock{}, nil).AnyTimes()
			shard.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
			client.EXPECT().AddWorkflowTask(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, req *matchingservice.AddWorkflowTaskRequest, _ ...grpc.CallOption) (*matchingservice.AddWorkflowTaskResponse, error) {
					require.Equal(t, "S", req.GetTaskQueue().GetName())
					return nil, &serviceerrors.StickyWorkerUnavailable{}
				})
			u := &Updater{
				req: createUpdateRequest("update"), shardCtx: shard, matchingClient: client, wfKey: wfKey,
				scheduledEventID: 5, taskQueue: &taskqueuepb.TaskQueue{Name: "S", Kind: enumspb.TASK_QUEUE_KIND_STICKY},
				normalTaskQueueName: "foo", sessionState: tc.sessionState,
			}
			_, err := u.OnSuccess(context.Background())
			require.ErrorIs(t, err, namespaceErr)
			require.Equal(t, []namespace.ID{namespace.ID(wfKey.NamespaceID), ""}, lookups, "the unbind looks up the workflow's namespace first")
		})
	}
}
