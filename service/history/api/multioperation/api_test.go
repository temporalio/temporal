package multioperation

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testcontext"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/api/updateworkflow"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

const (
	testUpdateID = "test-update-id"
)

type (
	updateWithStartSuite struct {
		suite.Suite
		*require.Assertions

		controller *gomock.Controller

		currentContext      *historyi.MockWorkflowContext
		currentMutableState *historyi.MockMutableState
		consistencyChecker  *api.MockWorkflowConsistencyChecker
	}
)

func TestUpdateWithStartSuite(t *testing.T) {
	s := new(updateWithStartSuite)
	suite.Run(t, s)
}

func (s *updateWithStartSuite) SetupSuite() {
}

func (s *updateWithStartSuite) TearDownSuite() {
}

func (s *updateWithStartSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())

	s.currentContext = historyi.NewMockWorkflowContext(s.controller)
	s.currentMutableState = historyi.NewMockMutableState(s.controller)
	s.consistencyChecker = api.NewMockWorkflowConsistencyChecker(s.controller)
}

func (s *updateWithStartSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *updateWithStartSuite) TestCanDedup() {
	for _, tc := range []struct {
		name           string
		requestID      string
		executionState *persistencespb.WorkflowExecutionState
		expected       bool
	}{
		{
			name:      "create request ID",
			requestID: "create-request-id",
			executionState: &persistencespb.WorkflowExecutionState{
				CreateRequestId: "create-request-id",
			},
			expected: true,
		},
		{
			name:      "attached request ID",
			requestID: "attached-request-id",
			executionState: &persistencespb.WorkflowExecutionState{
				CreateRequestId: "create-request-id",
				RequestIds: map[string]*persistencespb.RequestIDInfo{
					"attached-request-id": {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED},
				},
			},
			expected: true,
		},
		{
			name:      "unknown request ID",
			requestID: "unknown-request-id",
			executionState: &persistencespb.WorkflowExecutionState{
				CreateRequestId: "create-request-id",
				RequestIds: map[string]*persistencespb.RequestIDInfo{
					"attached-request-id": {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED},
				},
			},
			expected: false,
		},
		{
			name:      "request ID key with nil info",
			requestID: "attached-request-id",
			executionState: &persistencespb.WorkflowExecutionState{
				CreateRequestId: "create-request-id",
				RequestIds: map[string]*persistencespb.RequestIDInfo{
					"attached-request-id": nil,
				},
			},
			expected: true,
		},
		{
			name:      "empty request ID is not an attached ID",
			requestID: "",
			executionState: &persistencespb.WorkflowExecutionState{
				CreateRequestId: "create-request-id",
				RequestIds: map[string]*persistencespb.RequestIDInfo{
					"": {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED},
				},
			},
			expected: false,
		},
		{
			name:           "empty create request ID preserves existing comparison",
			requestID:      "",
			executionState: &persistencespb.WorkflowExecutionState{},
			expected:       true,
		},
	} {
		s.Run(tc.name, func() {
			s.currentMutableState.EXPECT().GetExecutionState().Return(tc.executionState)
			lease := api.NewWorkflowLease(nil, nil, s.currentMutableState)
			startReq := &historyservice.StartWorkflowExecutionRequest{
				StartRequest: &workflowservice.StartWorkflowExecutionRequest{RequestId: tc.requestID},
			}
			s.Equal(tc.expected, canDedup(startReq, lease))
		})
	}
}

// TestInvoke_CompletedUpdate_StatusCapturedBeforeRelease verifies that when
// Invoke finds a completed update outcome, it captures ExecutionState.Status
// before releasing the workflow lock. A concurrent writer that starts after
// the lock is released must not race with the Status read.
//
// Run with -race to verify:
//
//	go test -race -tags test_dep -count=1 \
//	  -run TestUpdateWithStartSuite/TestInvoke_CompletedUpdate_StatusCapturedBeforeRelease \
//	  ./service/history/api/multioperation/
func (s *updateWithStartSuite) TestInvoke_CompletedUpdate_StatusCapturedBeforeRelease() {
	ctx := context.Background()

	// executionState is the race target: the concurrent writer modifies Status
	// after the lock is released. This must be a mutable struct so the
	// goroutine can write to it.
	executionState := &persistencespb.WorkflowExecutionState{
		RunId:  tests.RunID,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	}

	// writerStarted is closed once the writer goroutine has begun writing,
	// ensuring the concurrent write is in progress before Invoke reads Status.
	lockReleased := make(chan struct{})
	writerStarted := make(chan struct{})
	var stop atomic.Bool

	// Track that release was called with nil error (clean release, not error path).
	var releaseCalledWithNilErr atomic.Bool

	releaseFn := historyi.ReleaseWorkflowContextFunc(func(err error) {
		if err == nil {
			releaseCalledWithNilErr.Store(true)
		}
		close(lockReleased)
		// Wait until the writer goroutine has started writing before returning,
		// so the subsequent Status read in Invoke overlaps with the write.
		<-writerStarted
	})

	lease := api.NewWorkflowLease(s.currentContext, releaseFn, s.currentMutableState)

	s.consistencyChecker.EXPECT().
		GetWorkflowLease(gomock.Any(), nil, gomock.Any(), gomock.Any()).
		Return(lease, nil)

	s.currentMutableState.EXPECT().
		GetCompletedUpdate(gomock.Any(), testUpdateID).
		Return(&historypb.WorkflowExecutionUpdateCompletedEventAttributes{Outcome: &updatepb.Outcome{}, AcceptedEventId: 42}, nil)

	nexusSerializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	s.currentMutableState.EXPECT().
		GetUpdateNexusSerializationContext(testUpdateID).
		Return(nexusSerializationContext)

	s.currentMutableState.EXPECT().
		GetExecutionState().
		Return(executionState).
		AnyTimes()

	s.currentContext.EXPECT().
		GetWorkflowKey().
		Return(tests.WorkflowKey).
		AnyTimes()

	// Concurrent writer: simulates another goroutine that acquires the lock
	// after release and modifies the execution state. Signals writerStarted
	// after the first write so the release function knows it's safe to return.
	go func() {
		<-lockReleased
		executionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
		close(writerStarted)
		for !stop.Load() {
			executionState.Status = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
		}
	}()
	defer stop.Store(true)

	updateReq := createUpdateRequest(testUpdateID)

	uws := &updateWithStart{
		namespaceId:        tests.NamespaceID,
		consistencyChecker: s.consistencyChecker,
		updateReq:          updateReq,
		startReq: &historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowId: tests.WorkflowID,
			},
		},
		updater: updateworkflow.NewUpdater(nil, nil, nil, updateReq),
	}

	resp, err := uws.Invoke(ctx)
	s.NoError(err)
	s.NotNil(resp)

	startResp := resp.Responses[0].GetStartWorkflow()
	s.Equal(tests.RunID, startResp.RunId)
	s.False(startResp.Started)
	s.Equal(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, startResp.Status)
	s.True(releaseCalledWithNilErr.Load(), "release function should have been called with nil error")
	protorequire.ProtoEqual(s.T(), nexusSerializationContext,
		resp.Responses[1].GetUpdateWorkflow().GetResponse().GetPropagatedNexusSerializationContext())
}

func (s *updateWithStartSuite) TestInvokeCompletedUpdateIncludesUpdateResponseLink() {
	ctx := testcontext.For(s.T())
	const acceptedEventID int64 = 42

	executionState := &persistencespb.WorkflowExecutionState{
		RunId:  tests.RunID,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	lease := api.NewWorkflowLease(s.currentContext, func(error) {}, s.currentMutableState)
	s.consistencyChecker.EXPECT().
		GetWorkflowLease(gomock.Any(), nil, gomock.Any(), gomock.Any()).
		Return(lease, nil)
	s.currentMutableState.EXPECT().
		GetCompletedUpdate(gomock.Any(), testUpdateID).
		Return(&historypb.WorkflowExecutionUpdateCompletedEventAttributes{Outcome: &updatepb.Outcome{}, AcceptedEventId: acceptedEventID}, nil)
	s.currentMutableState.EXPECT().
		GetExecutionState().
		Return(executionState)
	s.currentMutableState.EXPECT().
		GetUpdateNexusSerializationContext(testUpdateID).
		Return(nil)
	s.currentContext.EXPECT().
		GetWorkflowKey().
		Return(tests.WorkflowKey)

	updateReq := createUpdateRequest(testUpdateID)
	updateReq.Request.Namespace = tests.Namespace.String()
	uws := &updateWithStart{
		namespaceId:        tests.NamespaceID,
		consistencyChecker: s.consistencyChecker,
		updateReq:          updateReq,
		startReq: &historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				Namespace:  tests.Namespace.String(),
				WorkflowId: tests.WorkflowID,
			},
		},
		updater: updateworkflow.NewUpdater(nil, nil, nil, updateReq),
	}

	resp, err := uws.Invoke(ctx)
	s.NoError(err)
	s.Nil(resp.GetResponses()[0].GetStartWorkflow().GetLink())
	protorequire.ProtoEqual(s.T(), &commonpb.Link{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace:  tests.Namespace.String(),
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
				Reference: &commonpb.Link_WorkflowEvent_EventRef{
					EventRef: &commonpb.Link_WorkflowEvent_EventReference{
						EventId:   acceptedEventID,
						EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
					},
				},
			},
		},
	}, resp.GetResponses()[1].GetUpdateWorkflow().GetResponse().GetLink())
}

func (s *updateWithStartSuite) TestInvokeCompletedUpdateIncludesExistingRequestIDLink() {
	ctx := testcontext.For(s.T())
	const (
		acceptedEventID int64 = 42
		callbackEventID int64 = 43
		requestID             = "request-id"
	)

	executionState := &persistencespb.WorkflowExecutionState{
		RunId:  tests.RunID,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		RequestIds: map[string]*persistencespb.RequestIDInfo{
			requestID: {
				EventId:   callbackEventID,
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
			},
		},
	}
	lease := api.NewWorkflowLease(s.currentContext, func(error) {}, s.currentMutableState)
	s.consistencyChecker.EXPECT().
		GetWorkflowLease(gomock.Any(), nil, gomock.Any(), gomock.Any()).
		Return(lease, nil)
	s.currentMutableState.EXPECT().
		GetCompletedUpdate(gomock.Any(), testUpdateID).
		Return(&historypb.WorkflowExecutionUpdateCompletedEventAttributes{Outcome: &updatepb.Outcome{}, AcceptedEventId: acceptedEventID}, nil)
	s.currentMutableState.EXPECT().
		GetExecutionState().
		Return(executionState).
		Times(2)
	s.currentMutableState.EXPECT().ChasmEnabled().Return(false)
	s.currentMutableState.EXPECT().
		GetUpdateNexusSerializationContext(testUpdateID).
		Return(nil)
	s.currentContext.EXPECT().
		GetWorkflowKey().
		Return(tests.WorkflowKey)

	updateReq := createUpdateRequest(testUpdateID)
	updateReq.Request.Namespace = tests.Namespace.String()
	updateReq.Request.Request.RequestId = requestID
	updateReq.Request.Request.CompletionCallbacks = []*commonpb.Callback{{}}
	uws := &updateWithStart{
		namespaceId:        tests.NamespaceID,
		consistencyChecker: s.consistencyChecker,
		updateReq:          updateReq,
		startReq: &historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				Namespace:  tests.Namespace.String(),
				WorkflowId: tests.WorkflowID,
				RequestId:  requestID,
				OnConflictOptions: &workflowpb.OnConflictOptions{
					AttachRequestId: true,
				},
			},
		},
		updater: updateworkflow.NewUpdater(nil, nil, nil, updateReq),
	}

	resp, err := uws.Invoke(ctx)
	s.NoError(err)
	expectedLink := &commonpb.Link{
		Variant: &commonpb.Link_WorkflowEvent_{
			WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace:  tests.Namespace.String(),
				WorkflowId: tests.WorkflowID,
				RunId:      tests.RunID,
				Reference: &commonpb.Link_WorkflowEvent_RequestIdRef{
					RequestIdRef: &commonpb.Link_WorkflowEvent_RequestIdReference{
						RequestId: requestID,
						EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
					},
				},
			},
		},
	}
	protorequire.ProtoEqual(s.T(), expectedLink, resp.GetResponses()[0].GetStartWorkflow().GetLink())
	protorequire.ProtoEqual(s.T(), expectedLink, resp.GetResponses()[1].GetUpdateWorkflow().GetResponse().GetLink())
}

func (s *updateWithStartSuite) TestInvokeCompletedUpdateWithoutAcceptedEventIDOmitsUpdateLink() {
	ctx := testcontext.For(s.T())
	var releaseErr error
	executionState := &persistencespb.WorkflowExecutionState{
		RunId:  tests.RunID,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	}
	lease := api.NewWorkflowLease(
		s.currentContext,
		func(err error) { releaseErr = err },
		s.currentMutableState,
	)
	s.consistencyChecker.EXPECT().
		GetWorkflowLease(gomock.Any(), nil, gomock.Any(), gomock.Any()).
		Return(lease, nil)
	s.currentMutableState.EXPECT().
		GetCompletedUpdate(gomock.Any(), testUpdateID).
		Return(&historypb.WorkflowExecutionUpdateCompletedEventAttributes{Outcome: &updatepb.Outcome{}}, nil)
	s.currentMutableState.EXPECT().
		GetExecutionState().
		Return(executionState)
	s.currentMutableState.EXPECT().
		GetUpdateNexusSerializationContext(testUpdateID).
		Return(nil)
	s.currentContext.EXPECT().
		GetWorkflowKey().
		Return(tests.WorkflowKey)

	updateReq := createUpdateRequest(testUpdateID)
	uws := &updateWithStart{
		namespaceId:        tests.NamespaceID,
		consistencyChecker: s.consistencyChecker,
		updateReq:          updateReq,
		startReq: &historyservice.StartWorkflowExecutionRequest{
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowId: tests.WorkflowID,
			},
		},
		updater: updateworkflow.NewUpdater(nil, nil, nil, updateReq),
	}

	resp, err := uws.Invoke(ctx)
	s.NoError(err)
	s.NotNil(resp)
	s.NoError(releaseErr)
	s.Nil(resp.GetResponses()[0].GetStartWorkflow().GetLink())
	s.Nil(resp.GetResponses()[1].GetUpdateWorkflow().GetResponse().GetLink())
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
