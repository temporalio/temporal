// Package workflow_test contains tests for the workflow package. There are also tests in the workflow package itself,
// but test packages force you to only test exported methods.
// See https://github.com/maratori/testpackage#motivation for more on the rationale used here.
package workflow_test

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/versionhistory"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/hsm"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestMutableStateImpl_ForceFlushBufferedEvents(t *testing.T) {
	t.Parallel()

	for _, tc := range []mutationTestCase{
		{
			name:              "Number of events ok",
			transactionPolicy: historyi.TransactionPolicyActive,
			signals:           2,
			maxEvents:         2,
			maxSizeInBytes:    math.MaxInt,
			expectFlush:       false,
		},
		{
			name:              "Max number of events exceeded",
			transactionPolicy: historyi.TransactionPolicyActive,
			signals:           3,
			maxEvents:         2,
			maxSizeInBytes:    math.MaxInt,
			expectFlush:       true,
		},
		{
			name:              "Number of events ok but byte size limit exceeded",
			transactionPolicy: historyi.TransactionPolicyActive,
			signals:           2,
			maxEvents:         2,
			maxSizeInBytes:    25,
			expectFlush:       true,
		},
		{
			name:              "Max number of events and size of events both exceeded",
			transactionPolicy: historyi.TransactionPolicyActive,
			signals:           3,
			maxEvents:         2,
			maxSizeInBytes:    25,
			expectFlush:       true,
		},
	} {
		t.Run(tc.name, tc.Run)
	}
}

type mutationTestCase struct {
	name              string
	transactionPolicy historyi.TransactionPolicy
	signals           int
	maxEvents         int
	expectFlush       bool
	maxSizeInBytes    int
}

func (c *mutationTestCase) Run(t *testing.T) {
	t.Parallel()

	nsEntry := tests.LocalNamespaceEntry
	ms, _ := createMutableState(t, nsEntry, c.createConfig())

	startWorkflowExecution(t, ms, nsEntry)

	wft := c.startWFT(t, ms)

	for i := 0; i < c.signals; i++ {
		addWorkflowExecutionSignaled(t, i, ms)
	}

	_, workflowEvents, err := ms.CloseTransactionAsMutation(context.Background(), c.transactionPolicy)
	if err != nil {
		t.Fatal(err)
	}

	if c.expectFlush {
		c.testFailure(t, ms, wft, workflowEvents)
	} else {
		c.testSuccess(t, ms, workflowEvents)
	}
}

func (c *mutationTestCase) startWFT(
	t *testing.T,
	ms *workflow.MutableStateImpl,
) *historyi.WorkflowTaskInfo {
	t.Helper()

	wft, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	if err != nil {
		t.Fatal(err)
	}

	_, wft, err = ms.AddWorkflowTaskStartedEvent(
		wft.ScheduledEventID,
		wft.RequestID,
		wft.TaskQueue,
		"",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
	)
	if err != nil {
		t.Fatal(err)
	}

	return wft
}

func startWorkflowExecution(
	t *testing.T,
	ms *workflow.MutableStateImpl,
	nsEntry *namespace.Namespace,
) *historypb.HistoryEvent {
	t.Helper()

	event, err := ms.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{
			WorkflowId: ms.GetWorkflowKey().WorkflowID,
			RunId:      ms.GetWorkflowKey().RunID,
		},
		&historyservice.StartWorkflowExecutionRequest{
			Attempt:     1,
			NamespaceId: nsEntry.ID().String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:        &commonpb.WorkflowType{Name: "workflow-type"},
				TaskQueue:           &taskqueuepb.TaskQueue{Name: "task-queue-name"},
				WorkflowRunTimeout:  durationpb.New(200 * time.Second),
				WorkflowTaskTimeout: durationpb.New(1 * time.Second),
			},
		},
	)
	require.NoError(t, err)
	return event
}

func addWorkflowExecutionSignaled(t *testing.T, i int, ms *workflow.MutableStateImpl) {
	t.Helper()

	payload := &commonpb.Payloads{}
	identity := fmt.Sprintf("%d", i)
	header := &commonpb.Header{}

	_, err := ms.AddWorkflowExecutionSignaled(
		"signal-name",
		payload,
		identity,
		header,
		"",
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
}

func createMutableState(t *testing.T, nsEntry *namespace.Namespace, cfg *configs.Config) (*workflow.MutableStateImpl, *events.MockCache) {
	t.Helper()

	ctrl := gomock.NewController(t)
	shardContext := shard.NewTestContext(ctrl, &persistencespb.ShardInfo{}, cfg)
	reg := hsm.NewRegistry()
	err := workflow.RegisterStateMachine(reg)
	require.NoError(t, err)
	shardContext.SetStateMachineRegistry(reg)

	nsRegistry := shardContext.Resource.NamespaceCache
	nsRegistry.EXPECT().GetNamespaceByID(nsEntry.ID()).Return(nsEntry, nil).AnyTimes()

	clusterMetadata := shardContext.Resource.ClusterMetadata
	clusterMetadata.EXPECT().ClusterNameForFailoverVersion(nsEntry.IsGlobalNamespace(),
		nsEntry.FailoverVersion(tests.WorkflowID)).Return(cluster.TestCurrentClusterName).AnyTimes()
	clusterMetadata.EXPECT().GetCurrentClusterName().Return(cluster.TestCurrentClusterName).AnyTimes()
	clusterMetadata.EXPECT().GetClusterID().Return(int64(1)).AnyTimes()

	executionManager := shardContext.Resource.ExecutionMgr
	executionManager.EXPECT().GetHistoryBranchUtil().Return(persistence.NewHistoryBranchUtil(serialization.NewSerializer())).AnyTimes()

	startTime := time.Time{}
	logger := log.NewNoopLogger()
	eventsCache := events.NewMockCache(ctrl)
	eventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()

	ms := workflow.NewMutableState(
		shardContext,
		eventsCache,
		logger,
		nsEntry,
		tests.WorkflowID,
		tests.RunID,
		startTime,
	)
	ms.GetExecutionInfo().NamespaceId = nsEntry.ID().String()
	// must start with a non-empty version history so that we have something to compare against when writing
	ms.GetExecutionInfo().VersionHistories.Histories[0].Items = []*historyspb.VersionHistoryItem{
		{Version: 0, EventId: 1},
	}

	return ms, eventsCache
}

func (c *mutationTestCase) createConfig() *configs.Config {
	cfg := tests.NewDynamicConfig()
	cfg.MaximumBufferedEventsBatch = c.getMaxEvents
	cfg.MaximumBufferedEventsSizeInBytes = c.getMaxSizeInBytes

	return cfg
}

func (c *mutationTestCase) getMaxEvents() int {
	return c.maxEvents
}

func (c *mutationTestCase) getMaxSizeInBytes() int {
	return c.maxSizeInBytes
}

func (c *mutationTestCase) testWFTFailedEvent(
	t *testing.T,
	wft *historyi.WorkflowTaskInfo,
	event *historypb.HistoryEvent,
) {
	t.Helper()

	attr := event.GetWorkflowTaskFailedEventAttributes()
	if attr == nil {
		t.Fatal("WFT-failed event has nil attributes")
	}

	if attr.ScheduledEventId != wft.ScheduledEventID || attr.StartedEventId != wft.StartedEventID {
		t.Errorf("WFT-failed event, %#v, does not target our WFT, %#v", event, wft)
	}

	if attr.Cause != enumspb.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND {
		t.Errorf(
			"WFT should fail because it was force closed, but the failure cause is %q instead",
			attr.Cause.String(),
		)
	}
}

func (c *mutationTestCase) findWFTEvent(eventType enumspb.EventType, workflowEvents []*persistence.WorkflowEvents) (
	*historypb.HistoryEvent,
	bool,
) {
	for _, batch := range workflowEvents {
		for _, ev := range batch.Events {
			if ev.EventType == eventType {
				return ev, true
			}
		}
	}

	return nil, false
}

func (c *mutationTestCase) testFailure(
	t *testing.T,
	ms *workflow.MutableStateImpl,
	wft *historyi.WorkflowTaskInfo,
	workflowEvents []*persistence.WorkflowEvents,
) {
	t.Helper()

	wftAttempt := ms.GetExecutionInfo().GetWorkflowTaskAttempt()
	if wftAttempt != 2 {
		t.Errorf("Expected WFT attempt number to be 2 if the WFT failed, but was %d", wftAttempt)
	}

	event, ok := c.findWFTEvent(enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED, workflowEvents)
	if !ok {
		t.Fatal("Failed to find WFT-failed event in history")
	}

	flushedSignals := 0

	for _, batch := range workflowEvents {
		for _, ev := range batch.Events {
			if ev.EventType == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
				flushedSignals++
			}
		}
	}

	if flushedSignals != c.signals {
		t.Errorf(
			"Expected number of flushed signals, %d, to equal the number of signals in this WFT, %d",
			flushedSignals,
			c.signals,
		)
	}

	c.testWFTFailedEvent(t, wft, event)
}

func (c *mutationTestCase) testSuccess(
	t *testing.T,
	ms *workflow.MutableStateImpl,
	workflowEvents []*persistence.WorkflowEvents,
) {
	t.Helper()

	_, ok := c.findWFTEvent(enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED, workflowEvents)
	if ok {
		t.Fatalf("Expected to not find a WFT-failed event in %#v", workflowEvents)
	}

	wftAttempt := ms.GetExecutionInfo().GetWorkflowTaskAttempt()
	if wftAttempt != 1 {
		t.Errorf("Expected WFT attempt number to be unchanged if the WFT succeeded, but is now %d", wftAttempt)
	}
}

func sealMutableState(t *testing.T, mutableState historyi.MutableState, lastEvent *historypb.HistoryEvent) {
	currentVersionHistory, err := versionhistory.GetCurrentVersionHistory(mutableState.GetExecutionInfo().GetVersionHistories())
	require.NoError(t, err)
	err = versionhistory.AddOrUpdateVersionHistoryItem(currentVersionHistory, versionhistory.NewVersionHistoryItem(
		lastEvent.EventId, lastEvent.Version,
	))
	require.NoError(t, err)
}

func TestGetNexusCompletion(t *testing.T) {
	cases := []struct {
		name             string
		mutateState      func(historyi.MutableState) (*historypb.HistoryEvent, error)
		verifyCompletion func(*testing.T, *historypb.HistoryEvent, nexusrpc.CompleteOperationOptions)
	}{
		{
			name: "success",
			mutateState: func(mutableState historyi.MutableState) (*historypb.HistoryEvent, error) {
				return mutableState.AddCompletedWorkflowEvent(mutableState.GetNextEventID(), &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: &commonpb.Payloads{
						Payloads: []*commonpb.Payload{
							{
								Metadata: map[string][]byte{"encoding": []byte("json/plain")},
								Data:     []byte("3"),
							},
						},
					},
				}, "")
			},
			verifyCompletion: func(t *testing.T, event *historypb.HistoryEvent, completion nexusrpc.CompleteOperationOptions) {
				require.Nil(t, completion.Error)
				result, ok := completion.Result.(*commonpb.Payload)
				require.True(t, ok)
				protorequire.ProtoEqual(t, &commonpb.Payload{
					Metadata: map[string][]byte{"encoding": []byte("json/plain")},
					Data:     []byte("3"),
				}, result)
				require.Equal(t, event.GetEventTime().AsTime(), completion.CloseTime)
			},
		},
		{
			name: "failure",
			mutateState: func(mutableState historyi.MutableState) (*historypb.HistoryEvent, error) {
				return mutableState.AddFailWorkflowEvent(mutableState.GetNextEventID(), enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE, &commandpb.FailWorkflowExecutionCommandAttributes{
					Failure: &failurepb.Failure{
						Message: "workflow failed",
					},
				}, "")
			},
			verifyCompletion: func(t *testing.T, event *historypb.HistoryEvent, completion nexusrpc.CompleteOperationOptions) {
				require.NotNil(t, completion.Error)
				require.Equal(t, nexus.OperationStateFailed, completion.Error.State)
				require.Equal(t, "workflow failed", completion.Error.Cause.Error())
				require.Equal(t, event.GetEventTime().AsTime(), completion.CloseTime)
			},
		},
		{
			name: "termination",
			mutateState: func(mutableState historyi.MutableState) (*historypb.HistoryEvent, error) {
				return mutableState.AddWorkflowExecutionTerminatedEvent("dont care", nil, "identity", false, nil)
			},
			verifyCompletion: func(t *testing.T, event *historypb.HistoryEvent, completion nexusrpc.CompleteOperationOptions) {
				require.NotNil(t, completion.Error)
				require.Equal(t, nexus.OperationStateFailed, completion.Error.State)
				require.Equal(t, "operation terminated", completion.Error.Cause.Error())
				require.Equal(t, event.GetEventTime().AsTime(), completion.CloseTime)
			},
		},
		{
			name: "cancelation",
			mutateState: func(mutableState historyi.MutableState) (*historypb.HistoryEvent, error) {
				return mutableState.AddWorkflowExecutionCanceledEvent(mutableState.GetNextEventID(), &commandpb.CancelWorkflowExecutionCommandAttributes{})
			},
			verifyCompletion: func(t *testing.T, event *historypb.HistoryEvent, completion nexusrpc.CompleteOperationOptions) {
				require.NotNil(t, completion.Error)
				require.Equal(t, nexus.OperationStateCanceled, completion.Error.State)
				require.Equal(t, "operation canceled", completion.Error.Cause.Error())
				require.Equal(t, event.GetEventTime().AsTime(), completion.CloseTime)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nsEntry := tests.LocalNamespaceEntry
			ms, events := createMutableState(t, nsEntry, tests.NewDynamicConfig())
			startWorkflowExecution(t, ms, nsEntry)
			workflowTask, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
			require.NoError(t, err)
			_, _, err = ms.AddWorkflowTaskStartedEvent(
				workflowTask.ScheduledEventID,
				"---",
				&taskqueuepb.TaskQueue{Name: "irrelevant"},
				"---",
				nil,
				nil,
				nil,
				false,
				nil,
				0,
			)
			require.NoError(t, err)
			_, err = ms.AddWorkflowTaskCompletedEvent(workflowTask, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Identity: "some random identity",
			}, historyi.WorkflowTaskCompletionLimits{MaxResetPoints: 10, MaxSearchAttributeValueSize: 10})
			require.NoError(t, err)

			event, err := tc.mutateState(ms)
			require.NoError(t, err)
			sealMutableState(t, ms, event)

			events.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(event, nil).Times(1)
			completion, err := ms.GetNexusCompletion(context.Background(), "")
			require.NoError(t, err)
			tc.verifyCompletion(t, event, completion)
		})
	}
}

func TestGetNexusCompletion_SourceRequestIDLink(t *testing.T) {
	nsEntry := tests.LocalNamespaceEntry
	ms, eventsCache := createMutableState(t, nsEntry, tests.NewDynamicConfig())
	startWorkflowExecution(t, ms, nsEntry)
	workflowTask, err := ms.AddWorkflowTaskScheduledEvent(false, enumsspb.WORKFLOW_TASK_TYPE_NORMAL)
	require.NoError(t, err)
	_, _, err = ms.AddWorkflowTaskStartedEvent(
		workflowTask.ScheduledEventID,
		"---",
		&taskqueuepb.TaskQueue{Name: "irrelevant"},
		"---",
		nil,
		nil,
		nil,
		false,
		nil,
		0,
	)
	require.NoError(t, err)
	_, err = ms.AddWorkflowTaskCompletedEvent(workflowTask, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity: "some random identity",
	}, historyi.WorkflowTaskCompletionLimits{MaxResetPoints: 10, MaxSearchAttributeValueSize: 10})
	require.NoError(t, err)

	event, err := ms.AddCompletedWorkflowEvent(ms.GetNextEventID(), &commandpb.CompleteWorkflowExecutionCommandAttributes{}, "")
	require.NoError(t, err)
	sealMutableState(t, ms, event)

	eventsCache.EXPECT().GetEvent(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(event, nil).Times(2)

	// A callback attached at start resolves to an event reference to the start event.
	startCompletion, err := ms.GetNexusCompletion(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, startCompletion.Links, 1)
	startLink, err := commonnexus.ConvertNexusLinkToLinkWorkflowEvent(startCompletion.Links[0])
	require.NoError(t, err)
	require.NotNil(t, startLink.GetEventRef())
	require.Equal(t, common.FirstEventID, startLink.GetEventRef().GetEventId())

	// A callback attached via options update (buffered, without a final event ID)
	// resolves to a request ID reference to the attaching request.
	ms.GetExecutionState().RequestIds["options-request-id"] = &persistencespb.RequestIDInfo{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
		EventId:   common.BufferedEventID,
	}
	optionsCompletion, err := ms.GetNexusCompletion(context.Background(), "options-request-id")
	require.NoError(t, err)
	require.Len(t, optionsCompletion.Links, 1)
	optionsLink, err := commonnexus.ConvertNexusLinkToLinkWorkflowEvent(optionsCompletion.Links[0])
	require.NoError(t, err)
	require.NotNil(t, optionsLink.GetRequestIdRef())
	require.Equal(t, "options-request-id", optionsLink.GetRequestIdRef().GetRequestId())
}

func TestLoadHistoryEventFromToken(t *testing.T) {
	nsEntry := tests.LocalNamespaceEntry
	ms, evs := createMutableState(t, nsEntry, tests.NewDynamicConfig())
	event := startWorkflowExecution(t, ms, nsEntry)
	branchToken, err := ms.GetCurrentBranchToken()
	require.NoError(t, err)
	firstEventID := event.EventId
	require.Equal(t, common.FirstEventID, firstEventID)

	token, err := ms.GenerateEventLoadToken(event)
	require.NoError(t, err)

	wfKey := ms.GetWorkflowKey()
	eventKey := events.EventKey{
		NamespaceID: nsEntry.ID(),
		WorkflowID:  wfKey.WorkflowID,
		RunID:       wfKey.RunID,
		EventID:     event.EventId,
		Version:     0,
	}
	evs.EXPECT().GetEvent(gomock.Any(), gomock.Any(), eventKey, firstEventID, branchToken).Return(event, nil)

	loaded, err := ms.LoadHistoryEvent(context.Background(), token)
	require.NoError(t, err)
	require.Equal(t, event, loaded)
}
