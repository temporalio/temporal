package xdc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/callback"
	chasmnexusoperation "go.temporal.io/server/chasm/lib/nexusoperation"
	chasmworkflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/service/history/configs"
	"go.temporal.io/server/service/history/hsm/callbacks"
	"go.temporal.io/server/service/history/hsm/nexusoperations"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

type NexusStateReplicationSuite struct {
	xdcBaseSuite
	// chasmEnabled selects the CHASM-based Nexus operation implementation over the HSM-based one.
	// CHASM replicates via mutable state node snapshots rather than history replay,
	// so it requires transition history to be enabled.
	chasmEnabled bool
}

func TestNexusStateReplicationTestSuite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                    string
		enableTransitionHistory bool
		chasmEnabled            bool
	}{
		{
			name:                    "DisableTransitionHistory",
			enableTransitionHistory: false,
		},
		{
			name:                    "EnableTransitionHistory",
			enableTransitionHistory: true,
		},
		{
			// CHASM requires transition history for state-based replication.
			name:                    "Chasm",
			enableTransitionHistory: true,
			chasmEnabled:            true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &NexusStateReplicationSuite{}
			s.enableTransitionHistory = tc.enableTransitionHistory
			s.chasmEnabled = tc.chasmEnabled
			suite.Run(t, s)
		})
	}
}

func (s *NexusStateReplicationSuite) SetupSuite() {
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		// Make sure we don't hit the rate limiter in tests
		dynamicconfig.FrontendGlobalNamespaceNamespaceReplicationInducingAPIsRPS.Key(): 1000,
		dynamicconfig.RefreshNexusEndpointsMinWait.Key():                               1 * time.Millisecond,
		// tests use external endpoints so we need to allow them
		callback.AllowedAddresses.Key(): []any{map[string]any{
			"Pattern": "*", "AllowInsecure": true,
		}},
		// Cap callback retry backoff to avoid long waits after failover.
		callbacks.RetryPolicyMaximumInterval.Key(): 1 * time.Second,
		// Set a short circuit breaker timeout so it recovers quickly from bursts of failures.
		dynamicconfig.OutboundQueueCircuitBreakerSettings.Key(): dynamicconfig.CircuitBreakerSettings{
			MaxRequests: 1,
			Timeout:     1 * time.Second,
		},
	}
	if !s.enableTransitionHistory {
		// CHASM callbacks rely on transition history for replication (their outbound
		// task fails with "state has empty transition history" otherwise), so when
		// transition history is disabled fall back to the legacy HSM callback
		// implementation, which works with event-based replication.
		s.dynamicConfigOverrides[dynamicconfig.EnableCHASMCallbacks.Key()] = false
	}
	if s.chasmEnabled {
		// Set EnableChasm and EnableChasmWorkflowOperations config values to true so that
		// CHASM based Nexus operation implementation is used over the HSM one.
		// (EnableCHASMCallbacks already default to true). The rollout percentage defaults to
		// 0, so dial it up to 100 as well; otherwise the boolean flag alone routes nothing to CHASM.
		s.dynamicConfigOverrides[dynamicconfig.EnableChasm.Key()] = true
		s.dynamicConfigOverrides[chasmnexusoperation.EnableChasmWorkflowOperations.Key()] = true
		s.dynamicConfigOverrides[chasmnexusoperation.ChasmWorkflowOperationsRolloutPercent.Key()] = 100
	}
	s.setupSuite()
}

func (s *NexusStateReplicationSuite) SetupTest() {
	s.setupTest()
}

func (s *NexusStateReplicationSuite) TearDownSuite() {
	s.tearDownSuite()
}

func (s *NexusStateReplicationSuite) TestTimeoutCleanupReplicatesAcrossFailover() {
	if s.chasmEnabled {
		s.T().Skip("legacy HSM cleanup")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	ns := s.createGlobalNamespace()
	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(s.T(), nexusoperations.MaxConcurrentOperations, 1)
	}
	endpoint := s.createBufferedNexusEndpoint(ctx, nexustest.Handler{OnStartOperation: func(context.Context, string, string, *nexus.LazyValue, nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
		return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "retry")
	}})
	c, err := sdkclient.Dial(sdkclient.Options{HostPort: s.clusters[0].Host().FrontendGRPCAddress(), Namespace: ns})
	s.Require().NoError(err)
	defer c.Close()
	run, err := c.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{TaskQueue: "tq"}, "workflow")
	s.Require().NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	command := func(timeout time.Duration) *commandpb.Command {
		return &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{Endpoint: endpoint, Service: "service", Operation: "operation", ScheduleToCloseTimeout: durationpb.New(timeout)}}}
	}
	task := s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: task.TaskToken, Commands: []*commandpb.Command{command(2 * time.Second)}})
	s.Require().NoError(err)
	timedout := s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	var oldID int64
	for _, event := range timedout.History.Events {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED {
			oldID = event.GetEventId()
		}
	}
	s.Require().Positive(oldID)
	s.Require().NotNil(s.RequireHistoryEvent(timedout.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT))
	desc, err := s.clusters[0].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: ns, Execution: execution, Archetype: chasm.WorkflowArchetype})
	s.Require().NoError(err)
	s.Require().NotContains(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById(), strconv.FormatInt(oldID, 10))
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: timedout.TaskToken, Commands: []*commandpb.Command{command(time.Minute)}})
	s.Require().NoError(err)
	// Wait for both the deletion and the replacement operation to be replicated.
	for i := range 2 {
		cluster := s.clusters[i]
		await.Require(ctx, s.T(), func(t *await.T) {
			desc, e := cluster.AdminClient().DescribeMutableState(t.Context(), &adminservice.DescribeMutableStateRequest{Namespace: ns, Execution: execution, Archetype: chasm.WorkflowArchetype})
			require.NoError(t, e)
			nodes := desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById()
			require.NotContains(t, nodes, strconv.FormatInt(oldID, 10))
			require.Len(t, nodes, 1)
		}, replicationAwait)
	}
	s.failoverToNewActiveCluster(ctx, ns)
	_, err = s.clusters[1].FrontendClient().SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, SignalName: "after-failover"})
	s.Require().NoError(err)
	task, err = s.clusters[1].FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueuepb.TaskQueue{Name: "tq"}, Identity: "test"})
	s.Require().NoError(err)
	_, err = s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: task.TaskToken, Commands: []*commandpb.Command{command(time.Minute)}})
	s.Require().ErrorContains(err, "PendingNexusOperationsLimitExceeded")
	task, err = s.clusters[1].FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueuepb.TaskQueue{Name: "tq"}, Identity: "test"})
	s.Require().NoError(err)
	_, err = s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: task.TaskToken})
	s.Require().NoError(err)
}

func (s *NexusStateReplicationSuite) TestTimeoutCleanupConflictReappliesTimeout() {
	if s.chasmEnabled || !s.enableTransitionHistory {
		s.T().Skip("legacy HSM conflict reapplication requires transition history")
	}
	s.runWithEventBatchSizes(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		namespace := s.createBufferedEventsNamespace(ctx)
		// Prevent the new active cluster from timing out the operation itself, either
		// through the timer queue or an outbound attempt, before reapplication.
		s.clusters[1].OverrideDynamicConfig(s.T(), dynamicconfig.TimerProcessorSchedulerWorkerCount, 0)
		s.clusters[1].OverrideDynamicConfig(s.T(), dynamicconfig.OutboundQueueGroupLimiterConcurrency, 0)
		for _, cluster := range s.clusters {
			cluster.OverrideDynamicConfig(s.T(), nexusoperations.MaxConcurrentOperations, 1)
		}
		endpoint := s.createBufferedNexusEndpoint(ctx, nexustest.Handler{OnStartOperation: func(context.Context, string, string, *nexus.LazyValue, nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			return nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "retry")
		}})
		workflowID := "nexus-cleanup-conflict-" + uuid.NewString()
		taskQueue := &taskqueuepb.TaskQueue{Name: workflowID, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
		execution := s.startBufferedEventsWorkflow(ctx, startBufferedEventsWorkflowArgs{Namespace: namespace.Name, WorkflowID: workflowID, TaskQueue: taskQueue})
		first := s.pollBufferedEventsWorkflowTask(ctx, 0, namespace.Name, taskQueue)
		s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: first, Commands: []*commandpb.Command{scheduleBufferedNexusOperationCommandWithTimeout(endpoint, "old", 15*time.Second)}})
		await.Require(ctx, s.T(), func(t *await.T) {
			history := s.getWorkflowHistory(t.Context(), t.AssertionT(), 1, namespace.Name, execution)
			require.Positive(t, findNexusScheduledEventID(history, "old"))
		}, replicationAwait)
		oldHistory := s.getWorkflowHistory(ctx, s.T(), 0, namespace.Name, execution)
		oldID := findNexusScheduledEventID(oldHistory, "old")
		s.Require().Positive(oldID)
		replicationToOld := s.blockReplicationForWorkflow(0, workflowID)
		replicationToNew := s.blockReplicationForWorkflow(1, workflowID)
		timeoutTask := s.pollBufferedEventsWorkflowTask(ctx, 0, namespace.Name, taskQueue)
		s.Require().True(hasNexusEventForScheduledID(timeoutTask.History.Events, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, oldID))
		s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: timeoutTask, Commands: []*commandpb.Command{scheduleBufferedNexusOperationCommandWithTimeout(endpoint, "replacement", time.Minute)}})
		desc, err := s.clusters[0].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: namespace.Name, Execution: execution, Archetype: chasm.WorkflowArchetype})
		s.Require().NoError(err)
		s.Require().NotContains(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById(), strconv.FormatInt(oldID, 10))
		s.signalWorkflow(ctx, workflowSignal{Namespace: namespace.Name, Execution: execution, SignalName: "hold-after-cleanup"})
		held := s.pollBufferedEventsWorkflowTask(ctx, 0, namespace.Name, taskQueue)
		s.Require().NotEmpty(held.TaskToken)
		losing := s.finishNaturallyBufferedConflict(ctx, naturallyBufferedConflict{Namespace: namespace, Execution: execution, ReplicationToOldActive: replicationToOld, ReplicationToNewActive: replicationToNew, ExpectedEventTypes: []enumspb.EventType{enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT}, WinnerSignal: "cleanup-conflict-winner"})
		s.Require().True(hasNexusEventForScheduledID(losing, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, oldID))
		winning := s.getWorkflowHistory(ctx, s.T(), 1, namespace.Name, execution)
		s.Require().True(hasNexusEventForScheduledID(winning, enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT, oldID))
		s.Require().False(hasNexusEventForScheduledID(winning, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED, findNexusScheduledEventID(losing, "replacement")))
		desc, err = s.clusters[1].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: namespace.Name, Execution: execution, Archetype: chasm.WorkflowArchetype})
		s.Require().NoError(err)
		s.Require().NotContains(desc.GetDatabaseMutableState().GetExecutionInfo().GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById(), strconv.FormatInt(oldID, 10))
		task := s.pollBufferedEventsWorkflowTask(ctx, 1, namespace.Name, taskQueue)
		_, err = s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{TaskToken: task.TaskToken, Commands: []*commandpb.Command{scheduleBufferedNexusOperationCommandWithTimeout(endpoint, "after-conflict", time.Minute)}})
		s.Require().NoError(err)
	})
}

func (s *NexusStateReplicationSuite) TestWorkflowUpdateCallbackReferenceReplicatesAcrossFailover() {
	if !s.chasmEnabled {
		s.T().Skip("workflow Update callback references are stored in CHASM")
	}

	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(s.T(), dynamicconfig.EnableWorkflowUpdateCallbacks, true)
	}

	ctx := testcore.NewContext()
	ns := s.createGlobalNamespace()
	clients := make([]sdkclient.Client, len(s.clusters))
	workers := make([]worker.Worker, len(s.clusters))
	taskQueue := "update-callback-request-id-replication"
	workflowID := "update-callback-request-id-replication"
	updateID := "update-id"
	requestID := "request-id"

	wf := func(ctx workflow.Context) error {
		err := workflow.SetUpdateHandler(ctx, "update", func(ctx workflow.Context) error {
			workflow.GetSignalChannel(ctx, "complete-update").Receive(ctx, nil)
			return nil
		})
		if err != nil {
			return err
		}
		workflow.GetSignalChannel(ctx, "stop").Receive(ctx, nil)
		return nil
	}

	for i, cluster := range s.clusters {
		client, err := sdkclient.Dial(sdkclient.Options{
			HostPort:  cluster.Host().FrontendGRPCAddress(),
			Namespace: ns,
		})
		s.NoError(err)
		s.T().Cleanup(client.Close)
		clients[i] = client
		workers[i] = worker.New(client, taskQueue, worker.Options{})
		workers[i].RegisterWorkflow(wf)
		s.NoError(workers[i].Start())
		s.T().Cleanup(workers[i].Stop)
	}

	run, err := clients[0].ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: taskQueue,
	}, wf)
	s.NoError(err)

	request := &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace:         ns,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: run.GetRunID()},
		WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
		Request: &updatepb.Request{
			Meta:      &updatepb.Meta{UpdateId: updateID},
			Input:     &updatepb.Input{Name: "update"},
			RequestId: requestID,
			CompletionCallbacks: []*commonpb.Callback{{
				Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: "http://localhost:9999/callback"}},
			}},
		},
	}
	_, err = s.clusters[0].FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.NoError(err)

	assertOneUpdateCallback := func(clusterIndex int) bool {
		response, err := clients[clusterIndex].DescribeWorkflowExecution(ctx, workflowID, run.GetRunID())
		if err != nil {
			return false
		}
		callbackCount := 0
		for _, cb := range response.GetCallbacks() {
			if cb.GetTrigger().GetUpdateWorkflowExecutionCompleted() != nil {
				callbackCount++
			}
		}
		return callbackCount == 1
	}
	await.RequireTrue(s.T(), func() bool { return assertOneUpdateCallback(1) }, await.Timeout(20*time.Second), await.PollFixed(100*time.Millisecond))
	readAttachmentReferences := func(ctx context.Context) (*chasmworkflowpb.CallbackAttachmentEventReference, *persistencespb.RequestIDInfo, error) {
		description, err := s.clusters[1].AdminClient().DescribeMutableState(
			ctx,
			&adminservice.DescribeMutableStateRequest{
				Namespace: ns,
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: workflowID,
					RunId:      run.GetRunID(),
				},
				Archetype: chasm.WorkflowArchetype,
			},
		)
		if err != nil {
			return nil, nil, err
		}
		state := description.GetDatabaseMutableState()
		updateNode := state.GetChasmNodes()["Updates#"+updateID]
		if updateNode == nil {
			return nil, nil, fmt.Errorf("CHASM Update node %q is missing", updateID)
		}
		updateState := &chasmworkflowpb.UpdateState{}
		if err := serialization.Decode(updateNode.GetData(), updateState); err != nil {
			return nil, nil, err
		}
		return updateState.GetCallbackAttachmentEventReferences()[requestID], state.GetExecutionState().GetRequestIds()[requestID], nil
	}
	const eventType = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
	var originalEventID int64
	await.Require(ctx, s.T(), func(t *await.T) {
		reference, legacy, err := readAttachmentReferences(t.Context())
		require.NoError(t, err)
		require.Equal(t, eventType, reference.GetEventType())
		require.Positive(t, reference.GetEventId())
		require.Equal(t, eventType, legacy.GetEventType())
		require.Equal(t, reference.GetEventId(), legacy.GetEventId())
		originalEventID = reference.GetEventId()
	}, await.Timeout(20*time.Second), await.PollFixed(100*time.Millisecond))

	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	_, err = s.clusters[1].FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.Require().NoError(err)
	s.True(assertOneUpdateCallback(1))

	reference, legacy, err := readAttachmentReferences(ctx)
	s.Require().NoError(err)
	s.Equal(eventType, reference.GetEventType())
	s.Equal(originalEventID, reference.GetEventId())
	s.Equal(eventType, legacy.GetEventType())
	s.Equal(originalEventID, legacy.GetEventId())

	s.NoError(clients[1].SignalWorkflow(ctx, workflowID, run.GetRunID(), "complete-update", nil))
	s.NoError(clients[1].SignalWorkflow(ctx, workflowID, run.GetRunID(), "stop", nil))
	s.NoError(clients[1].GetWorkflow(ctx, workflowID, run.GetRunID()).Get(ctx, nil))

	// Read history after completion so any attachment event buffered by the retry has flushed.
	history := clients[1].GetWorkflowHistory(ctx, workflowID, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		event, err := history.Next()
		s.Require().NoError(err)
		for _, options := range event.GetWorkflowExecutionOptionsUpdatedEventAttributes().GetWorkflowUpdateOptions() {
			s.False(options.GetUpdateId() == updateID && options.GetAttachedRequestId() == requestID,
				"failover retry wrote another attachment event: %v", event.GetEventId())
		}
	}
}

func (s *NexusStateReplicationSuite) TestWorkflowUpdateCallbackFailoverWithDifferentMirroringSettings() {
	if !s.chasmEnabled {
		s.T().Skip("workflow Update callback references are stored in CHASM")
	}

	ctx, cancel := context.WithTimeout(s.T().Context(), 90*time.Second)
	defer cancel()
	ns := s.createGlobalNamespace()
	workflowID := "update-callback-mirroring-" + uuid.NewString()
	const updateID, requestID = "update", "attach-callback"
	const eventType = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
	for i, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(s.T(), dynamicconfig.EnableWorkflowUpdateCallbacks, true)
		cluster.OverrideDynamicConfig(s.T(), configs.EnableUpdateCallbackRequestIDMirroring, i != 0)
	}

	wf := func(ctx workflow.Context) error {
		err := workflow.SetUpdateHandler(ctx, "update", func(ctx workflow.Context) (string, error) {
			workflow.GetSignalChannel(ctx, "complete-update").Receive(ctx, nil)
			return "xdc-ok", nil
		})
		if err != nil {
			return err
		}
		workflow.GetSignalChannel(ctx, "stop").Receive(ctx, nil)
		return nil
	}
	clients := make([]sdkclient.Client, len(s.clusters))
	for i, cluster := range s.clusters {
		client, err := sdkclient.Dial(sdkclient.Options{HostPort: cluster.Host().FrontendGRPCAddress(), Namespace: ns})
		s.Require().NoError(err)
		s.T().Cleanup(client.Close)
		clients[i] = client
		w := worker.New(client, workflowID, worker.Options{})
		w.RegisterWorkflow(wf)
		s.Require().NoError(w.Start())
		s.T().Cleanup(w.Stop)
	}

	receiver := &updateCallbackReceiver{links: make(chan *commonpb.Link_WorkflowEvent, 1)}
	server := httptest.NewServer(nexusrpc.NewCompletionHTTPHandler(nexusrpc.CompletionHandlerOptions{Handler: receiver}))
	s.T().Cleanup(server.Close)
	run, err := clients[0].ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{ID: workflowID, TaskQueue: workflowID}, wf)
	s.Require().NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: run.GetRunID()}
	request := &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: execution,
		WaitPolicy: &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
		Request: &updatepb.Request{
			Meta: &updatepb.Meta{UpdateId: updateID}, Input: &updatepb.Input{Name: "update"}, RequestId: requestID,
			CompletionCallbacks: []*commonpb.Callback{{
				Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: server.URL}},
			}},
		},
	}
	_, err = s.clusters[0].FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.Require().NoError(err)

	assertPersistedCHASMOnly := func(ctx context.Context, t require.TestingT, clusterIndex int) int64 {
		description, err := s.clusters[clusterIndex].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: ns, Execution: execution, Archetype: chasm.WorkflowArchetype,
		})
		require.NoError(t, err)
		state := description.GetDatabaseMutableState()
		node := state.GetChasmNodes()["Updates#"+updateID]
		require.NotNil(t, node)
		var updateState chasmworkflowpb.UpdateState
		require.NoError(t, serialization.Decode(node.GetData(), &updateState))
		reference := updateState.GetCallbackAttachmentEventReferences()[requestID]
		require.Equal(t, eventType, reference.GetEventType())
		require.Positive(t, reference.GetEventId())
		require.NotContains(t, state.GetExecutionState().GetRequestIds(), requestID)
		return reference.GetEventId()
	}
	originalEventID := assertPersistedCHASMOnly(ctx, s.T(), 0)
	// State-based replication carries the source's CHASM-only attachment to the standby.
	await.Require(ctx, s.T(), func(t *await.T) {
		require.Equal(t, originalEventID, assertPersistedCHASMOnly(t.Context(), t, 1))
	}, await.Timeout(replicationWaitTime), await.PollFixed(replicationCheckInterval))
	s.T().Logf("A and B persisted CHASM reference to event %d with no legacy mirror", originalEventID)

	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	retry, err := s.clusters[1].FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.Require().NoError(err)
	s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, retry.GetStage())
	retryBacklink := retry.GetLink().GetWorkflowEvent().GetRequestIdRef()
	s.Equal(requestID, retryBacklink.GetRequestId())
	s.Equal(eventType, retryBacklink.GetEventType())
	s.Equal(originalEventID, assertPersistedCHASMOnly(ctx, s.T(), 1))

	s.Require().NoError(clients[1].SignalWorkflow(ctx, workflowID, run.GetRunID(), "complete-update", nil))
	select {
	case backlink := <-receiver.links:
		s.Equal(ns, backlink.GetNamespace())
		s.Equal(workflowID, backlink.GetWorkflowId())
		s.Equal(run.GetRunID(), backlink.GetRunId())
		s.Equal(requestID, backlink.GetRequestIdRef().GetRequestId())
		s.Equal(eventType, backlink.GetRequestIdRef().GetEventType())
	case <-ctx.Done():
		s.Require().NoError(ctx.Err(), "waiting for callback delivery on B")
	}
	await.Require(ctx, s.T(), func(t *await.T) {
		describe, err := clients[1].DescribeWorkflowExecution(t.Context(), workflowID, run.GetRunID())
		require.NoError(t, err)
		require.Len(t, describe.GetCallbacks(), 1)
		require.Equal(t, enumspb.CALLBACK_STATE_SUCCEEDED, describe.GetCallbacks()[0].GetState())
		info := describe.GetWorkflowExtendedInfo().GetRequestIdInfos()[requestID]
		require.Equal(t, originalEventID, info.GetEventId())
		require.Equal(t, eventType, info.GetEventType())
		require.False(t, info.GetBuffered())
	}, await.Timeout(replicationWaitTime), await.PollFixed(replicationCheckInterval))
	s.EqualValues(1, receiver.count.Load())

	s.Require().NoError(clients[1].SignalWorkflow(ctx, workflowID, run.GetRunID(), "stop", nil))
	s.Require().NoError(clients[1].GetWorkflow(ctx, workflowID, run.GetRunID()).Get(ctx, nil))
	var completedEventID int64
	for _, event := range s.getWorkflowHistory(ctx, s.T(), 1, ns, execution) {
		for _, options := range event.GetWorkflowExecutionOptionsUpdatedEventAttributes().GetWorkflowUpdateOptions() {
			s.False(options.GetUpdateId() == updateID && options.GetAttachedRequestId() == requestID,
				"retry wrote another attachment event: %d", event.GetEventId())
		}
		if event.GetWorkflowExecutionUpdateCompletedEventAttributes().GetMeta().GetUpdateId() == updateID {
			s.EqualValues(2, event.GetVersion())
			completedEventID = event.GetEventId()
		}
	}
	s.Require().Positive(completedEventID)
	await.Require(ctx, s.T(), func(t *await.T) {
		history := s.getWorkflowHistory(t.Context(), t.AssertionT(), 0, ns, execution)
		require.True(t, slices.ContainsFunc(history, func(event *historypb.HistoryEvent) bool {
			return event.GetEventId() == completedEventID && event.GetVersion() == 2 &&
				event.GetWorkflowExecutionUpdateCompletedEventAttributes().GetMeta().GetUpdateId() == updateID
		}), "expected B's Update completion on A")
	}, await.Timeout(replicationWaitTime), await.PollFixed(replicationCheckInterval))
	s.T().Logf("B delivered one callback with a backlink to event %d and replicated completion event %d back to A", originalEventID, completedEventID)
}

// TestWorkflowUpdateCallbackReferenceMismatchAcrossFailover verifies that a standby
// can apply and act on a transition with a durable legacy ID and a buffered CHASM ID.
func (s *NexusStateReplicationSuite) TestWorkflowUpdateCallbackReferenceMismatchAcrossFailover() {
	if !s.chasmEnabled {
		s.T().Skip("workflow Update callback references are stored in CHASM")
	}

	ctx, cancel := context.WithTimeout(s.T().Context(), 90*time.Second)
	defer cancel()
	ns := s.createGlobalNamespace()
	workflowID := "update-callback-mismatch-" + uuid.NewString()
	const updateID = "update"
	const requestID = "attach-callback"
	const eventType = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED

	wf := func(ctx workflow.Context) error {
		err := workflow.SetUpdateHandler(ctx, "update", func(ctx workflow.Context) (string, error) {
			workflow.GetSignalChannel(ctx, "complete-update").Receive(ctx, nil)
			return "xdc-ok", nil
		})
		if err != nil {
			return err
		}
		workflow.GetSignalChannel(ctx, "stop").Receive(ctx, nil)
		return nil
	}

	var clients []sdkclient.Client
	var stopWorkers []func()
	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(s.T(), dynamicconfig.EnableWorkflowUpdateCallbacks, true)
		client, err := sdkclient.Dial(sdkclient.Options{HostPort: cluster.Host().FrontendGRPCAddress(), Namespace: ns})
		s.Require().NoError(err)
		s.T().Cleanup(client.Close)
		clients = append(clients, client)

		w := worker.New(client, workflowID, worker.Options{})
		w.RegisterWorkflow(wf)
		s.Require().NoError(w.Start())
		stop := sync.OnceFunc(w.Stop)
		s.T().Cleanup(stop)
		stopWorkers = append(stopWorkers, stop)
	}

	run, err := clients[0].ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{ID: workflowID, TaskQueue: workflowID, WorkflowTaskTimeout: 30 * time.Second}, wf)
	s.Require().NoError(err)
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: run.GetRunID()}
	request := &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace:         ns,
		WorkflowExecution: execution,
		WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
		Request:           &updatepb.Request{Meta: &updatepb.Meta{UpdateId: updateID}, Input: &updatepb.Input{Name: "update"}},
	}
	_, err = s.clusters[0].FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.Require().NoError(err)
	await.Require(ctx, s.T(), func(t *await.T) {
		history := s.getWorkflowHistory(t.Context(), t.AssertionT(), 1, ns, execution)
		require.True(t, slices.ContainsFunc(history, func(event *historypb.HistoryEvent) bool {
			return event.GetWorkflowExecutionUpdateAcceptedEventAttributes().GetProtocolInstanceId() == updateID
		}))
	}, await.Timeout(replicationWaitTime), await.PollFixed(replicationCheckInterval))

	receiver := &updateCallbackReceiver{links: make(chan *commonpb.Link_WorkflowEvent, 1)}
	httpServer := httptest.NewServer(nexusrpc.NewCompletionHTTPHandler(nexusrpc.CompletionHandlerOptions{Handler: receiver}))
	s.T().Cleanup(httpServer.Close)

	nodeKey := "Updates#" + updateID
	readReferences := func(ctx context.Context, clusterIndex int) (*persistencespb.RequestIDInfo, *chasmworkflowpb.CallbackAttachmentEventReference, error) {
		response, err := s.clusters[clusterIndex].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
			Namespace: ns, Execution: execution, Archetype: chasm.WorkflowArchetype,
		})
		if err != nil {
			return nil, nil, err
		}
		state := response.GetDatabaseMutableState()
		node := state.GetChasmNodes()[nodeKey]
		if node == nil {
			return nil, nil, fmt.Errorf("cluster %d: missing CHASM Update node", clusterIndex)
		}
		var updateState chasmworkflowpb.UpdateState
		if err := serialization.Decode(node.GetData(), &updateState); err != nil {
			return nil, nil, err
		}
		return state.GetExecutionState().GetRequestIds()[requestID], updateState.GetCallbackAttachmentEventReferences()[requestID], nil
	}

	stopWorkers[0]()
	_, err = s.clusters[0].FrontendClient().ResetStickyTaskQueue(ctx, &workflowservice.ResetStickyTaskQueueRequest{
		Namespace: ns, Execution: execution,
	})
	s.Require().NoError(err)
	s.Require().NoError(clients[0].SignalWorkflow(ctx, workflowID, run.GetRunID(), "hold-task", nil))
	held := s.pollBufferedEventsWorkflowTask(ctx, 0, ns, &taskqueuepb.TaskQueue{Name: workflowID})
	s.Require().NotEmpty(held.GetTaskToken())

	toStandby := s.blockReplicationForWorkflow(1, workflowID, func(task *replicationspb.ReplicationTask) error {
		artifact := task.GetSyncVersionedTransitionTaskAttributes().GetVersionedTransitionArtifact()
		snapshot := artifact.GetSyncWorkflowStateSnapshotAttributes().GetState()
		mutation := artifact.GetSyncWorkflowStateMutationAttributes().GetStateMutation()
		state, node := snapshot.GetExecutionState(), snapshot.GetChasmNodes()[nodeKey]
		if mutation != nil {
			state, node = mutation.GetExecutionState(), mutation.GetUpdatedChasmNodes()[nodeKey]
		}
		if node == nil {
			return nil
		}
		var updateState chasmworkflowpb.UpdateState
		if err := serialization.Decode(node.GetData(), &updateState); err != nil {
			return err
		}
		reference := updateState.GetCallbackAttachmentEventReferences()[requestID]
		if reference == nil {
			return nil
		}
		legacy := state.GetRequestIds()[requestID]
		if legacy.GetEventId() <= 0 || legacy.GetEventId() != reference.GetEventId() ||
			legacy.GetEventType() != eventType || reference.GetEventType() != eventType {
			return fmt.Errorf("expected a durable callback mirror before injection: legacy=%v CHASM=%v", legacy, reference)
		}
		reference.EventId = common.BufferedEventID
		data, err := serialization.Encode(&updateState)
		if err != nil {
			return err
		}
		node.Data = data
		return nil
	})

	request.Request.RequestId = requestID
	request.Request.CompletionCallbacks = []*commonpb.Callback{{
		Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: httpServer.URL}},
	}}
	_, err = s.clusters[0].FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.Require().NoError(err)
	bufferedLegacy, bufferedReference, err := readReferences(ctx, 0)
	s.Require().NoError(err)
	s.Require().Equal(common.BufferedEventID, bufferedLegacy.GetEventId())
	s.Require().Equal(common.BufferedEventID, bufferedReference.GetEventId())
	s.completeWorkflowTask(ctx, workflowTaskCompletion{Task: held})
	var originalEventID int64
	await.Require(ctx, s.T(), func(t *await.T) {
		legacy, reference, err := readReferences(t.Context(), 0)
		require.NoError(t, err)
		require.Equal(t, eventType, legacy.GetEventType())
		require.Equal(t, eventType, reference.GetEventType())
		require.Positive(t, legacy.GetEventId())
		require.Equal(t, legacy.GetEventId(), reference.GetEventId())
		originalEventID = legacy.GetEventId()
	}, await.Timeout(replicationWaitTime), await.PollFixed(replicationCheckInterval))
	s.T().Logf("A before replication: legacy=%d CHASM=%d", originalEventID, originalEventID)

	// Release only the tasks needed to persist the mismatch. Leave later A-to-B
	// tasks blocked until cleanup so they cannot replace the mismatched state.
	for {
		s.releaseReplicationTask(ctx, toStandby)
		legacy, reference, err := readReferences(ctx, 1)
		s.Require().NoError(err)
		if legacy.GetEventId() == originalEventID && reference.GetEventId() == common.BufferedEventID {
			s.Equal(eventType, legacy.GetEventType())
			s.Equal(eventType, reference.GetEventType())
			s.T().Logf("B persisted before failover: legacy=%d CHASM=%d", legacy.GetEventId(), reference.GetEventId())
			break
		}
	}

	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	retry, err := s.clusters[1].FrontendClient().UpdateWorkflowExecution(ctx, request)
	s.Require().NoError(err)
	s.Equal(enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, retry.GetStage())
	s.Equal(requestID, retry.GetLink().GetWorkflowEvent().GetRequestIdRef().GetRequestId())
	s.Require().NoError(clients[1].SignalWorkflow(ctx, workflowID, run.GetRunID(), "complete-update", nil))

	var backlink *commonpb.Link_WorkflowEvent
	select {
	case backlink = <-receiver.links:
	case <-ctx.Done():
		s.Require().NoError(ctx.Err(), "waiting for callback delivery on B")
	}
	s.Equal(ns, backlink.GetNamespace())
	s.Equal(workflowID, backlink.GetWorkflowId())
	s.Equal(run.GetRunID(), backlink.GetRunId())
	s.Equal(requestID, backlink.GetRequestIdRef().GetRequestId())
	s.Equal(eventType, backlink.GetRequestIdRef().GetEventType())
	await.Require(ctx, s.T(), func(t *await.T) {
		describe, err := clients[1].DescribeWorkflowExecution(t.Context(), workflowID, run.GetRunID())
		require.NoError(t, err)
		require.Len(t, describe.GetCallbacks(), 1)
		require.Equal(t, enumspb.CALLBACK_STATE_SUCCEEDED, describe.GetCallbacks()[0].GetState())
		info := describe.GetWorkflowExtendedInfo().GetRequestIdInfos()[requestID]
		require.Equal(t, originalEventID, info.GetEventId())
		require.Equal(t, eventType, info.GetEventType())
		require.False(t, info.GetBuffered())
	}, await.Timeout(replicationWaitTime), await.PollFixed(replicationCheckInterval))
	s.EqualValues(1, receiver.count.Load())

	s.Require().NoError(clients[1].SignalWorkflow(ctx, workflowID, run.GetRunID(), "stop", nil))
	s.Require().NoError(clients[1].GetWorkflow(ctx, workflowID, run.GetRunID()).Get(ctx, nil))
	var attachmentIDs []int64
	var completed *historypb.HistoryEvent
	for _, event := range s.getWorkflowHistory(ctx, s.T(), 1, ns, execution) {
		for _, options := range event.GetWorkflowExecutionOptionsUpdatedEventAttributes().GetWorkflowUpdateOptions() {
			if options.GetUpdateId() == updateID && options.GetAttachedRequestId() == requestID {
				attachmentIDs = append(attachmentIDs, event.GetEventId())
			}
		}
		if event.GetWorkflowExecutionUpdateCompletedEventAttributes().GetMeta().GetUpdateId() == updateID {
			completed = event
		}
	}
	s.Require().Equal([]int64{originalEventID}, attachmentIDs)
	s.Require().NotNil(completed)
	s.Require().EqualValues(2, completed.GetVersion())
	s.T().Logf("B after retry: one attachment at event %d, one delivered callback, backlink resolves to event %d", originalEventID, originalEventID)

	await.Require(ctx, s.T(), func(t *await.T) {
		description, err := s.clusters[0].AdminClient().DescribeMutableState(t.Context(), &adminservice.DescribeMutableStateRequest{
			Namespace: ns, Execution: execution, Archetype: chasm.WorkflowArchetype,
		})
		require.NoError(t, err)
		info := description.GetDatabaseMutableState().GetExecutionInfo().GetUpdateInfos()[updateID]
		require.Equal(t, completed.GetEventId(), info.GetCompletion().GetEventId())
		history := s.getWorkflowHistory(t.Context(), t.AssertionT(), 0, ns, execution)
		require.True(t, slices.ContainsFunc(history, func(event *historypb.HistoryEvent) bool {
			return event.GetEventId() == completed.GetEventId() && event.GetVersion() == completed.GetVersion() &&
				event.GetWorkflowExecutionUpdateCompletedEventAttributes().GetMeta().GetUpdateId() == updateID
		}), "expected B's Update completion event on A")
	}, await.Timeout(replicationWaitTime), await.PollFixed(replicationCheckInterval))
	s.T().Logf("B-to-A replication: A received UpdateCompleted event %d, version %d", completed.GetEventId(), completed.GetVersion())
}

type updateCallbackReceiver struct {
	count atomic.Int32
	links chan *commonpb.Link_WorkflowEvent
}

func (r *updateCallbackReceiver) CompleteOperation(_ context.Context, req *nexusrpc.CompletionRequest) error {
	if req.State != nexus.OperationStateSucceeded || len(req.Links) != 1 {
		return fmt.Errorf("unexpected callback state or links: %s, %v", req.State, req.Links)
	}
	var result string
	if err := req.Result.Consume(&result); err != nil {
		return err
	}
	if result != "xdc-ok" {
		return fmt.Errorf("unexpected Update result %q", result)
	}
	link, err := commonnexus.ConvertNexusLinkToLinkWorkflowEvent(req.Links[0])
	if err != nil {
		return err
	}
	if r.count.Add(1) == 1 {
		r.links <- link
	}
	return nil
}

// TestNexusOperationEventsReplicated tests that nexus related operation events and state updates are replicated
// across clusters and that the operation machinary functions as expected when failover happens.
// General outline:
// 1. Start two clusters, cluster1 set to active, cluster2 set to standby.
// 2. Start a workflow on cluster1.
// 3. Schedule a nexus operation on cluster1. An error is injected to fail the operation on start.
// 4. Check the operation scheduled event and state changes are replicated to cluster2.
// 5. Failover to cluster2 and unblock the operation start by removing the injected error.
// 6. Wait for the operation to be started on cluster2.
// 7. Fail back to cluster1.
// 8. Complete the operation via callback on cluster1.
// 9. Check that the operation completion triggers a workflow task when we poll on cluster1.
// 10. Complete the workflow.
func (s *NexusStateReplicationSuite) TestNexusOperationEventsReplicated() {
	var callbackToken string
	var publicCallbackUrl string

	failStartOperation := atomic.Bool{}
	failStartOperation.Store(true)
	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			if failStartOperation.Load() {
				return nil, errors.New("injected error for failing nexus start operation")
			}

			callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
			publicCallbackUrl = options.CallbackURL
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
	}
	listenAddr := nexustest.AllocListenAddress()
	nexustest.NewNexusServer(s.T(), listenAddr, h)

	ctx := testcore.NewContext()
	ns := s.createGlobalNamespace()
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())

	// Set URL template after httpAPIAddress is set, see commonnexus.RouteCompletionCallback.
	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(
			s.T(),
			nexusoperations.CallbackURLTemplate,
			// We'll send the callback to cluster1, when we fail back to it.
			"http://"+s.clusters[0].Host().FrontendHTTPAddress()+"/namespaces/{{.NamespaceName}}/nexus/callback")
	}

	// Nexus endpoints registry isn't replicated yet, manually create the same endpoint in both clusters.
	for _, cl := range []operatorservice.OperatorServiceClient{s.clusters[0].OperatorClient(), s.clusters[1].OperatorClient()} {
		_, err := cl.CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_External_{
						External: &nexuspb.EndpointTarget_External{
							Url: "http://" + listenAddr,
						},
					},
				},
			},
		})
		s.NoError(err)
	}

	sdkClient0, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)
	sdkClient1, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[1].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)

	run, err := sdkClient0.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		TaskQueue: "tq",
		ID:        "test",
	}, "workflow")
	s.NoError(err)

	pollRes := s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  endpointName,
						Service:   "service",
						Operation: "operation",
					},
				},
			},
		},
	})
	s.NoError(err)

	// Ensure the scheduled event is replicated.
	s.waitEvent(ctx, sdkClient1, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)

	// Check operation state changes are replicated to cluster2.
	s.waitOperationRetry(ctx, sdkClient1, run)

	// Now failover, and let cluster2 be the active.
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)

	s.NoError(sdkClient1.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "dont-care", nil))

	pollRes = s.pollWorkflowTask(ctx, s.clusters[1].FrontendClient(), ns)

	// Unblock nexus operation start after failover.
	failStartOperation.Store(false)

	s.Eventually(func() bool {
		describeRes, err := sdkClient1.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		s.NoError(err)
		s.Len(describeRes.PendingNexusOperations, 1)
		op := describeRes.PendingNexusOperations[0]
		return op.State == enumspb.PENDING_NEXUS_OPERATION_STATE_STARTED
	}, time.Second*20, time.Millisecond*100)

	_, err = s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands:  []*commandpb.Command{}, // No need to generate other commands, this "workflow" just waits for the operation to complete.
	})
	s.NoError(err)

	// Poll in cluster2 (previously standby) and verify the operation was started.
	pollRes = s.pollWorkflowTask(ctx, s.clusters[1].FrontendClient(), ns)
	_, err = s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands:  []*commandpb.Command{}, // No need to generate other commands, this "workflow" just waits for the operation to complete.
	})
	s.NoError(err)
	idx := slices.IndexFunc(pollRes.History.Events, func(ev *historypb.HistoryEvent) bool {
		return ev.EventType == enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED
	})
	s.Greater(idx, -1)

	// Ensure the started event is replicated back to cluster1.
	s.waitEvent(ctx, sdkClient0, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)

	// Fail back to cluster1.
	s.failover(ns, 1, s.clusters[0].ClusterName(), 11)

	s.completeNexusOperation(ctx, "result", publicCallbackUrl, callbackToken)

	// Verify completion triggers a new workflow task and that the workflow completes.
	pollRes = s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			},
		},
	})
	s.NoError(err)
	idx = slices.IndexFunc(pollRes.History.Events, func(ev *historypb.HistoryEvent) bool {
		return ev.EventType == enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED
	})
	s.Greater(idx, -1)

	s.NoError(run.Get(ctx, nil))
}

func (s *NexusStateReplicationSuite) TestNexusOperationCancelationReplicated() {
	var callbackToken string
	var publicCallbackUrl string
	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
			publicCallbackUrl = options.CallbackURL
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
		OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
			return nil
		},
	}
	listenAddr := nexustest.AllocListenAddress()
	nexustest.NewNexusServer(s.T(), listenAddr, h)

	ctx := testcore.NewContext()
	ns := s.createGlobalNamespace()
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())

	// Set URL template after httpAPIAddress is set, see commonnexus.RouteCompletionCallback.
	// We don't actually want to deliver callbacks in this test, the config just has to be set for nexus task execution.
	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(
			s.T(),
			nexusoperations.CallbackURLTemplate,
			"http://"+s.clusters[0].Host().FrontendHTTPAddress()+"/namespaces/{{.NamespaceName}}/nexus/callback")
	}

	// Nexus endpoints registry isn't replicated yet, manually create the same endpoint in both clusters.
	for _, cl := range []operatorservice.OperatorServiceClient{s.clusters[0].OperatorClient(), s.clusters[1].OperatorClient()} {
		_, err := cl.CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_External_{
						External: &nexuspb.EndpointTarget_External{
							Url: "http://" + listenAddr,
						},
					},
				},
			},
		})
		s.NoError(err)
	}

	sdkClient0, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)
	sdkClient1, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[1].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)

	run, err := sdkClient0.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		TaskQueue: "tq",
		ID:        "test",
	}, "workflow")
	s.NoError(err)

	pollRes := s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  endpointName,
						Service:   "service",
						Operation: "operation",
					},
				},
			},
		},
	})
	s.NoError(err)

	// Ensure the scheduled event is replicated.
	scheduledEventID := s.waitEvent(ctx, sdkClient1, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)

	// Verify the operation started and it is replicated in the passive cluster
	s.waitEvent(ctx, sdkClient1, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)

	pollRes = s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
				Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
					RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
						ScheduledEventId: scheduledEventID,
					},
				},
			},
		},
	})
	s.NoError(err)

	s.Eventually(func() bool {
		describeRes, err := sdkClient0.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		s.NoError(err)
		s.Len(describeRes.PendingNexusOperations, 1)
		op := describeRes.PendingNexusOperations[0]
		fmt.Println(op.CancellationInfo)
		s.NotNil(op.CancellationInfo)
		return op.CancellationInfo.State == enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED
	}, time.Second*20, time.Millisecond*100)

	s.cancelNexusOperation(ctx, publicCallbackUrl, callbackToken)

	// Verify the canceled event is replicated and the passive cluster catches up.
	s.waitEvent(ctx, sdkClient1, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCELED)

	pollRes = s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			},
		},
	})
	s.NoError(err)

	s.NoError(run.Get(ctx, nil))
}

// TestNexusCallbackReplicated tests that nexus callback and state updates are replicated
// across clusters and callback can work as expected when failover happens.
// General outline:
// 1. Start two clusters, cluster1 set to active, cluster2 set to standby.
// 2. Start a workflow will callback on cluster1.
// 3. Terminate the workflow to trigger the callback. An error is injected to always fail the callback.
// 4. Check the callback state changes are replicated to cluster2.
// 5. Failover to cluster2 and unblock the callback by removing the injected error.
// 6. Wait for the callback to complete on both clusters.
func (s *NexusStateReplicationSuite) TestNexusCallbackReplicated() {
	failCallback := atomic.Bool{}
	failCallback.Store(true)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failCallback.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintln(w, "Injected error to trigger callback retry")
			return
		}
		fmt.Fprintln(w, "Callback succeeded")
	}))
	defer ts.Close()

	ctx := testcore.NewContext()
	ns := s.createGlobalNamespace()

	sdkClient0, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)
	sdkClient1, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[1].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)

	tv := testvars.New(s.T())
	startResp, err := sdkClient0.WorkflowService().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
		Namespace:    ns,
		WorkflowId:   tv.WorkflowID(),
		WorkflowType: tv.WorkflowType(),
		TaskQueue:    tv.TaskQueue(),
		RequestId:    uuid.NewString(),
		CompletionCallbacks: []*commonpb.Callback{
			{
				Variant: &commonpb.Callback_Nexus_{
					Nexus: &commonpb.Callback_Nexus{
						Url: ts.URL,
					},
				},
			},
		},
	})
	s.NoError(err)

	// Terminate the workflow to trigger the callback.
	err = sdkClient0.TerminateWorkflow(ctx, tv.WorkflowID(), startResp.RunId, "terminate workflow to trigger callback")
	s.NoError(err)

	// Check callback state changes are replicated to cluster2.
	s.waitCallback(ctx, sdkClient1, &commonpb.WorkflowExecution{
		WorkflowId: tv.WorkflowID(),
		RunId:      startResp.GetRunId(),
	}, func(callback *workflowpb.CallbackInfo) bool {
		return callback.Attempt > 2
	})

	// Failover to cluster2.
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)

	// Unblock callback after failover.
	failCallback.Store(false)

	// Check callback can complete on cluster2 after failover,
	// and succeeded state will be replicated back to cluster1.
	for _, sdkClient := range []sdkclient.Client{sdkClient0, sdkClient1} {
		s.waitCallback(ctx, sdkClient, &commonpb.WorkflowExecution{
			WorkflowId: tv.WorkflowID(),
			RunId:      startResp.GetRunId(),
		}, func(callback *workflowpb.CallbackInfo) bool {
			return callback.State == enumspb.CALLBACK_STATE_SUCCEEDED
		})
	}
}

func (s *NexusStateReplicationSuite) TestNexusOperationBufferedCompletionReplicated() {
	ctx := testcore.NewContext()
	ns := s.createGlobalNamespace()
	taskQueue := "tq"

	allowCompletion := atomic.Bool{}
	attemptCount := atomic.Int32{}

	h := nexustest.Handler{
		OnStartOperation: func(
			ctx context.Context,
			service, operation string,
			input *nexus.LazyValue,
			options nexus.StartOperationOptions,
		) (nexus.HandlerStartOperationResult[any], error) {
			attemptCount.Add(1)
			if !allowCompletion.Load() {
				return nil, nexus.HandlerErrorf(nexus.HandlerErrorTypeInternal, "injected error to trigger operation retry")
			}

			return &nexus.HandlerStartOperationResultSync[any]{
				Value: "",
			}, nil
		},
	}

	listenAddr := nexustest.AllocListenAddress()
	nexustest.NewNexusServer(s.T(), listenAddr, h)

	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(
			s.T(),
			nexusoperations.CallbackURLTemplate,
			"http://"+s.clusters[0].Host().FrontendHTTPAddress()+"/namespaces/{{.NamespaceName}}/nexus/callback",
		)
	}

	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())
	for _, cl := range s.clusters {
		_, err := cl.OperatorClient().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_External_{
						External: &nexuspb.EndpointTarget_External{
							Url: "http://" + listenAddr,
						},
					},
				},
			},
		})
		s.NoError(err)
	}

	sdkClient0, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)
	sdkClient1, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[1].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)

	run, err := sdkClient0.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		TaskQueue: taskQueue,
	}, "workflow")
	s.NoError(err)

	pollResp := s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)

	// Schedule operation and start timer to force next WFT
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: pollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  endpointName,
						Service:   "service",
						Operation: "operation",
					},
				},
			},
			{
				CommandType: enumspb.COMMAND_TYPE_START_TIMER,
				Attributes: &commandpb.Command_StartTimerCommandAttributes{
					StartTimerCommandAttributes: &commandpb.StartTimerCommandAttributes{
						TimerId:            "timer-1",
						StartToFireTimeout: durationpb.New(1 * time.Second),
					},
				},
			},
		},
	})
	s.NoError(err)

	// Poll next WFT which will be scheduled when timer fires
	secondPollResp, err := s.clusters[0].FrontendClient().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: ns,
		TaskQueue: &taskqueuepb.TaskQueue{Name: taskQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:  "test",
	})
	s.NoError(err)
	s.NotNil(secondPollResp)

	// Find the scheduled event ID from history
	var scheduledEventID int64
	for _, e := range secondPollResp.History.Events {
		if e.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED {
			scheduledEventID = e.GetEventId()
			break
		}
	}
	s.Positive(scheduledEventID)

	// Allow operation to complete synchronously during next retry attempt
	allowCompletion.Store(true)

	// Wait for operation completion to be recorded
	s.Eventually(func() bool {
		desc, err := sdkClient0.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		s.NoError(err)
		return len(desc.PendingNexusOperations) == 0
	}, 10*time.Second, 200*time.Millisecond)

	// Try to cancel operation - should succeed since completion is buffered
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: secondPollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
				Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
					RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
						ScheduledEventId: scheduledEventID,
					},
				},
			},
		},
	})
	s.NoError(err, "Cancel request should be accepted when operation has buffered completion")

	// Ensure no pending operations in passive cluster state
	s.Eventually(func() bool {
		desc, err := sdkClient1.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		s.NoError(err)
		return len(desc.PendingNexusOperations) == 0
	}, 10*time.Second, 200*time.Millisecond)

	finalPollResp := s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Identity:  "test",
		TaskToken: finalPollResp.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			},
		},
	})
	s.NoError(err)

	// Verify history in both clusters
	for _, sdkClient := range []sdkclient.Client{sdkClient0, sdkClient1} {
		historyIterator := sdkClient.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var events []*historypb.HistoryEvent
		for historyIterator.HasNext() {
			e, err := historyIterator.Next()
			s.NoError(err)
			events = append(events, e)
		}
		s.ContainsHistoryEvents(`
NexusOperationCancelRequested
NexusOperationCompleted
`, events)
	}
}

// mixedFlagOperation contains the handles needed after failover.
type mixedFlagOperation struct {
	ctx               context.Context
	ns                string
	run               sdkclient.WorkflowRun
	scheduledEventID  int64
	callbackToken     string
	publicCallbackURL string
	sourceClient      sdkclient.Client
	targetClient      sdkclient.Client
}

// TestNexusOperationChasmReplicatedWithMixedFlag verifies completion and
// cancellation of replicated CHASM Nexus operations after failover to a cluster
// where CHASM-backed Nexus operation creation is disabled.
func (s *NexusStateReplicationSuite) TestNexusOperationChasmReplicatedWithMixedFlag() {
	if !s.chasmEnabled {
		s.T().Skip("mixed-flag scenario is only meaningful for the CHASM variant")
	}

	testCases := []struct {
		name          string
		afterFailover func(op mixedFlagOperation)
	}{
		{
			// Complete the replicated CHASM operation on the flag-off cluster.
			name: "Completion",
			afterFailover: func(op mixedFlagOperation) {
				s.completeNexusOperation(op.ctx, "result", op.publicCallbackURL, op.callbackToken)

				// The completion replicates and the operation reaches a terminal state on the target.
				s.waitEvent(op.ctx, op.targetClient, op.run, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)

				s.completeWorkflow(op)
			},
		},
		{
			// Cancel the replicated CHASM operation on the flag-off cluster.
			name: "Cancelation",
			afterFailover: func(op mixedFlagOperation) {
				pollRes := s.pollWorkflowTask(op.ctx, s.clusters[1].FrontendClient(), op.ns)
				_, err := s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(op.ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
					TaskToken: pollRes.TaskToken,
					Commands: []*commandpb.Command{
						{
							CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
							Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
								RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
									ScheduledEventId: op.scheduledEventID,
								},
							},
						},
					},
				})
				s.NoError(err)

				// Wait for cancellation to succeed on the flag-off cluster.
				await.RequireTrue(s.T(), func() bool {
					describeRes, err := op.targetClient.DescribeWorkflowExecution(op.ctx, op.run.GetID(), op.run.GetRunID())
					if err != nil || len(describeRes.PendingNexusOperations) != 1 {
						return false
					}
					cancellationInfo := describeRes.PendingNexusOperations[0].CancellationInfo
					return cancellationInfo != nil &&
						cancellationInfo.State == enumspb.NEXUS_OPERATION_CANCELLATION_STATE_SUCCEEDED
				}, await.Timeout(time.Second*20))

				s.cancelNexusOperation(op.ctx, op.publicCallbackURL, op.callbackToken)

				// The canceled event replicates back to the now-standby cluster.
				s.waitEvent(op.ctx, op.sourceClient, op.run, enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCELED)

				s.completeWorkflow(op)
			},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			op := s.setupMixedFlagChasmOperation()
			tc.afterFailover(op)
		})
	}
}

// TestHSMTokenCompletesHSMOperationAfterResetWithNonzeroFailoverVersion verifies that the native
// HSM reset fallback remains valid when failover changes the namespace version before reset.
func (s *NexusStateReplicationSuite) TestHSMTokenCompletesHSMOperationAfterResetWithNonzeroFailoverVersion() {
	if s.chasmEnabled {
		s.T().Skip("same-framework scenario is covered by the HSM suite variants")
	}

	op := s.setupOperationForHSMFailoverTarget(false)
	s.completeTokenAfterFailoverResetToHSM(op, "HSM token to HSM completion after nonzero failover")
}

// TestChasmTokenCompletesHSMOperationAfterResetWithNonzeroFailoverVersion verifies that a CHASM
// callback token can complete an operation rebuilt into HSM after failover and reset. The failover
// is significant: the rebuilt HSM node has a nonzero initial failover version that is absent from
// the CHASM token.
func (s *NexusStateReplicationSuite) TestChasmTokenCompletesHSMOperationAfterResetWithNonzeroFailoverVersion() {
	if !s.chasmEnabled {
		s.T().Skip("cross-framework scenario starts with a CHASM operation")
	}

	op := s.setupMixedFlagChasmOperation()
	s.completeTokenAfterFailoverResetToHSM(op, "CHASM token to HSM completion after nonzero failover")
}

func (s *NexusStateReplicationSuite) completeTokenAfterFailoverResetToHSM(op mixedFlagOperation, reason string) {
	s.T().Helper()
	namespaceDescription := s.describeNamespace(s.T(), s.clusters[1], op.ns, true)
	s.Positive(namespaceDescription.GetFailoverVersion())

	// Finish a workflow task after NexusOperationStarted so reset reapplies the pending operation.
	pollRes := s.pollWorkflowTask(op.ctx, s.clusters[1].FrontendClient(), op.ns)
	_, err := s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(op.ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
	})
	s.NoError(err)

	originalExecution := &commonpb.WorkflowExecution{WorkflowId: op.run.GetID(), RunId: op.run.GetRunID()}
	var resetPoint int64
	for _, event := range s.getWorkflowHistory(op.ctx, s.T(), 1, op.ns, originalExecution) {
		if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			resetPoint = event.GetEventId()
		}
	}
	s.Greater(resetPoint, op.scheduledEventID)

	resetResponse, err := s.clusters[1].FrontendClient().ResetWorkflowExecution(op.ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace:                 op.ns,
		WorkflowExecution:         originalExecution,
		Reason:                    reason,
		RequestId:                 uuid.NewString(),
		WorkflowTaskFinishEventId: resetPoint,
	})
	s.NoError(err)
	resetExecution := &commonpb.WorkflowExecution{WorkflowId: op.run.GetID(), RunId: resetResponse.GetRunId()}
	s.assertOperationInHSMTree(op.ctx, s.clusters[1], op.ns, resetExecution, op.scheduledEventID)

	completion := nexusrpc.CompleteOperationOptions{
		Result: testcore.MustToPayload(s.T(), "result"),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: op.callbackToken},
	}
	completionClient := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		Serializer: commonnexus.PayloadSerializer,
	})
	s.NoError(completionClient.CompleteOperation(op.ctx, op.publicCallbackURL, completion))

	resetRun := op.targetClient.GetWorkflow(op.ctx, op.run.GetID(), resetResponse.GetRunId())
	s.waitEvent(op.ctx, op.targetClient, resetRun, enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED)
	history := s.getWorkflowHistory(op.ctx, s.T(), 1, op.ns, resetExecution)
	var completedEvents int
	for _, event := range history {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED {
			completedEvents++
			s.Equal(testcore.MustToPayload(s.T(), "result"), event.GetNexusOperationCompletedEventAttributes().GetResult())
		}
	}
	s.Equal(1, completedEvents)

	// A duplicate callback cannot produce a second terminal transition.
	err = completionClient.CompleteOperation(op.ctx, op.publicCallbackURL, completion)
	var handlerError *nexus.HandlerError
	s.ErrorAs(err, &handlerError)
	s.Equal(nexus.HandlerErrorTypeNotFound, handlerError.Type)
	history = s.getWorkflowHistory(op.ctx, s.T(), 1, op.ns, resetExecution)
	completedEvents = 0
	for _, event := range history {
		if event.GetEventType() == enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED {
			completedEvents++
		}
	}
	s.Equal(1, completedEvents)

	// Complete the workflow and verify its result on the reset run.
	pollRes = s.pollWorkflowTask(op.ctx, s.clusters[1].FrontendClient(), op.ns)
	_, err = s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(op.ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
					Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{testcore.MustToPayload(s.T(), "workflow-result")}},
				},
			},
		}},
	})
	s.NoError(err)
	var workflowResult string
	s.NoError(resetRun.Get(op.ctx, &workflowResult))
	s.Equal("workflow-result", workflowResult)
}

// setupMixedFlagChasmOperation creates a CHASM operation, waits for it to
// replicate to the flag-off cluster, then fails over and returns its handles.
func (s *NexusStateReplicationSuite) setupMixedFlagChasmOperation() mixedFlagOperation {
	return s.setupOperationForHSMFailoverTarget(true)
}

// setupOperationForHSMFailoverTarget creates an operation on cluster 0, waits for it to replicate
// to the HSM-configured cluster 1, then fails over and returns its handles. Existing operation state
// continues to use its original backend after replication.
func (s *NexusStateReplicationSuite) setupOperationForHSMFailoverTarget(chasmOnSource bool) mixedFlagOperation {
	var callbackToken string
	var publicCallbackURL string
	h := nexustest.Handler{
		OnStartOperation: func(ctx context.Context, service, operation string, input *nexus.LazyValue, options nexus.StartOperationOptions) (nexus.HandlerStartOperationResult[any], error) {
			callbackToken = options.CallbackHeader.Get(commonnexus.CallbackTokenHeader)
			publicCallbackURL = options.CallbackURL
			return &nexus.HandlerStartOperationResultAsync{OperationToken: "test"}, nil
		},
		OnCancelOperation: func(ctx context.Context, service, operation, token string, options nexus.CancelOperationOptions) error {
			return nil
		},
	}
	listenAddr := nexustest.AllocListenAddress()
	nexustest.NewNexusServer(s.T(), listenAddr, h)

	ctx := testcore.NewContext()
	ns := s.createGlobalNamespace()
	endpointName := testcore.RandomizedNexusEndpoint(s.T().Name())

	sourceRolloutPercent := 0
	if chasmOnSource {
		sourceRolloutPercent = 100
	}
	s.clusters[0].OverrideDynamicConfig(s.T(), chasmnexusoperation.EnableChasmWorkflowOperations, chasmOnSource)
	s.clusters[0].OverrideDynamicConfig(s.T(), chasmnexusoperation.ChasmWorkflowOperationsRolloutPercent, sourceRolloutPercent)
	s.clusters[1].OverrideDynamicConfig(s.T(), chasmnexusoperation.EnableChasmWorkflowOperations, false)
	s.clusters[1].OverrideDynamicConfig(s.T(), chasmnexusoperation.ChasmWorkflowOperationsRolloutPercent, 0)

	// Route callbacks to the failover target.
	for _, cluster := range s.clusters {
		cluster.OverrideDynamicConfig(
			s.T(),
			nexusoperations.CallbackURLTemplate,
			"http://"+s.clusters[1].Host().FrontendHTTPAddress()+"/namespaces/{{.NamespaceName}}/nexus/callback")
	}

	// Nexus endpoints are not replicated yet, so create the endpoint in both clusters.
	for _, cl := range []operatorservice.OperatorServiceClient{s.clusters[0].OperatorClient(), s.clusters[1].OperatorClient()} {
		_, err := cl.CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: endpointName,
				Target: &nexuspb.EndpointTarget{
					Variant: &nexuspb.EndpointTarget_External_{
						External: &nexuspb.EndpointTarget_External{
							Url: "http://" + listenAddr,
						},
					},
				},
			},
		})
		s.NoError(err)
	}

	sdkClient0, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[0].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)
	sdkClient1, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  s.clusters[1].Host().FrontendGRPCAddress(),
		Namespace: ns,
	})
	s.NoError(err)

	run, err := sdkClient0.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		TaskQueue: "tq",
		ID:        "test",
	}, "workflow")
	s.NoError(err)

	pollRes := s.pollWorkflowTask(ctx, s.clusters[0].FrontendClient(), ns)
	_, err = s.clusters[0].FrontendClient().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  endpointName,
						Service:   "service",
						Operation: "operation",
					},
				},
			},
		},
	})
	s.NoError(err)

	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}

	scheduledEventID := s.waitEvent(ctx, sdkClient0, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)
	s.waitEvent(ctx, sdkClient1, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED)
	s.waitEvent(ctx, sdkClient1, run, enumspb.EVENT_TYPE_NEXUS_OPERATION_STARTED)
	decodedCallbackToken, err := commonnexus.DecodeCallbackToken(callbackToken)
	s.NoError(err)
	completionToken, err := (&commonnexus.CallbackTokenGenerator{}).DecodeCompletion(decodedCallbackToken)
	s.NoError(err)
	if chasmOnSource {
		s.NotEmpty(completionToken.GetComponentRef())
		s.Nil(completionToken.GetRef())
		s.assertOperationInChasmTree(ctx, s.clusters[0], ns, execution, scheduledEventID)
		s.assertOperationInChasmTree(ctx, s.clusters[1], ns, execution, scheduledEventID)
	} else {
		s.Empty(completionToken.GetComponentRef())
		s.NotNil(completionToken.GetRef())
		s.assertOperationInHSMTree(ctx, s.clusters[0], ns, execution, scheduledEventID)
		s.assertOperationInHSMTree(ctx, s.clusters[1], ns, execution, scheduledEventID)
	}

	// Fail over to the flag-off cluster.
	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)

	return mixedFlagOperation{
		ctx:               ctx,
		ns:                ns,
		run:               run,
		scheduledEventID:  scheduledEventID,
		callbackToken:     callbackToken,
		publicCallbackURL: publicCallbackURL,
		sourceClient:      sdkClient0,
		targetClient:      sdkClient1,
	}
}

// completeWorkflow polls the next workflow task on the failover target and completes the workflow.
func (s *NexusStateReplicationSuite) completeWorkflow(op mixedFlagOperation) {
	pollRes := s.pollWorkflowTask(op.ctx, s.clusters[1].FrontendClient(), op.ns)
	_, err := s.clusters[1].FrontendClient().RespondWorkflowTaskCompleted(op.ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		TaskToken: pollRes.TaskToken,
		Commands: []*commandpb.Command{
			{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
				},
			},
		},
	})
	s.NoError(err)
	s.NoError(op.run.Get(op.ctx, nil))
}

// assertOperationInChasmTree verifies the operation is stored as a CHASM node and
// not as an HSM sub-state-machine.
func (s *NexusStateReplicationSuite) assertOperationInChasmTree(
	ctx context.Context,
	cluster *testcore.TestCluster,
	ns string,
	execution *commonpb.WorkflowExecution,
	scheduledEventID int64,
) {
	s.T().Helper()
	opID := strconv.FormatInt(scheduledEventID, 10)
	desc, err := cluster.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns,
		Execution: execution,
		Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	_, inHSM := desc.DatabaseMutableState.GetExecutionInfo().
		GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById()[opID]
	_, inCHASM := desc.DatabaseMutableState.GetChasmNodes()["Operations#"+opID]
	s.True(inCHASM, "operation %s should be stored as a CHASM node on cluster %s", opID, cluster.ClusterName())
	s.False(inHSM, "operation %s should not be an HSM sub-state-machine on cluster %s", opID, cluster.ClusterName())
}

// assertOperationInHSMTree verifies the operation is stored as an HSM sub-state-machine and not a
// CHASM node.
func (s *NexusStateReplicationSuite) assertOperationInHSMTree(
	ctx context.Context,
	cluster *testcore.TestCluster,
	ns string,
	execution *commonpb.WorkflowExecution,
	scheduledEventID int64,
) {
	s.T().Helper()
	opID := strconv.FormatInt(scheduledEventID, 10)
	desc, err := cluster.AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns,
		Execution: execution,
		Archetype: chasm.WorkflowArchetype,
	})
	s.NoError(err)
	_, inHSM := desc.DatabaseMutableState.GetExecutionInfo().
		GetSubStateMachinesByType()[nexusoperations.OperationMachineType].GetMachinesById()[opID]
	_, inCHASM := desc.DatabaseMutableState.GetChasmNodes()["Operations#"+opID]
	s.True(inHSM, "operation %s should be stored as an HSM sub-state-machine on cluster %s", opID, cluster.ClusterName())
	s.False(inCHASM, "operation %s should not be a CHASM node on cluster %s", opID, cluster.ClusterName())
}

func (s *NexusStateReplicationSuite) waitEvent(ctx context.Context, sdkClient sdkclient.Client, run sdkclient.WorkflowRun, eventType enumspb.EventType) (eventID int64) {
	s.Eventually(func() bool {
		history := sdkClient.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for history.HasNext() {
			event, err := history.Next()
			s.NoError(err)
			if event.EventType == eventType {
				eventID = event.EventId
				return true
			}
		}
		return false
	}, time.Second*10, time.Millisecond*100)
	return
}

func (s *NexusStateReplicationSuite) waitOperationRetry(
	ctx context.Context,
	sdkClient sdkclient.Client,
	run sdkclient.WorkflowRun,
) {
	s.Eventually(func() bool {
		descResp, err := sdkClient.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		s.NoError(err)
		s.Len(descResp.GetPendingNexusOperations(), 1)
		return descResp.GetPendingNexusOperations()[0].Attempt > 2
	}, time.Second*10, time.Millisecond*100)
}

func (s *NexusStateReplicationSuite) pollWorkflowTask(ctx context.Context, client workflowservice.WorkflowServiceClient, ns string) *workflowservice.PollWorkflowTaskQueueResponse {
	pollRes, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: ns,
		TaskQueue: &taskqueuepb.TaskQueue{
			Name: "tq",
			Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
		},
		Identity: "test",
	})
	s.NoError(err)
	return pollRes
}

func (s *NexusStateReplicationSuite) waitCallback(
	ctx context.Context,
	sdkClient sdkclient.Client,
	execution *commonpb.WorkflowExecution,
	condition func(callback *workflowpb.CallbackInfo) bool,
) {
	s.EventuallyWithT(func(t *assert.CollectT) {
		descResp, err := sdkClient.DescribeWorkflowExecution(ctx, execution.WorkflowId, execution.RunId)
		require.NoError(t, err)
		require.Len(t, descResp.GetCallbacks(), 1)
		require.True(t, condition(descResp.GetCallbacks()[0]))
	}, time.Second*20, time.Millisecond*100)
}

func (s *NexusStateReplicationSuite) completeNexusOperation(ctx context.Context, result any, callbackUrl, callbackToken string) {
	completion := nexusrpc.CompleteOperationOptions{
		Result: testcore.MustToPayload(s.T(), result),
		Header: nexus.Header{commonnexus.CallbackTokenHeader: callbackToken},
	}
	client := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		Serializer: commonnexus.PayloadSerializer,
	})
	err := client.CompleteOperation(ctx, callbackUrl, completion)
	s.NoError(err)
}

func (s *NexusStateReplicationSuite) cancelNexusOperation(ctx context.Context, callbackUrl, callbackToken string) {
	completion := nexusrpc.CompleteOperationOptions{
		Error: nexus.NewOperationCanceledErrorf("operation canceled"),
	}
	if callbackToken != "" {
		completion.Header = nexus.Header{commonnexus.CallbackTokenHeader: callbackToken}
	}
	c := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		Serializer: commonnexus.PayloadSerializer,
	})
	err := c.CompleteOperation(ctx, callbackUrl, completion)
	s.NoError(err)
}
