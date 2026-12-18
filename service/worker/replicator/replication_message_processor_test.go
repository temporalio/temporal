package replicator

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"
	commonpb "go.temporal.io/api/common/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	matchingclient "go.temporal.io/server/client/matching"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/common/wideevents"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type replicationEventCaptureLogger struct {
	embedded.Logger
	records []otellog.Record
}

type customNamespaceReplicationTaskEventDataProvider struct{}

func (customNamespaceReplicationTaskEventDataProvider) Extract(
	task *replicationspb.ReplicationTask,
) (wideevents.NamespaceReplicationTaskEventData, bool) {
	if int32(task.GetTaskType()) != 1002 {
		return wideevents.NamespaceReplicationTaskEventData{}, false
	}
	return wideevents.NamespaceReplicationTaskEventData{
		TaskType:            int32(task.GetTaskType()),
		TaskKind:            "custom_namespace_config",
		NamespaceID:         "custom-namespace-id",
		Operation:           "update_config",
		TaskPayload:         wrapperspb.Bytes(task.GetData().GetData()),
		TaskFingerprintData: task.GetData().GetData(),
	}, true
}

func (l *replicationEventCaptureLogger) Emit(_ context.Context, record otellog.Record) {
	l.records = append(l.records, record)
}

func (l *replicationEventCaptureLogger) Enabled(context.Context, otellog.EnabledParameters) bool {
	return true
}

func TestNamespaceReplicationResumesAfterOwnershipHandoff(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	resolver := membership.NewMockServiceResolver(ctrl)
	peer := adminservicemock.NewMockAdminServiceClient(ctrl)
	host := membership.NewHostInfoFromAddress("worker-a")
	otherHost := membership.NewHostInfoFromAddress("worker-b")
	p := &replicationMessageProcessor{
		hostInfo:               host,
		serviceResolver:        resolver,
		currentCluster:         "target",
		sourceCluster:          "source",
		logger:                 log.NewNoopLogger(),
		remotePeer:             peer,
		lastRetrievedMessageID: persistence.EmptyQueueMessageID,
		lastProcessedMessageID: persistence.EmptyQueueMessageID,
	}
	fetch := func(cursor int64) *gomock.Call {
		return peer.EXPECT().GetNamespaceReplicationMessages(gomock.Any(), protomock.Eq(
			&adminservice.GetNamespaceReplicationMessagesRequest{
				ClusterName:            p.currentCluster,
				LastRetrievedMessageId: cursor,
				LastProcessedMessageId: cursor,
			},
		))
	}
	reply := func(cursor int64) *adminservice.GetNamespaceReplicationMessagesResponse {
		return &adminservice.GetNamespaceReplicationMessagesResponse{
			Messages: &replicationspb.ReplicationMessages{LastRetrievedMessageId: cursor},
		}
	}

	gomock.InOrder(
		resolver.EXPECT().Lookup(p.sourceCluster).Return(host, nil),
		fetch(persistence.EmptyQueueMessageID).Return(reply(10), nil),
		resolver.EXPECT().Lookup(p.sourceCluster).Return(host, nil),
		fetch(10).Return(reply(20), nil),
		resolver.EXPECT().Lookup(p.sourceCluster).Return(otherHost, nil),
		resolver.EXPECT().Lookup(p.sourceCluster).Return(host, nil),
		fetch(persistence.EmptyQueueMessageID).Return(nil, serviceerror.NewUnavailable("checkpoint lookup failed")),
		resolver.EXPECT().Lookup(p.sourceCluster).Return(host, nil),
		fetch(persistence.EmptyQueueMessageID).Return(reply(100), nil),
		resolver.EXPECT().Lookup(p.sourceCluster).Return(host, nil),
		fetch(100).Return(reply(110), nil),
	)

	for range 6 {
		p.handleReplicationTasks()
	}
}

// TestRetryPolicyForTask verifies that the processor's per-task retry-policy
// selector hands out a distinct policy for namespace tasks (which need the
// wider CAS-tolerant budget) and a shared default policy for all other task
// types.
func TestRetryPolicyForTask(t *testing.T) {
	p := newReplicationMessageProcessor(
		"currentCluster",
		"sourceCluster",
		nil, // logger
		nil, // eventLogger
		dynamicconfig.GetBoolPropertyFn(false),
		nil, // userDataReplicationEvents
		wideevents.NewDefaultNamespaceReplicationTaskEventDataProvider(),
		nil,                        // remotePeer
		metrics.NoopMetricsHandler, // metricsHandler — actually used by constructor
		nil,                        // namespaceTaskExecutor
		nil,                        // customTaskHandler
		nil,                        // hostInfo
		nil,                        // serviceResolver
		nil,                        // namespaceReplicationQueue
		nil,                        // matchingClient
		nil,                        // namespaceRegistry
	)

	nsTask := &replicationspb.ReplicationTask{TaskType: enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK}
	tqTask := &replicationspb.ReplicationTask{TaskType: enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA}
	historyTask := &replicationspb.ReplicationTask{TaskType: enumsspb.REPLICATION_TASK_TYPE_HISTORY_TASK}
	unspecifiedTask := &replicationspb.ReplicationTask{TaskType: enumsspb.REPLICATION_TASK_TYPE_UNSPECIFIED}

	nsPolicy := p.retryPolicyForTask(nsTask)
	defaultPolicy := p.retryPolicyForTask(tqTask)

	require.NotSame(t, nsPolicy, defaultPolicy,
		"namespace task must use a different retry policy from other task types")

	// All non-namespace task types share the same default policy instance.
	require.Same(t, defaultPolicy, p.retryPolicyForTask(historyTask))
	require.Same(t, defaultPolicy, p.retryPolicyForTask(unspecifiedTask))

	// Selector is stable across calls.
	require.Same(t, nsPolicy, p.retryPolicyForTask(nsTask))
}

func TestHandleNamespaceReplicationTaskEmitsReceivedAndPassesProcessingContext(t *testing.T) {
	for _, tc := range []struct {
		name         string
		sourceTaskID int64
	}{
		{name: "nonzero source task ID", sourceTaskID: 42},
		{name: "zero source task ID", sourceTaskID: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, task, executor, _, eventLogger := newReplicationEventTestProcessor(t, true, 2)
			task.SourceTaskId = tc.sourceTaskID
			var processingContext wideevents.NamespaceReplicationTaskContext
			var processingContextSet bool
			executor.EXPECT().Execute(gomock.Any(), task.GetNamespaceTaskAttributes()).DoAndReturn(
				func(ctx context.Context, _ *replicationspb.NamespaceTaskAttributes) error {
					processingContext, processingContextSet = wideevents.NamespaceReplicationTaskContextFromContext(ctx)
					return nil
				},
			)

			p.handleReplicationTasks()
			require.Equal(t, []string{"received"}, replicationEventPhases(eventLogger.records))

			received := replicationEventDetails(t, eventLogger.records[0])
			require.InDelta(t, float64(tc.sourceTaskID), received["source_task_id"], 0)
			require.Equal(t, "cluster-a", received["source_cluster"])
			require.Equal(t, "cluster-b", received["target_cluster"])
			require.True(t, processingContextSet)
			eventData, ok := wideevents.NewDefaultNamespaceReplicationTaskEventDataProvider().Extract(task)
			require.True(t, ok)
			require.Equal(t, wideevents.NamespaceReplicationTaskContext{
				SourceCluster: "cluster-a",
				TargetCluster: "cluster-b",
				SourceTaskID:  &tc.sourceTaskID,
				AttemptCount:  1,
				EventData:     eventData,
			}, processingContext)
		})
	}
}

func TestHandleNamespaceReplicationTaskCountsRetries(t *testing.T) {
	p, _, executor, _, eventLogger := newReplicationEventTestProcessor(t, true, 2)
	attempt := 0
	var processingContext wideevents.NamespaceReplicationTaskContext
	executor.EXPECT().Execute(gomock.Any(), gomock.Any()).Times(2).DoAndReturn(
		func(ctx context.Context, _ *replicationspb.NamespaceTaskAttributes) error {
			attempt++
			processingContext, _ = wideevents.NamespaceReplicationTaskContextFromContext(ctx)
			if attempt == 1 {
				return serviceerror.NewUnavailable("retry")
			}
			return nil
		},
	)

	p.handleReplicationTasks()
	require.Equal(t, []string{"received"}, replicationEventPhases(eventLogger.records))
	require.Equal(t, 2, processingContext.AttemptCount)
}

func TestHandleNamespaceReplicationTaskEmitsDLQed(t *testing.T) {
	p, task, executor, queue, eventLogger := newReplicationEventTestProcessor(t, true, 1)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	p.metricsHandler = metricsHandler
	p.applyOutcomeMetricsHandler = metricsHandler
	executor.EXPECT().Execute(gomock.Any(), task.GetNamespaceTaskAttributes()).Return(serviceerror.NewInvalidArgument("bad task"))
	queue.EXPECT().PublishToDLQ(gomock.Any(), task).Return(nil)

	p.handleReplicationTasks()
	require.Equal(t, []string{"received", "dlqed"}, replicationEventPhases(eventLogger.records))
	dlqed := replicationEventDetails(t, eventLogger.records[1])
	require.InDelta(t, float64(1), dlqed["attempt_count"], 0)
	require.Equal(t, "bad task", dlqed["error"])
	require.NotContains(t, dlqed, "persistence_request")
	recordings := capture.Snapshot()[metrics.ReplicatorFailures.Name()]
	require.Len(t, recordings, 1)
	taskTypeTag := metrics.ReplicationTaskTypeTag(task.TaskType)
	require.Equal(t, taskTypeTag.Value, recordings[0].Tags[taskTypeTag.Key])
	terminalFailures := capture.Snapshot()[metrics.NamespaceReplicationApplyOutcomes.Name()]
	require.Len(t, terminalFailures, 1)
	require.Equal(t, "terminal_failure", terminalFailures[0].Tags[metrics.OutcomeTag("").Key])
	require.Equal(t, "update", terminalFailures[0].Tags[metrics.OperationTag("").Key])
	require.Equal(t, nsreplication.LegacyMetricsTransport, terminalFailures[0].Tags[metrics.TransportTag("").Key])
	require.Len(t, capture.Snapshot()[metrics.NamespaceReplicationApplyEndToEndLatency.Name()], 1)
}

func TestHandleNamespaceReplicationTaskDLQFailureDoesNotEmitTerminalOutcome(t *testing.T) {
	p, task, executor, queue, _ := newReplicationEventTestProcessor(t, false, 1)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	p.metricsHandler = metricsHandler
	p.applyOutcomeMetricsHandler = metricsHandler
	executor.EXPECT().Execute(gomock.Any(), task.GetNamespaceTaskAttributes()).Return(serviceerror.NewInvalidArgument("bad task"))
	queue.EXPECT().PublishToDLQ(gomock.Any(), task).Return(serviceerror.NewInvalidArgument("dlq unavailable"))

	p.handleReplicationTasks()

	require.Empty(t, capture.Snapshot()[metrics.NamespaceReplicationApplyOutcomes.Name()])
	require.Empty(t, capture.Snapshot()[metrics.NamespaceReplicationApplyEndToEndLatency.Name()])
}

func TestHandleTaskQueueUserDataDLQEmitsTerminalOutcome(t *testing.T) {
	p, task, _, queue, _ := newReplicationEventTestProcessor(t, false, 1)
	controller := gomock.NewController(t)
	registry := namespace.NewMockRegistry(controller)
	matchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	p.metricsHandler = metricsHandler
	p.applyOutcomeMetricsHandler = metricsHandler
	p.namespaceRegistry = registry
	p.matchingClient = matchingClient
	task.TaskType = enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA
	task.Attributes = &replicationspb.ReplicationTask_TaskQueueUserDataAttributes{
		TaskQueueUserDataAttributes: &replicationspb.TaskQueueUserDataAttributes{
			NamespaceId:   "namespace-id",
			TaskQueueName: "task-queue",
		},
	}
	ns := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: "namespace-id", Name: "payments"},
		nil,
		&persistencespb.NamespaceReplicationConfig{Clusters: []string{"cluster-a", "cluster-b"}},
		0,
	)
	registry.EXPECT().GetNamespaceByID(namespace.ID("namespace-id")).Return(ns, nil).Times(2)
	matchingClient.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).
		Return(nil, serviceerror.NewInvalidArgument("bad task queue data"))
	queue.EXPECT().PublishToDLQ(gomock.Any(), task).Return(nil)

	p.handleReplicationTasks()

	require.Empty(t, capture.Snapshot()[metrics.NamespaceReplicationApplyOutcomes.Name()])
	require.Empty(t, capture.Snapshot()[metrics.NamespaceReplicationApplyEndToEndLatency.Name()])
	outcomes := capture.Snapshot()[metrics.TaskQueueUserDataReplicationApplyOutcomes.Name()]
	require.Len(t, outcomes, 1)
	require.Equal(t, taskQueueUserDataMetricsOutcomeTerminalFailure, outcomes[0].Tags[metrics.OutcomeTag("").Key])
	require.Equal(t, "namespace-id", outcomes[0].Tags[metrics.NamespaceIDTag("").Key])
	require.Equal(t, "cluster-a", outcomes[0].Tags[metrics.SourceClusterTag("").Key])
	require.Equal(t, "cluster-b", outcomes[0].Tags[metrics.TargetClusterTag("").Key])
	require.Equal(t, nsreplication.LegacyMetricsTransport, outcomes[0].Tags[metrics.TransportTag("").Key])
	latencies := capture.Snapshot()[metrics.TaskQueueUserDataReplicationApplyEndToEndLatency.Name()]
	require.Len(t, latencies, 1)
	require.NotContains(t, latencies[0].Tags, metrics.NamespaceIDTag("").Key)
}

func TestHandleTaskQueueUserDataAppliedOutcome(t *testing.T) {
	p, task, _, _, eventLogger := newReplicationEventTestProcessor(t, false, 2)
	p.userDataReplicationEvents = dynamicconfig.GetBoolPropertyFn(true)
	controller := gomock.NewController(t)
	registry := namespace.NewMockRegistry(controller)
	matchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	p.applyOutcomeMetricsHandler = metricsHandler
	p.namespaceRegistry = registry
	p.matchingClient = matchingClient
	task.TaskType = enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA
	task.Attributes = &replicationspb.ReplicationTask_TaskQueueUserDataAttributes{
		TaskQueueUserDataAttributes: &replicationspb.TaskQueueUserDataAttributes{
			NamespaceId:   "namespace-id",
			TaskQueueName: "task-queue",
		},
	}
	ns := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: "namespace-id", Name: "payments"},
		nil,
		&persistencespb.NamespaceReplicationConfig{Clusters: []string{"cluster-a", "cluster-b"}},
		0,
	)
	registry.EXPECT().GetNamespaceByID(namespace.ID("namespace-id")).Return(ns, nil).Times(2)
	gomock.InOrder(
		matchingClient.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).
			Return(nil, serviceerror.NewUnavailable("retry")),
		matchingClient.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).
			Return(&matchingservice.ApplyTaskQueueUserDataReplicationEventResponse{}, nil),
	)

	p.handleReplicationTasks()

	outcomes := capture.Snapshot()[metrics.TaskQueueUserDataReplicationApplyOutcomes.Name()]
	require.Len(t, outcomes, 1)
	require.Equal(t, taskQueueUserDataMetricsOutcomeApplied, outcomes[0].Tags[metrics.OutcomeTag("").Key])
	require.Len(t, capture.Snapshot()[metrics.TaskQueueUserDataReplicationApplyEndToEndLatency.Name()], 1)
	require.Equal(t, []string{wideevents.TaskQueueUserDataApplyResult}, replicationEventPhases(eventLogger.records))
	apply := replicationEventDetails(t, eventLogger.records[0])
	require.Equal(t, "acknowledged", apply["outcome"])
	require.InDelta(t, 2, apply["attempt_count"], 0)
	require.Equal(t, "Unavailable", apply["first_error_code"])
}

func TestTaskQueueUserDataWideEventsForMatchingRetryAndDLQ(t *testing.T) {
	t.Parallel()

	p, task, _, queue, eventLogger := newReplicationEventTestProcessor(t, false, 2)
	p.userDataReplicationEvents = dynamicconfig.GetBoolPropertyFn(true)
	controller := gomock.NewController(t)
	registry := namespace.NewMockRegistry(controller)
	matchingClient := matchingservicemock.NewMockMatchingServiceClient(controller)
	retryPolicy := backoff.NewExponentialRetryPolicy(time.Millisecond).WithMaximumAttempts(2)
	p.namespaceRegistry = registry
	p.matchingClient = matchingclient.NewRetryableClient(matchingClient, retryPolicy, retryPolicy, common.IsServiceClientTransientError)
	task.TaskType = enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA
	task.Attributes = &replicationspb.ReplicationTask_TaskQueueUserDataAttributes{
		TaskQueueUserDataAttributes: &replicationspb.TaskQueueUserDataAttributes{
			NamespaceId:   "namespace-id",
			TaskQueueName: "queue",
		},
	}
	ns := namespace.NewGlobalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: "namespace-id", Name: "payments"},
		nil,
		&persistencespb.NamespaceReplicationConfig{Clusters: []string{"cluster-a", "cluster-b"}},
		0,
	)
	registry.EXPECT().GetNamespaceByID(namespace.ID("namespace-id")).Return(ns, nil).Times(3)
	var calls []*matchingservice.TaskQueueUserDataReplicationInfo
	gomock.InOrder(
		matchingClient.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, request *matchingservice.ApplyTaskQueueUserDataReplicationEventRequest, _ ...grpc.CallOption) (*matchingservice.ApplyTaskQueueUserDataReplicationEventResponse, error) {
				calls = append(calls, request.GetReplicationInfo())
				return nil, serviceerror.NewUnavailable("owner response lost")
			}),
		matchingClient.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, request *matchingservice.ApplyTaskQueueUserDataReplicationEventRequest, _ ...grpc.CallOption) (*matchingservice.ApplyTaskQueueUserDataReplicationEventResponse, error) {
				calls = append(calls, request.GetReplicationInfo())
				return nil, serviceerror.NewInvalidArgument("version 392 != 393")
			}),
		queue.EXPECT().PublishToDLQ(gomock.Any(), task).Return(&persistence.TimeoutError{Msg: "write outcome unknown"}),
		queue.EXPECT().PublishToDLQ(gomock.Any(), task).
			DoAndReturn(func(ctx context.Context, _ *replicationspb.ReplicationTask) error {
				persistence.RecordNamespaceReplicationDLQMessageID(ctx, 0)
				return nil
			}),
		queue.EXPECT().GetDLQAckLevel(gomock.Any()).Return(int64(3), nil),
	)

	p.handleReplicationTasks()

	require.Len(t, calls, 2)
	require.NotEmpty(t, calls[0].GetDeliveryId())
	require.Equal(t, calls[0].GetDeliveryId(), calls[1].GetDeliveryId())
	require.Equal(t, int32(1), calls[0].GetWorkerAttempt())
	require.Equal(t, int32(1), calls[1].GetWorkerAttempt())
	require.Equal(t, task.GetSourceTaskId(), p.lastProcessedMessageID)
	require.Equal(t, []string{wideevents.TaskQueueUserDataApplyResult, wideevents.TaskQueueUserDataDLQWrite}, replicationEventPhases(eventLogger.records))
	apply := replicationEventDetails(t, eventLogger.records[0])
	require.InDelta(t, 1, apply["attempt_count"], 0)
	require.NotContains(t, apply, "worker_attempt")
	require.Equal(t, "InvalidArgument", apply["error_code"])
	require.Equal(t, "non_retryable_error", apply["retry_stop_reason"])
	require.Equal(t, calls[0].GetDeliveryId(), apply["delivery_id"])
	dlq := replicationEventDetails(t, eventLogger.records[1])
	require.Equal(t, calls[0].GetDeliveryId(), dlq["delivery_id"])
	require.Equal(t, "acknowledged", dlq["outcome"])
	require.InDelta(t, 2, dlq["attempt_count"], 0)
	require.Equal(t, true, dlq["earlier_worker_dlq_attempt_unknown"])
	require.InDelta(t, 0, dlq["dlq_message_id"], 0)
	require.Equal(t, false, dlq["above_observed_dlq_ack_level"])
}

func TestHandleTaskQueueUserDataNotAdmittedOutcome(t *testing.T) {
	p, task, _, _, eventLogger := newReplicationEventTestProcessor(t, false, 1)
	p.userDataReplicationEvents = dynamicconfig.GetBoolPropertyFn(true)
	controller := gomock.NewController(t)
	registry := namespace.NewMockRegistry(controller)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	p.applyOutcomeMetricsHandler = metricsHandler
	p.namespaceRegistry = registry
	task.TaskType = enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA
	task.Attributes = &replicationspb.ReplicationTask_TaskQueueUserDataAttributes{
		TaskQueueUserDataAttributes: &replicationspb.TaskQueueUserDataAttributes{
			NamespaceId:   "namespace-id",
			TaskQueueName: "task-queue",
		},
	}
	registry.EXPECT().GetNamespaceByID(namespace.ID("namespace-id")).
		Return(nil, serviceerror.NewNamespaceNotFound("namespace-id"))

	p.handleReplicationTasks()

	require.Empty(t, eventLogger.records)
	outcomes := capture.Snapshot()[metrics.TaskQueueUserDataReplicationApplyOutcomes.Name()]
	require.Len(t, outcomes, 1)
	require.Equal(t, taskQueueUserDataMetricsOutcomeNotAdmitted, outcomes[0].Tags[metrics.OutcomeTag("").Key])
	require.Len(t, capture.Snapshot()[metrics.TaskQueueUserDataReplicationApplyEndToEndLatency.Name()], 1)
}

func TestHandleTaskQueueUserDataLocalNamespaceNotAdmitted(t *testing.T) {
	p, task, _, _, eventLogger := newReplicationEventTestProcessor(t, false, 1)
	p.userDataReplicationEvents = dynamicconfig.GetBoolPropertyFn(true)
	controller := gomock.NewController(t)
	registry := namespace.NewMockRegistry(controller)
	metricsHandler := metricstest.NewCaptureHandler()
	capture := metricsHandler.StartCapture()
	p.applyOutcomeMetricsHandler = metricsHandler
	p.namespaceRegistry = registry
	task.TaskType = enumsspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA
	task.Attributes = &replicationspb.ReplicationTask_TaskQueueUserDataAttributes{
		TaskQueueUserDataAttributes: &replicationspb.TaskQueueUserDataAttributes{
			NamespaceId:   "namespace-id",
			TaskQueueName: "task-queue",
		},
	}
	registry.EXPECT().GetNamespaceByID(namespace.ID("namespace-id")).Return(
		namespace.NewLocalNamespaceForTest(
			&persistencespb.NamespaceInfo{Id: "namespace-id", Name: "payments"},
			nil,
			"cluster-b",
		),
		nil,
	)

	p.handleReplicationTasks()

	require.Equal(t, []string{wideevents.TaskQueueUserDataApplyResult}, replicationEventPhases(eventLogger.records))
	details := replicationEventDetails(t, eventLogger.records[0])
	require.Equal(t, "skipped", details["outcome"])
	require.Equal(t, "local_namespace", details["skip_reason"])
	outcomes := capture.Snapshot()[metrics.TaskQueueUserDataReplicationApplyOutcomes.Name()]
	require.Len(t, outcomes, 1)
	require.Equal(t, taskQueueUserDataMetricsOutcomeNotAdmitted, outcomes[0].Tags[metrics.OutcomeTag("").Key])
}

func TestHandleNamespaceReplicationTaskEventsDisabled(t *testing.T) {
	p, task, executor, _, eventLogger := newReplicationEventTestProcessor(t, false, 1)
	wideEventContextSet := false
	var metricsContext nsreplication.TaskMetricsContext
	var metricsContextSet bool
	executor.EXPECT().Execute(gomock.Any(), task.GetNamespaceTaskAttributes()).DoAndReturn(
		func(ctx context.Context, _ *replicationspb.NamespaceTaskAttributes) error {
			_, wideEventContextSet = wideevents.NamespaceReplicationTaskContextFromContext(ctx)
			metricsContext, metricsContextSet = nsreplication.TaskMetricsContextFromContext(ctx)
			return nil
		},
	)

	p.handleReplicationTasks()
	require.Empty(t, eventLogger.records)
	require.False(t, wideEventContextSet)
	require.True(t, metricsContextSet)
	require.Equal(t, "cluster-a", metricsContext.SourceCluster)
	require.Equal(t, "cluster-b", metricsContext.TargetCluster)
	require.Equal(t, nsreplication.LegacyMetricsTransport, metricsContext.Transport)
	require.Equal(t, task.GetVisibilityTime(), metricsContext.VisibilityTime)
}

func TestCustomNamespaceReplicationTaskUsesEventDataProvider(t *testing.T) {
	task := &replicationspb.ReplicationTask{
		TaskType: enumsspb.ReplicationTaskType(1002),
		Data:     &commonpb.DataBlob{Data: []byte("custom-task")},
	}
	p := &replicationMessageProcessor{
		emitNamespaceLifecycleEvents: dynamicconfig.GetBoolPropertyFn(true),
		eventDataProvider:            customNamespaceReplicationTaskEventDataProvider{},
	}

	eventData, ok := p.namespaceReplicationEventData(task)
	require.True(t, ok)
	require.Equal(t, int32(1002), eventData.TaskType)
	require.Equal(t, "custom_namespace_config", eventData.TaskKind)
	require.Equal(t, "custom-namespace-id", eventData.NamespaceID)
	require.Equal(t, "update_config", eventData.Operation)
	require.Equal(t, []byte("custom-task"), eventData.TaskFingerprintData)
}

func newReplicationEventTestProcessor(
	t *testing.T,
	enabled bool,
	maximumAttempts int,
) (*replicationMessageProcessor, *replicationspb.ReplicationTask, *nsreplication.MockTaskExecutor, *persistence.MockNamespaceReplicationQueue, *replicationEventCaptureLogger) {
	t.Helper()
	controller := gomock.NewController(t)
	executor := nsreplication.NewMockTaskExecutor(controller)
	queue := persistence.NewMockNamespaceReplicationQueue(controller)
	remotePeer := adminservicemock.NewMockAdminServiceClient(controller)
	serviceResolver := membership.NewMockServiceResolver(controller)
	hostInfo := membership.NewHostInfoFromAddress("worker")
	eventLogger := &replicationEventCaptureLogger{}
	task := namespaceReplicationTaskForProcessorTest()
	policy := backoff.NewExponentialRetryPolicy(time.Millisecond).WithMaximumAttempts(maximumAttempts)
	serviceResolver.EXPECT().Lookup("cluster-a").Return(hostInfo, nil)
	remotePeer.EXPECT().GetNamespaceReplicationMessages(gomock.Any(), gomock.Any()).Return(
		&adminservice.GetNamespaceReplicationMessagesResponse{
			Messages: &replicationspb.ReplicationMessages{
				ReplicationTasks:       []*replicationspb.ReplicationTask{task},
				LastRetrievedMessageId: task.GetSourceTaskId(),
			},
		},
		nil,
	)
	p := &replicationMessageProcessor{
		hostInfo:                     hostInfo,
		serviceResolver:              serviceResolver,
		currentCluster:               "cluster-b",
		sourceCluster:                "cluster-a",
		logger:                       log.NewNoopLogger(),
		eventLogger:                  eventLogger,
		emitNamespaceLifecycleEvents: dynamicconfig.GetBoolPropertyFn(enabled),
		eventDataProvider:            wideevents.NewDefaultNamespaceReplicationTaskEventDataProvider(),
		remotePeer:                   remotePeer,
		namespaceTaskExecutor:        executor,
		metricsHandler:               metrics.NoopMetricsHandler,
		applyOutcomeMetricsHandler:   metrics.NoopMetricsHandler,
		retryPolicyForTask:           func(*replicationspb.ReplicationTask) backoff.RetryPolicy { return policy },
		lastProcessedMessageID:       -1,
		lastRetrievedMessageID:       -1,
		namespaceReplicationQueue:    queue,
	}
	return p, task, executor, queue, eventLogger
}

func namespaceReplicationTaskForProcessorTest() *replicationspb.ReplicationTask {
	return &replicationspb.ReplicationTask{
		TaskType:       enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK,
		SourceTaskId:   42,
		VisibilityTime: timestamppb.New(time.Now().Add(-time.Minute)),
		Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{
			NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{
				NamespaceOperation: enumsspb.NAMESPACE_OPERATION_UPDATE,
				Id:                 "namespace-id",
				Info:               &namespacepb.NamespaceInfo{Name: "payments"},
				Config:             &namespacepb.NamespaceConfig{},
			},
		},
	}
}

func replicationEventPhases(records []otellog.Record) []string {
	phases := make([]string, 0, len(records))
	for _, record := range records {
		phases = append(phases, replicationEventValues(record)["phase"].AsString())
	}
	return phases
}

func replicationEventValues(record otellog.Record) map[string]attribute.Value {
	values := make(map[string]attribute.Value)
	record.WalkAttributes(func(kv attribute.KeyValue) bool {
		values[string(kv.Key)] = kv.Value
		return true
	})
	return values
}

func replicationEventDetails(t *testing.T, record otellog.Record) map[string]any {
	t.Helper()
	var details map[string]any
	require.NoError(t, json.Unmarshal([]byte(replicationEventValues(record)["details"].AsString()), &details))
	return details
}
