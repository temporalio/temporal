package frontend

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	otellog "go.opentelemetry.io/otel/log"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	wciiface "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	batchspb "go.temporal.io/server/api/batch/v1"
	clusterspb "go.temporal.io/server/api/cluster/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	healthspb "go.temporal.io/server/api/health/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/chasm"
	chasmscheduler "go.temporal.io/server/chasm/lib/scheduler"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/chasm/lib/workflow"
	serverClient "go.temporal.io/server/client"
	"go.temporal.io/server/client/admin"
	"go.temporal.io/server/client/history"
	"go.temporal.io/server/client/operator"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/channel"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/convert"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/searchattribute"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tqid"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/worker/batcher"
	"go.temporal.io/server/service/worker/dlq"
	"go.temporal.io/server/service/worker/dummy"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/grpc/health"
	grpchealthspb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	getNamespaceReplicationMessageBatchSize = 100
	defaultLastMessageID                    = -1
	listClustersPageSize                    = 100
)

type (
	// AdminHandler - gRPC handler interface for adminservice
	AdminHandler struct {
		adminservice.UnimplementedAdminServiceServer

		status int32

		logger                     log.Logger
		eventLogger                otellog.Logger
		numberOfHistoryShards      int32
		config                     *Config
		namespaceDLQHandler        nsreplication.DLQMessageHandler
		namespaceMutationExecutor  nsreplication.MutationTaskExecutor
		deliveryPolicy             nsreplication.DeliveryPolicy
		eventSerializer            serialization.Serializer
		visibilityMgr              manager.AdminVisibilityManager
		persistenceExecutionName   string
		namespaceReplicationQueue  persistence.NamespaceReplicationQueue
		taskManager                persistence.TaskManager
		fairTaskManager            persistence.FairTaskManager
		clusterMetadataManager     persistence.ClusterMetadataManager
		persistenceMetadataManager persistence.MetadataManager
		clientFactory              serverClient.Factory
		historyClient              historyservice.HistoryServiceClient
		sdkClientFactory           sdk.ClientFactory
		membershipMonitor          membership.Monitor
		hostInfoProvider           membership.HostInfoProvider
		namespaceRegistry          namespace.Registry
		saMapperProvider           searchattribute.MapperProvider
		saValidator                *searchattribute.Validator
		clusterMetadata            cluster.Metadata
		healthServer               *health.Server
		historyHealthChecker       HealthChecker
		chasmRegistry              *chasm.Registry
		repairPolicy               nsreplication.RepairPolicy
		schedulerClient            schedulerpb.SchedulerServiceClient
		metricsHandler             metrics.Handler
		namespaceHandler           *namespaceHandler
		wciClient                  workercontrollerpb.WorkerControllerInstanceServiceClient

		// DEPRECATED: only history service on server side is supposed to
		// use the following components.
		taskCategoryRegistry tasks.TaskCategoryRegistry
		matchingClient       matchingservice.MatchingServiceClient
	}

	NewAdminHandlerArgs struct {
		PersistenceConfig                   *config.Persistence
		Config                              *Config
		NamespaceReplicationQueue           persistence.NamespaceReplicationQueue
		ReplicatorNamespaceReplicationQueue persistence.NamespaceReplicationQueue
		visibilityMgr                       manager.AdminVisibilityManager
		Logger                              log.Logger
		EventLogger                         otellog.Logger
		TaskManager                         persistence.TaskManager
		FairTaskManager                     persistence.FairTaskManager
		PersistenceExecutionManager         persistence.ExecutionManager
		ClusterMetadataManager              persistence.ClusterMetadataManager
		PersistenceMetadataManager          persistence.MetadataManager
		ClientFactory                       serverClient.Factory
		HistoryClient                       historyservice.HistoryServiceClient
		sdkClientFactory                    sdk.ClientFactory
		MembershipMonitor                   membership.Monitor
		HostInfoProvider                    membership.HostInfoProvider
		NamespaceRegistry                   namespace.Registry
		SaMapperProvider                    searchattribute.MapperProvider
		saValidator                         *searchattribute.Validator
		ClusterMetadata                     cluster.Metadata
		HealthServer                        *health.Server
		EventSerializer                     serialization.Serializer
		TimeSource                          clock.TimeSource
		ChasmRegistry                       *chasm.Registry
		NamespaceDataMerger                 nsreplication.NamespaceDataMerger
		RepairPolicy                        nsreplication.RepairPolicy
		SchedulerClient                     schedulerpb.SchedulerServiceClient
		MetricsHandler                      metrics.Handler
		WCIClient                           workercontrollerpb.WorkerControllerInstanceServiceClient

		// DEPRECATED: only history service on server side is supposed to
		// use the following components.
		CategoryRegistry tasks.TaskCategoryRegistry
		matchingClient   matchingservice.MatchingServiceClient

		// DeliveryPolicy validates CHASM deliveries and selects which membership
		// decision governs removal and admission.
		DeliveryPolicy nsreplication.DeliveryPolicy
	}
)

var _ adminservice.AdminServiceServer = (*AdminHandler)(nil)

// NewAdminHandler creates a gRPC handler for the adminservice
func NewAdminHandler(
	args NewAdminHandlerArgs,
	namespaceDLQHandler nsreplication.DLQMessageHandler,
	namespaceMutationExecutor nsreplication.MutationTaskExecutor,
	namespaceHandler *namespaceHandler,
) *AdminHandler {
	historyHealthChecker := NewHealthChecker(
		primitives.HistoryService,
		args.MembershipMonitor,
		args.Config.HistoryHostErrorPercentage,
		func(ctx context.Context, hostAddress string) (*historyservice.DeepHealthCheckResponse, error) {
			return args.HistoryClient.DeepHealthCheck(ctx, &historyservice.DeepHealthCheckRequest{HostAddress: hostAddress})
		},
		args.Logger,
	)

	return &AdminHandler{
		logger:                     args.Logger,
		eventLogger:                args.EventLogger,
		status:                     common.DaemonStatusInitialized,
		numberOfHistoryShards:      args.PersistenceConfig.NumHistoryShards,
		namespaceHandler:           namespaceHandler,
		config:                     args.Config,
		namespaceDLQHandler:        namespaceDLQHandler,
		namespaceMutationExecutor:  namespaceMutationExecutor,
		deliveryPolicy:             args.DeliveryPolicy,
		eventSerializer:            args.EventSerializer,
		visibilityMgr:              args.visibilityMgr,
		persistenceExecutionName:   args.PersistenceExecutionManager.GetName(),
		namespaceReplicationQueue:  args.NamespaceReplicationQueue,
		taskManager:                args.TaskManager,
		fairTaskManager:            args.FairTaskManager,
		clusterMetadataManager:     args.ClusterMetadataManager,
		persistenceMetadataManager: args.PersistenceMetadataManager,
		clientFactory:              args.ClientFactory,
		historyClient:              args.HistoryClient,
		sdkClientFactory:           args.sdkClientFactory,
		membershipMonitor:          args.MembershipMonitor,
		hostInfoProvider:           args.HostInfoProvider,
		namespaceRegistry:          args.NamespaceRegistry,
		saMapperProvider:           args.SaMapperProvider,
		saValidator:                args.saValidator,
		clusterMetadata:            args.ClusterMetadata,
		healthServer:               args.HealthServer,
		historyHealthChecker:       historyHealthChecker,
		taskCategoryRegistry:       args.CategoryRegistry,
		matchingClient:             args.matchingClient,
		chasmRegistry:              args.ChasmRegistry,
		repairPolicy:               args.RepairPolicy,
		schedulerClient:            args.SchedulerClient,
		metricsHandler:             args.MetricsHandler,
		wciClient:                  args.WCIClient,
	}
}

// Start starts the handler
func (adh *AdminHandler) Start() {
	if atomic.CompareAndSwapInt32(
		&adh.status,
		common.DaemonStatusInitialized,
		common.DaemonStatusStarted,
	) {
		adh.healthServer.SetServingStatus(AdminServiceName, grpchealthspb.HealthCheckResponse_SERVING)
	}
}

// Stop stops the handler
func (adh *AdminHandler) Stop() {
	if atomic.CompareAndSwapInt32(
		&adh.status,
		common.DaemonStatusStarted,
		common.DaemonStatusStopped,
	) {
		adh.healthServer.SetServingStatus(AdminServiceName, grpchealthspb.HealthCheckResponse_NOT_SERVING)
	}
}

func (adh *AdminHandler) DeepHealthCheck(
	ctx context.Context,
	_ *adminservice.DeepHealthCheckRequest,
) (_ *adminservice.DeepHealthCheckResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	result, err := adh.historyHealthChecker.Check(ctx)
	if err != nil {
		return nil, err
	}

	var services []*healthspb.ServiceHealthDetail
	if result.ServiceDetail != nil {
		services = append(services, result.ServiceDetail)
	}

	return &adminservice.DeepHealthCheckResponse{
		State:           result.State,
		Services:        services,
		UnenforcedState: result.ServiceDetail.GetUnenforcedState(),
	}, nil
}

// AddSearchAttributes add search attribute to the cluster.
func (adh *AdminHandler) AddSearchAttributes(
	ctx context.Context,
	request *adminservice.AddSearchAttributesRequest,
) (_ *adminservice.AddSearchAttributesResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	operatorClient, err := adh.clientFactory.NewLocalOperatorClientWithTimeout(operator.DefaultTimeout)
	if err != nil {
		return nil, serviceerror.NewUnavailablef(errUnableToCreateOperatorClientMessage, err)
	}

	_, err = operatorClient.AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		SearchAttributes: request.GetSearchAttributes(),
		Namespace:        request.GetNamespace(),
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.AddSearchAttributesResponse{}, nil
}

// RemoveSearchAttributes remove search attribute from the cluster.
func (adh *AdminHandler) RemoveSearchAttributes(
	ctx context.Context,
	request *adminservice.RemoveSearchAttributesRequest,
) (_ *adminservice.RemoveSearchAttributesResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	operatorClient, err := adh.clientFactory.NewLocalOperatorClientWithTimeout(operator.DefaultTimeout)
	if err != nil {
		return nil, serviceerror.NewUnavailablef(errUnableToCreateOperatorClientMessage, err)
	}

	_, err = operatorClient.RemoveSearchAttributes(ctx, &operatorservice.RemoveSearchAttributesRequest{
		SearchAttributes: request.GetSearchAttributes(),
		Namespace:        request.GetNamespace(),
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.RemoveSearchAttributesResponse{}, nil
}

func (adh *AdminHandler) GetSearchAttributes(
	ctx context.Context,
	request *adminservice.GetSearchAttributesRequest,
) (_ *adminservice.GetSearchAttributesResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	operatorClient, err := adh.clientFactory.NewLocalOperatorClientWithTimeout(operator.DefaultTimeout)
	if err != nil {
		return nil, serviceerror.NewUnavailablef(errUnableToCreateOperatorClientMessage, err)
	}

	resp, err := operatorClient.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{
		Namespace: request.GetNamespace(),
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.GetSearchAttributesResponse{
		CustomAttributes: resp.GetCustomAttributes(),
		SystemAttributes: resp.GetSystemAttributes(),
		Mapping:          resp.GetStorageSchema(),
	}, nil
}

func (adh *AdminHandler) RebuildMutableState(
	ctx context.Context,
	request *adminservice.RebuildMutableStateRequest,
) (_ *adminservice.RebuildMutableStateResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	if err := validateExecution(request.Execution); err != nil {
		return nil, err
	}

	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	if _, err := adh.historyClient.RebuildMutableState(ctx, &historyservice.RebuildMutableStateRequest{
		NamespaceId: namespaceID.String(),
		Execution:   request.Execution,
	}); err != nil {
		return nil, err
	}
	return &adminservice.RebuildMutableStateResponse{}, nil
}

func (adh *AdminHandler) ImportWorkflowExecution(
	ctx context.Context,
	request *adminservice.ImportWorkflowExecutionRequest,
) (_ *adminservice.ImportWorkflowExecutionResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	if err := validateExecution(request.Execution); err != nil {
		return nil, err
	}

	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	unaliasedBatches, err := adh.unaliasAndValidateSearchAttributes(request.HistoryBatches, namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}
	resp, err := adh.historyClient.ImportWorkflowExecution(ctx, &historyservice.ImportWorkflowExecutionRequest{
		NamespaceId:    namespaceID.String(),
		Execution:      request.Execution,
		HistoryBatches: unaliasedBatches,
		VersionHistory: request.VersionHistory,
		Token:          request.Token,
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.ImportWorkflowExecutionResponse{
		Token: resp.Token,
	}, nil
}

func (adh *AdminHandler) unaliasAndValidateSearchAttributes(historyBatches []*commonpb.DataBlob, nsName namespace.Name) ([]*commonpb.DataBlob, error) {
	var unaliasedBatches []*commonpb.DataBlob
	for _, historyBatch := range historyBatches {
		events, err := adh.eventSerializer.DeserializeEvents(historyBatch)
		if err != nil {
			return nil, serviceerror.NewInvalidArgument(err.Error())
		}
		hasSas := false
		for _, event := range events {
			sas, _ := searchattribute.GetFromEvent(event)
			if sas == nil {
				continue
			}
			hasSas = true

			unaliasedSas, err := searchattribute.UnaliasFields(adh.saMapperProvider, sas, nsName.String())
			if err != nil {
				if _, ok := errors.AsType[*serviceerror.InvalidArgument](err); !ok {
					return nil, err
				}
				// Mapper returns InvalidArgument if alias is not found. It means that history has field names, not aliases.
				// Ignore the error and proceed with the original search attributes.
				unaliasedSas = sas
			}
			// Now validate that search attributes are valid.
			err = adh.saValidator.Validate(unaliasedSas, nsName.String())
			if err != nil {
				return nil, err
			}

			_ = searchattribute.SetToEvent(event, unaliasedSas)
		}
		// If blob doesn't have search attributes, it can be used as is w/o serialization.
		if !hasSas {
			unaliasedBatches = append(unaliasedBatches, historyBatch)
			continue
		}

		unaliasedBatch, err := adh.eventSerializer.SerializeEvents(events)
		if err != nil {
			return nil, serviceerror.NewInvalidArgument(err.Error())
		}
		unaliasedBatches = append(unaliasedBatches, unaliasedBatch)
	}
	return unaliasedBatches, nil
}

// DescribeMutableState returns information about the specified workflow execution.
func (adh *AdminHandler) DescribeMutableState(ctx context.Context, request *adminservice.DescribeMutableStateRequest) (_ *adminservice.DescribeMutableStateResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	if err := validateExecution(request.Execution); err != nil {
		return nil, err
	}

	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	archetypeID, err := adh.validateAndResolveArchetypeID(request.GetArchetype(), request.GetArchetypeId())
	if err != nil {
		return nil, err
	}

	shardID := common.WorkflowIDToHistoryShard(namespaceID.String(), request.Execution.WorkflowId, adh.numberOfHistoryShards)
	shardIDStr := convert.Int32ToString(shardID)

	resolver, err := adh.membershipMonitor.GetResolver(primitives.HistoryService)
	if err != nil {
		return nil, err
	}
	historyHost, err := resolver.Lookup(shardIDStr)
	if err != nil {
		return nil, err
	}

	historyAddr := historyHost.GetAddress()

	historyResponse, err := adh.historyClient.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{
		NamespaceId:     namespaceID.String(),
		Execution:       request.Execution,
		SkipForceReload: request.GetSkipForceReload(),
		ArchetypeId:     archetypeID,
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.DescribeMutableStateResponse{
		ShardId:              shardIDStr,
		HistoryAddr:          historyAddr,
		DatabaseMutableState: historyResponse.GetDatabaseMutableState(),
		CacheMutableState:    historyResponse.GetCacheMutableState(),
		CurrentStorageUsage:  historyResponse.GetCurrentStorageUsage(),
	}, nil
}

// RemoveTask returns information about the internal states of a history host
func (adh *AdminHandler) RemoveTask(ctx context.Context, request *adminservice.RemoveTaskRequest) (_ *adminservice.RemoveTaskResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}
	_, err := adh.historyClient.RemoveTask(ctx, &historyservice.RemoveTaskRequest{
		ShardId:        request.GetShardId(),
		Category:       request.GetCategory(),
		TaskId:         request.GetTaskId(),
		VisibilityTime: request.GetVisibilityTime(),
	})
	return &adminservice.RemoveTaskResponse{}, err
}

// GetShard returns information about the internal states of a shard
func (adh *AdminHandler) GetShard(ctx context.Context, request *adminservice.GetShardRequest) (_ *adminservice.GetShardResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)
	if request == nil {
		return nil, errRequestNotSet
	}
	resp, err := adh.historyClient.GetShard(ctx, &historyservice.GetShardRequest{ShardId: request.GetShardId()})
	if err != nil {
		return nil, err
	}
	return &adminservice.GetShardResponse{ShardInfo: resp.ShardInfo}, nil
}

// CloseShard returns information about the internal states of a history host
func (adh *AdminHandler) CloseShard(ctx context.Context, request *adminservice.CloseShardRequest) (_ *adminservice.CloseShardResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}
	_, err := adh.historyClient.CloseShard(ctx, &historyservice.CloseShardRequest{ShardId: request.GetShardId()})
	return &adminservice.CloseShardResponse{}, err
}

func (adh *AdminHandler) ListHistoryTasks(
	ctx context.Context,
	request *adminservice.ListHistoryTasksRequest,
) (_ *adminservice.ListHistoryTasksResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	if request.GetTaskRange() == nil {
		return nil, errTaskRangeNotSet
	}

	if !adh.config.AdminEnableListHistoryTasks() {
		return nil, errListHistoryTasksNotAllowed
	}

	resp, err := adh.historyClient.ListTasks(
		ctx, &historyservice.ListTasksRequest{
			Request: request,
		},
	)
	if err != nil {
		return nil, err
	}
	return resp.Response, nil
}

// DescribeHistoryHost returns information about the internal states of a history host
func (adh *AdminHandler) DescribeHistoryHost(ctx context.Context, request *adminservice.DescribeHistoryHostRequest) (_ *adminservice.DescribeHistoryHostResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	flagsCount := 0
	if request.ShardId != 0 {
		flagsCount++
	}
	if len(request.Namespace) != 0 && request.WorkflowExecution != nil {
		flagsCount++
	}
	if len(request.GetHostAddress()) > 0 {
		flagsCount++
	}
	if flagsCount != 1 {
		return nil, serviceerror.NewInvalidArgument("must provide one and only one: shard id or namespace & workflow id or host address")
	}

	var err error
	var namespaceID namespace.ID
	if request.WorkflowExecution != nil {
		namespaceID, err = adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.Namespace))
		if err != nil {
			return nil, err
		}

		if err := validateExecution(request.WorkflowExecution); err != nil {
			return nil, err
		}
	}

	resp, err := adh.historyClient.DescribeHistoryHost(ctx, &historyservice.DescribeHistoryHostRequest{
		HostAddress:       request.GetHostAddress(),
		ShardId:           request.GetShardId(),
		NamespaceId:       namespaceID.String(),
		WorkflowExecution: request.GetWorkflowExecution(),
	})

	if resp == nil {
		return nil, err
	}

	return &adminservice.DescribeHistoryHostResponse{
		ShardsNumber:   resp.GetShardsNumber(),
		ShardIds:       resp.GetShardIds(),
		NamespaceCache: resp.GetNamespaceCache(),
		Address:        resp.GetAddress(),
	}, err
}

func (adh *AdminHandler) GetWorkflowExecutionRawHistory(
	ctx context.Context,
	request *adminservice.GetWorkflowExecutionRawHistoryRequest,
) (_ *adminservice.GetWorkflowExecutionRawHistoryResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)
	response, err := adh.historyClient.GetWorkflowExecutionRawHistory(ctx,
		&historyservice.GetWorkflowExecutionRawHistoryRequest{
			NamespaceId: request.NamespaceId,
			Request:     request,
		})
	if err != nil {
		return nil, err
	}
	return response.Response, nil
}

// GetWorkflowExecutionRawHistoryV2 - retrieves the history of workflow execution
func (adh *AdminHandler) GetWorkflowExecutionRawHistoryV2(ctx context.Context, request *adminservice.GetWorkflowExecutionRawHistoryV2Request) (_ *adminservice.GetWorkflowExecutionRawHistoryV2Response, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if err := adh.validateGetWorkflowExecutionRawHistoryV2Request(
		request,
	); err != nil {
		return nil, err
	}

	response, err := adh.historyClient.GetWorkflowExecutionRawHistoryV2(ctx,
		&historyservice.GetWorkflowExecutionRawHistoryV2Request{
			NamespaceId: request.NamespaceId,
			Request:     request,
		})
	if err != nil {
		return nil, err
	}
	return response.Response, nil
}

func (adh *AdminHandler) validateGetWorkflowExecutionRawHistoryV2Request(
	request *adminservice.GetWorkflowExecutionRawHistoryV2Request,
) error {
	execution := request.Execution
	if execution.GetWorkflowId() == "" {
		return workflow.ErrWorkflowIDNotSet
	}
	// TODO currently, this API is only going to be used by re-send history events
	// to remote cluster if kafka is lossy again, in the future, this API can be used
	// by CLI and client, then empty runID (meaning the current workflow) should be allowed
	if execution.GetRunId() == "" || uuid.Validate(execution.GetRunId()) != nil {
		return errInvalidRunID
	}

	pageSize := int(request.GetMaximumPageSize())
	if pageSize <= 0 {
		return errInvalidPageSize
	}

	if request.GetStartEventId() == common.EmptyEventID &&
		request.GetStartEventVersion() == common.EmptyVersion &&
		request.GetEndEventId() == common.EmptyEventID &&
		request.GetEndEventVersion() == common.EmptyVersion {
		return errInvalidEventQueryRange
	}

	return nil
}

// DescribeCluster return information about a temporal cluster
func (adh *AdminHandler) DescribeCluster(
	ctx context.Context,
	request *adminservice.DescribeClusterRequest,
) (_ *adminservice.DescribeClusterResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	membershipInfo := &clusterspb.MembershipInfo{}
	if monitor := adh.membershipMonitor; monitor != nil {
		membershipInfo.CurrentHost = &clusterspb.HostInfo{
			Identity: adh.hostInfoProvider.HostInfo().Identity(),
		}

		members, err := monitor.GetReachableMembers()
		if err != nil {
			return nil, err
		}

		membershipInfo.ReachableMembers = members

		var rings []*clusterspb.RingInfo
		for _, role := range []primitives.ServiceName{
			primitives.FrontendService,
			primitives.InternalFrontendService,
			primitives.HistoryService,
			primitives.MatchingService,
			primitives.WorkerService,
		} {
			resolver, err := monitor.GetResolver(role)
			if err != nil {
				if role == primitives.InternalFrontendService {
					continue // this one is optional
				}
				return nil, err
			}

			var servers []*clusterspb.HostInfo
			for _, server := range resolver.Members() {
				servers = append(servers, &clusterspb.HostInfo{
					Identity: server.Identity(),
				})
			}

			rings = append(rings, &clusterspb.RingInfo{
				Role:        string(role),
				MemberCount: int32(resolver.MemberCount()),
				Members:     servers,
			})
		}
		membershipInfo.Rings = rings
	}

	if len(request.ClusterName) == 0 {
		request.ClusterName = adh.clusterMetadata.GetCurrentClusterName()
	}
	metadata, err := adh.clusterMetadataManager.GetClusterMetadata(
		ctx,
		&persistence.GetClusterMetadataRequest{ClusterName: request.GetClusterName()},
	)
	if err != nil {
		return nil, err
	}

	return &adminservice.DescribeClusterResponse{
		SupportedClients:         headers.SupportedClients,
		ServerVersion:            headers.ServerVersion,
		MembershipInfo:           membershipInfo,
		ClusterId:                metadata.GetClusterId(),
		ClusterName:              metadata.GetClusterName(),
		HistoryShardCount:        metadata.GetHistoryShardCount(),
		PersistenceStore:         adh.persistenceExecutionName,
		VisibilityStore:          strings.Join(adh.visibilityMgr.GetStoreNames(), ","),
		VersionInfo:              metadata.GetVersionInfo(),
		FailoverVersionIncrement: metadata.GetFailoverVersionIncrement(),
		InitialFailoverVersion:   metadata.GetInitialFailoverVersion(),
		IsGlobalNamespaceEnabled: metadata.GetIsGlobalNamespaceEnabled(),
		Tags:                     metadata.GetTags(),
		HttpAddress:              metadata.GetHttpAddress(),
	}, nil
}

// ListClusters return information about temporal clusters
// TODO: Remove this API after migrate tctl to use operator handler
func (adh *AdminHandler) ListClusters(
	ctx context.Context,
	request *adminservice.ListClustersRequest,
) (_ *adminservice.ListClustersResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)
	if request == nil {
		return nil, errRequestNotSet
	}
	if request.GetPageSize() <= 0 {
		request.PageSize = listClustersPageSize
	}

	resp, err := adh.clusterMetadataManager.ListClusterMetadata(ctx, &persistence.ListClusterMetadataRequest{
		PageSize:      int(request.GetPageSize()),
		NextPageToken: request.GetNextPageToken(),
	})
	if err != nil {
		return nil, err
	}

	var clusterMetadataList []*persistencespb.ClusterMetadata
	for _, clusterResp := range resp.ClusterMetadata {
		clusterMetadataList = append(clusterMetadataList, clusterResp.ClusterMetadata)
	}
	return &adminservice.ListClustersResponse{
		Clusters:      clusterMetadataList,
		NextPageToken: resp.NextPageToken,
	}, nil
}

// ListClusterMembers
// TODO: Remove this API after migrate tctl to use operator handler
func (adh *AdminHandler) ListClusterMembers(
	ctx context.Context,
	request *adminservice.ListClusterMembersRequest,
) (_ *adminservice.ListClusterMembersResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	metadataMgr := adh.clusterMetadataManager

	heartbitRef := request.GetLastHeartbeatWithin()
	var heartbit time.Duration
	if heartbitRef != nil {
		heartbit = heartbitRef.AsDuration()
	}
	startedTimeRef := request.GetSessionStartedAfterTime()
	var startedTime time.Time
	if startedTimeRef != nil {
		startedTime = startedTimeRef.AsTime()
	}
	var hostIDEqualBytes []byte
	if request.GetHostId() != "" {
		hostIDEqual, err := uuid.Parse(request.GetHostId())
		if err != nil {
			return nil, serviceerror.NewInvalidArgumentf("host ID %q is not a valid UUID: %v", request.GetHostId(), err)
		}
		hostIDEqualBytes, err = hostIDEqual.MarshalBinary()
		if err != nil {
			return nil, serviceerror.NewInternalf("unable to marshal host ID %q to bytes: %v", request.GetHostId(), err)
		}
	}

	resp, err := metadataMgr.GetClusterMembers(ctx, &persistence.GetClusterMembersRequest{
		LastHeartbeatWithin: heartbit,
		RPCAddressEquals:    net.ParseIP(request.GetRpcAddress()),
		HostIDEquals:        hostIDEqualBytes,
		RoleEquals:          persistence.ServiceType(request.GetRole()),
		SessionStartedAfter: startedTime,
		PageSize:            int(request.GetPageSize()),
		NextPageToken:       request.GetNextPageToken(),
	})
	if err != nil {
		return nil, err
	}

	var activeMembers []*clusterspb.ClusterMember
	for _, member := range resp.ActiveMembers {
		u, err := uuid.FromBytes(member.HostID)
		if err != nil {
			return nil, serviceerror.NewInternalf("unable to parse host ID bytes to UUID: %v", err)
		}
		activeMembers = append(activeMembers, &clusterspb.ClusterMember{
			Role:             enumsspb.ClusterMemberRole(member.Role),
			HostId:           u.String(),
			RpcAddress:       member.RPCAddress.String(),
			RpcPort:          int32(member.RPCPort),
			SessionStartTime: timestamppb.New(member.SessionStart),
			LastHeartbitTime: timestamppb.New(member.LastHeartbeat),
			RecordExpiryTime: timestamppb.New(member.RecordExpiry),
		})
	}

	return &adminservice.ListClusterMembersResponse{
		ActiveMembers: activeMembers,
		NextPageToken: resp.NextPageToken,
	}, nil
}

// AddOrUpdateRemoteCluster
// TODO: Remove this API after migrate tctl to use operator handler
func (adh *AdminHandler) AddOrUpdateRemoteCluster(
	ctx context.Context,
	request *adminservice.AddOrUpdateRemoteClusterRequest,
) (_ *adminservice.AddOrUpdateRemoteClusterResponse, retError error) {
	var (
		lifecycleEvent     *remoteClusterLifecycleEvent
		remoteResponse     *adminservice.DescribeClusterResponse
		persistedBefore    *persistence.GetClusterMetadataResponse
		persistenceRequest *persistence.SaveClusterMetadataRequest
	)
	// Bracket deferred emission with panic capture: the inner capture converts handler panics
	// into retError for the event, while the outer capture recovers panics from emission itself.
	defer log.CapturePanic(adh.logger, &retError)
	defer func() {
		lifecycleEvent.emitUpsertFailure(retError, remoteResponse, persistedBefore, persistenceRequest)
	}()
	defer log.CapturePanic(adh.logger, &retError)
	lifecycleEvent = newRemoteClusterUpsertLifecycleEvent(
		ctx,
		adh.eventLogger,
		adh.clusterMetadata,
		adh.config,
		remoteClusterAPIAdmin,
		remoteClusterUpsertRequestFields{
			FrontendAddress:               request.GetFrontendAddress(),
			FrontendHTTPAddress:           request.GetFrontendHttpAddress(), //nolint:staticcheck // Audit the deprecated API request as received.
			EnableRemoteClusterConnection: request.GetEnableRemoteClusterConnection(),
			EnableReplication:             request.GetEnableReplication(),
		},
	)

	adminClient := adh.clientFactory.NewRemoteAdminClientWithTimeout(
		request.GetFrontendAddress(),
		admin.DefaultTimeout,
		admin.DefaultLargeTimeout,
	)

	// Fetch cluster metadata from remote cluster
	resp, err := adminClient.DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
	remoteResponse = resp
	if err != nil {
		return nil, err
	}

	err = adh.validateRemoteClusterMetadata(resp)
	if err != nil {
		return nil, err
	}
	// Validate the same invariants the in-memory cluster metadata enforces,
	// against the values we are about to persist. Without this, a bad row
	// would crash the metadata refresher on every host on the next tick.
	if err := cluster.ValidateClusterInformation(
		resp.GetClusterName(),
		cluster.ClusterInformation{
			Enabled:                request.GetEnableRemoteClusterConnection(),
			InitialFailoverVersion: resp.GetInitialFailoverVersion(),
			RPCAddress:             request.GetFrontendAddress(),
		},
		adh.clusterMetadata.GetFailoverVersionIncrement(),
	); err != nil {
		return nil, serviceerror.NewInvalidArgumentf("invalid remote cluster metadata: %v", err)
	}

	var updateRequestVersion int64 = 0
	clusterMetadataMrg := adh.clusterMetadataManager
	clusterData, err := clusterMetadataMrg.GetClusterMetadata(
		ctx,
		&persistence.GetClusterMetadataRequest{ClusterName: resp.GetClusterName()},
	)
	switch err.(type) {
	case nil:
		persistedBefore = clusterData
		updateRequestVersion = clusterData.Version
	case *serviceerror.NotFound:
		updateRequestVersion = 0
	default:
		return nil, err
	}
	saveRequest := &persistence.SaveClusterMetadataRequest{
		ClusterMetadata: &persistencespb.ClusterMetadata{
			ClusterName:              resp.GetClusterName(),
			HistoryShardCount:        resp.GetHistoryShardCount(),
			ClusterId:                resp.GetClusterId(),
			ClusterAddress:           request.GetFrontendAddress(),
			HttpAddress:              resp.GetHttpAddress(),
			FailoverVersionIncrement: resp.GetFailoverVersionIncrement(),
			InitialFailoverVersion:   resp.GetInitialFailoverVersion(),
			IsGlobalNamespaceEnabled: resp.GetIsGlobalNamespaceEnabled(),
			IsConnectionEnabled:      request.GetEnableRemoteClusterConnection(),
			IsReplicationEnabled:     request.GetEnableReplication(),
			Tags:                     resp.GetTags(),
		},
		Version: updateRequestVersion,
	}
	persistenceRequest = saveRequest
	applied, err := clusterMetadataMrg.SaveClusterMetadata(ctx, saveRequest)
	if err != nil {
		return nil, err
	}
	if !applied {
		return nil, serviceerror.NewInvalidArgument(
			"Cannot update remote cluster due to update immutable fields")
	}
	lifecycleEvent.emitUpsertSuccess(persistedBefore, persistenceRequest)
	return &adminservice.AddOrUpdateRemoteClusterResponse{}, nil
}

// RemoveRemoteCluster
// TODO: Remove this API after migrate tctl to use operator handler
func (adh *AdminHandler) RemoveRemoteCluster(
	ctx context.Context,
	request *adminservice.RemoveRemoteClusterRequest,
) (_ *adminservice.RemoveRemoteClusterResponse, retError error) {
	var (
		lifecycleEvent     *remoteClusterLifecycleEvent
		cachedBefore       cachedRemoteClusterLookup
		persistenceRequest *persistence.DeleteClusterMetadataRequest
	)
	// Bracket deferred emission with panic capture: the inner capture converts handler panics
	// into retError for the event, while the outer capture recovers panics from emission itself.
	defer log.CapturePanic(adh.logger, &retError)
	defer func() {
		lifecycleEvent.emitRemoveFailure(retError, cachedBefore, persistenceRequest)
	}()
	defer log.CapturePanic(adh.logger, &retError)
	clusterName := request.GetClusterName()
	lifecycleEvent = newRemoteClusterRemoveLifecycleEvent(
		ctx,
		adh.eventLogger,
		adh.clusterMetadata,
		adh.config,
		remoteClusterAPIAdmin,
		remoteClusterRemoveRequestFields{ClusterName: clusterName},
	)
	if lifecycleEvent != nil {
		// Admin does not use the cluster cache for removal; this lookup is audit-only.
		cachedBefore = lookupCachedRemoteCluster(adh.clusterMetadata, clusterName)
	}

	if err := validateClusterNotInUseByNamespaces(adh.namespaceRegistry, adh.clusterMetadata.GetCurrentClusterName(), clusterName); err != nil {
		return nil, err
	}

	deleteRequest := &persistence.DeleteClusterMetadataRequest{ClusterName: clusterName}
	persistenceRequest = deleteRequest
	if err := adh.clusterMetadataManager.DeleteClusterMetadata(ctx, deleteRequest); err != nil {
		return nil, err
	}
	lifecycleEvent.emitRemoveSuccess(cachedBefore, persistenceRequest)
	return &adminservice.RemoveRemoteClusterResponse{}, nil
}

// GetReplicationMessages returns new replication tasks since the read level provided in the token.
func (adh *AdminHandler) GetReplicationMessages(ctx context.Context, request *adminservice.GetReplicationMessagesRequest) (_ *adminservice.GetReplicationMessagesResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}
	if request.GetClusterName() == "" {
		return nil, errClusterNameNotSet
	}

	resp, err := adh.historyClient.GetReplicationMessages(ctx, &historyservice.GetReplicationMessagesRequest{
		Tokens:      request.GetTokens(),
		ClusterName: request.GetClusterName(),
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.GetReplicationMessagesResponse{ShardMessages: resp.GetShardMessages()}, nil
}

func (adh *AdminHandler) ApplyNamespaceMutation(
	ctx context.Context,
	request *adminservice.ApplyNamespaceMutationRequest,
) (_ *adminservice.ApplyNamespaceMutationResponse, retError error) {
	startTime := time.Now()
	defer log.CapturePanic(adh.logger, &retError)
	var payloadTask, legacyTask *replicationspb.NamespaceTaskAttributes
	var comparisonPanic error
	comparisonOutcome, comparisonReason := "error", "invalid_request"
	defer func() {
		if comparisonPanic != nil {
			retError = comparisonPanic
			comparisonOutcome, comparisonReason = "error", "panic"
		}
		if request.GetShadow() {
			adh.recordShadowReceiveComparison(request, payloadTask, legacyTask, comparisonOutcome, comparisonReason, retError)
		}
	}()
	// Recover comparison panics before recording the RPC outcome.
	defer log.CapturePanic(adh.logger, &comparisonPanic)

	if request == nil {
		return nil, serviceerror.NewInvalidArgument("request is required")
	}
	if err := validateNamespaceMutationAttribution(request); err != nil {
		return nil, err
	}
	// Shadow must expose the same feature prerequisite as authoritative applies.
	if !adh.clusterMetadata.IsGlobalNamespaceEnabled() {
		comparisonReason = "global_namespace_disabled"
		return nil, serviceerror.NewFailedPrecondition("global namespace replication is disabled on this cluster")
	}
	if request.GetRemovedPeer() && request.GetShadow() {
		return nil, serviceerror.NewInvalidArgument("removed_peer is only valid for authoritative updates")
	}
	if len(request.GetNamespaceTaskPayload()) == 0 {
		comparisonReason = "missing_payload"
		return nil, serviceerror.NewInvalidArgument("namespace_task_payload is required")
	}
	if request.GetShadow() && len(request.GetShadowLegacyTaskPayload()) == 0 {
		comparisonReason = "missing_legacy_reference"
		return nil, serviceerror.NewInvalidArgument("shadow_legacy_task_payload is required")
	}
	if request.GetShadow() {
		comparisonReason = "invalid_legacy_reference"
		legacyTask = &replicationspb.NamespaceTaskAttributes{}
		if err := proto.Unmarshal(request.GetShadowLegacyTaskPayload(), legacyTask); err != nil {
			legacyTask = nil
			return nil, serviceerror.NewInvalidArgumentf("decode shadow_legacy_task_payload: %v", err)
		}
	}

	payloadTask = &replicationspb.NamespaceTaskAttributes{}
	if err := proto.Unmarshal(request.GetNamespaceTaskPayload(), payloadTask); err != nil {
		payloadTask = nil
		comparisonOutcome, comparisonReason = "error", "invalid_payload"
		return nil, serviceerror.NewInvalidArgumentf("decode namespace_task_payload: %v", err)
	}
	// deliveryDetails records how the receiver treats an authoritative delivery on its events.
	deliveryDetails := map[string]any{"removed_peer": request.GetRemovedPeer()}
	currentCluster := adh.clusterMetadata.GetCurrentClusterName()
	// Reject a misrouted delivery in both modes, so shadow cannot report a match
	// that an authoritative apply would refuse.
	targetCluster := request.GetTargetCluster()
	if targetCluster != "" && targetCluster != currentCluster {
		err := serviceerror.NewFailedPreconditionf("namespace mutation addressed to cluster %q reached cluster %q", targetCluster, currentCluster)
		if request.GetShadow() {
			comparisonOutcome, comparisonReason = "error", "wrong_target_cluster"
		} else {
			adh.observeAuthoritativeNamespaceMutation(request, payloadTask, nsreplication.CHASMApplyOutcomeError, err, startTime, deliveryDetails)
		}
		return nil, err
	}
	if !request.GetShadow() {
		ctx = nsreplication.WithTaskMetricsContext(ctx, nsreplication.TaskMetricsContext{
			SourceCluster: request.GetSourceCluster(), TargetCluster: currentCluster,
			Transport: namespaceMutationTransport(request),
		})
		// The delivery policy validates the payload before any namespace membership check.
		membershipDecision := nsreplication.UseReceiverMembership
		if adh.deliveryPolicy != nil {
			decision, err := adh.deliveryPolicy(ctx, payloadTask)
			if err != nil {
				adh.observeAuthoritativeNamespaceMutation(request, payloadTask, nsreplication.CHASMApplyOutcomeError, err, startTime, deliveryDetails)
				return nil, err
			}
			if targetCluster != "" && decision == nsreplication.UseSourceMembership {
				membershipDecision = decision
			}
		}
		deliveryDetails["membership"] = membershipDecision.String()
		ctx = adh.withAuthoritativeNamespaceMutationEvent(ctx, request, payloadTask, deliveryDetails)
		if isOperatorRepair(request) {
			// Refuse what the payload shows. The executor also checks the stored
			// namespace that the repair would update.
			if err := adh.checkNamespaceRepairPolicy(ctx, payloadTask.GetId(), payloadTask.GetInfo().GetName(), payloadTask.GetInfo().GetData()); err != nil {
				adh.observeAuthoritativeNamespaceMutation(request, payloadTask, nsreplication.CHASMApplyOutcomeError, err, startTime, deliveryDetails)
				return nil, err
			}
		}
		// CHASM deliveries can arrive out of order. Persist a removal even when this
		// peer has not received its earlier addition: the config version fences
		// that delayed addition. Otherwise it can create stale membership after
		// the source has stopped targeting this peer. Legacy never sets this marker.
		if request.GetRemovedPeer() && membershipDecision != nsreplication.UseSourceMembership {
			clusters := payloadTask.GetReplicationConfig().GetClusters()
			if payloadTask.GetNamespaceOperation() != enumsspb.NAMESPACE_OPERATION_UPDATE || len(clusters) == 0 ||
				slices.ContainsFunc(clusters, func(c *replicationpb.ClusterReplicationConfig) bool {
					return c.GetClusterName() == currentCluster
				}) {
				err := serviceerror.NewInvalidArgument("removed_peer requires an update whose cluster list excludes the receiver")
				adh.observeAuthoritativeNamespaceMutation(request, payloadTask, nsreplication.CHASMApplyOutcomeError, err, startTime, deliveryDetails)
				return nil, err
			}
		}
		// Absorb transient Unavailable errors, including cell-wide metadata CAS
		// contention and an UPDATE losing a missing-row CREATE race to an older
		// snapshot. ExecuteWithOutcome converts that duplicate to Unavailable so
		// the next attempt applies the newer update through apply-if-higher.
		// Returning Unavailable signals a destination failure at the source and
		// can open the shared destination circuit breaker, delaying other mutations.
		// Each attempt rereads metadata; durable retries remain in CHASM.
		policy := backoff.NewExponentialRetryPolicy(20 * time.Millisecond).
			WithBackoffCoefficient(2).
			WithMaximumAttempts(namespaceMutationApplyMaxAttempts)
		outcome, err := backoff.ThrottleRetryContextWithReturn(ctx, func(ctx context.Context) (nsreplication.ApplyOutcome, error) {
			return adh.namespaceMutationExecutor.ExecuteWithOutcome(ctx, payloadTask, nsreplication.MutationApplyOptions{
				Admission: nsreplication.AdmissionOptions{
					RemovedPeer: request.GetRemovedPeer(),
					Membership:  membershipDecision,
				},
				OperatorRepair: isOperatorRepair(request),
			})
		}, policy, func(err error) bool {
			_, retryable := errors.AsType[*serviceerror.Unavailable](err)
			return retryable
		})
		if err != nil {
			adh.observeAuthoritativeNamespaceMutation(request, payloadTask, nsreplication.CHASMApplyOutcomeError, err, startTime, deliveryDetails)
			return nil, err
		}
		wireOutcome, err := namespaceMutationResponseOutcome(outcome)
		if err != nil {
			adh.observeAuthoritativeNamespaceMutation(request, payloadTask, nsreplication.CHASMApplyOutcomeError, err, startTime, deliveryDetails)
			return nil, err
		}
		adh.observeAuthoritativeNamespaceMutation(request, payloadTask, authoritativeReceiveOutcome(outcome), nil, startTime, deliveryDetails)
		return &adminservice.ApplyNamespaceMutationResponse{Outcome: wireOutcome}, nil
	}
	// Compare the byte payloads after decoding with the same schema. The typed
	// gRPC field can encode unknown map fields in a different order.
	if proto.Equal(legacyTask, payloadTask) {
		comparisonOutcome, comparisonReason = "match", "none"
		return &adminservice.ApplyNamespaceMutationResponse{
			Outcome: adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MATCH,
		}, nil
	}
	comparisonOutcome, comparisonReason = "mismatch", "legacy_payload_mismatch"
	adh.logger.Warn(
		"namespace replication shadow receive mismatch",
		tag.WorkflowNamespaceID(legacyTask.GetId()),
		tag.NewStringTag("reason", "legacy_payload_mismatch"),
		tag.NewStringsTag("differing_fields", nsreplication.DifferingNamespaceTaskFields(legacyTask, payloadTask)),
		tag.NewStringTag("legacy_fingerprint", hex.EncodeToString(nsreplication.NamespaceTaskFingerprintFromPayload(request.GetShadowLegacyTaskPayload()))),
		tag.NewStringTag("actual_fingerprint", hex.EncodeToString(nsreplication.NamespaceTaskFingerprintFromPayload(request.GetNamespaceTaskPayload()))),
	)

	return &adminservice.ApplyNamespaceMutationResponse{
		Outcome: adminservice.ApplyNamespaceMutationResponse_OUTCOME_SHADOW_MISMATCH,
	}, nil
}

// Three total receiver attempts bound transient retries within the RPC deadline.
const namespaceMutationApplyMaxAttempts = 3

func namespaceMutationResponseOutcome(outcome nsreplication.ApplyOutcome) (adminservice.ApplyNamespaceMutationResponse_Outcome, error) {
	switch outcome {
	case nsreplication.ApplyOutcomeCreated:
		return adminservice.ApplyNamespaceMutationResponse_OUTCOME_CREATED, nil
	case nsreplication.ApplyOutcomeApplied:
		return adminservice.ApplyNamespaceMutationResponse_OUTCOME_APPLIED, nil
	case nsreplication.ApplyOutcomeNoOpStale:
		return adminservice.ApplyNamespaceMutationResponse_OUTCOME_NO_OP_STALE, nil
	case nsreplication.ApplyOutcomeDuplicate:
		return adminservice.ApplyNamespaceMutationResponse_OUTCOME_DUPLICATE, nil
	case nsreplication.ApplyOutcomeNotAdmitted:
		return adminservice.ApplyNamespaceMutationResponse_OUTCOME_NOT_ADMITTED, nil
	default:
		return adminservice.ApplyNamespaceMutationResponse_OUTCOME_UNSPECIFIED, serviceerror.NewInternalf("unknown namespace mutation outcome: %v", outcome)
	}
}

// GetNamespaceReplicationMessages returns new namespace replication tasks since last retrieved task ID.
func (adh *AdminHandler) GetNamespaceReplicationMessages(ctx context.Context, request *adminservice.GetNamespaceReplicationMessagesRequest) (_ *adminservice.GetNamespaceReplicationMessagesResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	if adh.namespaceReplicationQueue == nil {
		return nil, errors.New("namespace replication queue not enabled for cluster")
	}

	lastMessageID := request.GetLastRetrievedMessageId()
	if request.GetLastRetrievedMessageId() == defaultLastMessageID {
		if clusterAckLevels, err := adh.namespaceReplicationQueue.GetAckLevels(ctx); err == nil {
			if ackLevel, ok := clusterAckLevels[request.GetClusterName()]; ok {
				lastMessageID = ackLevel
			}
		}
	}

	replicationTasks, lastMessageID, err := adh.namespaceReplicationQueue.GetReplicationMessages(
		ctx,
		lastMessageID,
		getNamespaceReplicationMessageBatchSize,
	)
	if err != nil {
		return nil, err
	}

	if request.GetLastProcessedMessageId() != defaultLastMessageID {
		if err := adh.namespaceReplicationQueue.UpdateAckLevel(
			ctx,
			request.GetLastProcessedMessageId(),
			request.GetClusterName(),
		); err != nil {
			adh.logger.Warn("Failed to update namespace replication queue ack level",
				tag.TaskID(request.GetLastProcessedMessageId()),
				tag.ClusterName(request.GetClusterName()))
		}
	}

	return &adminservice.GetNamespaceReplicationMessagesResponse{
		Messages: &replicationspb.ReplicationMessages{
			ReplicationTasks:       replicationTasks,
			LastRetrievedMessageId: lastMessageID,
		},
	}, nil
}

// GetDLQReplicationMessages returns new replication tasks based on the dlq info.
func (adh *AdminHandler) GetDLQReplicationMessages(ctx context.Context, request *adminservice.GetDLQReplicationMessagesRequest) (_ *adminservice.GetDLQReplicationMessagesResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}
	if len(request.GetTaskInfos()) == 0 {
		return nil, errEmptyReplicationInfo
	}

	resp, err := adh.historyClient.GetDLQReplicationMessages(ctx, &historyservice.GetDLQReplicationMessagesRequest{TaskInfos: request.GetTaskInfos()})
	if err != nil {
		return nil, err
	}
	return &adminservice.GetDLQReplicationMessagesResponse{ReplicationTasks: resp.GetReplicationTasks()}, nil
}

// ReapplyEvents applies stale events to the current workflow and the current run
func (adh *AdminHandler) ReapplyEvents(ctx context.Context, request *adminservice.ReapplyEventsRequest) (_ *adminservice.ReapplyEventsResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)
	if request == nil {
		return nil, errRequestNotSet
	}
	if request.WorkflowExecution == nil {
		return nil, errExecutionNotSet
	}
	if request.GetWorkflowExecution().GetWorkflowId() == "" {
		return nil, workflow.ErrWorkflowIDNotSet
	}
	if request.GetEvents() == nil {
		return nil, workflow.ErrWorkflowIDNotSet
	}
	namespaceEntry, err := adh.namespaceRegistry.GetNamespaceByID(namespace.ID(request.GetNamespaceId()))
	if err != nil {
		return nil, err
	}

	_, err = adh.historyClient.ReapplyEvents(ctx, &historyservice.ReapplyEventsRequest{
		NamespaceId: namespaceEntry.ID().String(),
		Request:     request,
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.ReapplyEventsResponse{}, nil
}

// GetDLQMessages reads messages from DLQ
func (adh *AdminHandler) GetDLQMessages(
	ctx context.Context,
	request *adminservice.GetDLQMessagesRequest,
) (resp *adminservice.GetDLQMessagesResponse, retErr error) {
	defer log.CapturePanic(adh.logger, &retErr)
	if request == nil {
		return nil, errRequestNotSet
	}

	if request.GetMaximumPageSize() <= 0 {
		request.MaximumPageSize = primitives.ReadDLQMessagesPageSize
	}

	if request.GetInclusiveEndMessageId() <= 0 {
		request.InclusiveEndMessageId = common.EndMessageID
	}

	switch request.GetType() {
	case enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION:
		resp, err := adh.historyClient.GetDLQMessages(ctx, &historyservice.GetDLQMessagesRequest{
			Type:                  request.GetType(),
			ShardId:               request.GetShardId(),
			SourceCluster:         request.GetSourceCluster(),
			InclusiveEndMessageId: request.GetInclusiveEndMessageId(),
			MaximumPageSize:       request.GetMaximumPageSize(),
			NextPageToken:         request.GetNextPageToken(),
		})

		if resp == nil {
			return nil, err
		}

		return &adminservice.GetDLQMessagesResponse{
			Type:                 resp.GetType(),
			ReplicationTasks:     resp.GetReplicationTasks(),
			ReplicationTasksInfo: resp.GetReplicationTasksInfo(),
			NextPageToken:        resp.GetNextPageToken(),
		}, err
	case enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE:
		tasks, token, err := adh.namespaceDLQHandler.Read(
			ctx,
			request.GetInclusiveEndMessageId(),
			int(request.GetMaximumPageSize()),
			request.GetNextPageToken())
		if err != nil {
			return nil, err
		}

		return &adminservice.GetDLQMessagesResponse{
			ReplicationTasks: tasks,
			NextPageToken:    token,
		}, nil
	default:
		return nil, errDLQTypeIsNotSupported
	}
}

// PurgeDLQMessages purge messages from DLQ
func (adh *AdminHandler) PurgeDLQMessages(
	ctx context.Context,
	request *adminservice.PurgeDLQMessagesRequest,
) (_ *adminservice.PurgeDLQMessagesResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)
	if request == nil {
		return nil, errRequestNotSet
	}

	if request.GetInclusiveEndMessageId() <= 0 {
		request.InclusiveEndMessageId = common.EndMessageID
	}

	switch request.GetType() {
	case enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION:
		resp, err := adh.historyClient.PurgeDLQMessages(ctx, &historyservice.PurgeDLQMessagesRequest{
			Type:                  request.GetType(),
			ShardId:               request.GetShardId(),
			SourceCluster:         request.GetSourceCluster(),
			InclusiveEndMessageId: request.GetInclusiveEndMessageId(),
		})

		if resp == nil {
			return nil, err
		}

		return &adminservice.PurgeDLQMessagesResponse{}, err
	case enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE:
		err := adh.namespaceDLQHandler.Purge(ctx, request.GetInclusiveEndMessageId())
		if err != nil {
			return nil, err
		}

		return &adminservice.PurgeDLQMessagesResponse{}, err
	default:
		return nil, errDLQTypeIsNotSupported
	}
}

// MergeDLQMessages merges DLQ messages
func (adh *AdminHandler) MergeDLQMessages(
	ctx context.Context,
	request *adminservice.MergeDLQMessagesRequest,
) (resp *adminservice.MergeDLQMessagesResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)
	if request == nil {
		return nil, errRequestNotSet
	}

	if request.GetInclusiveEndMessageId() <= 0 {
		request.InclusiveEndMessageId = common.EndMessageID
	}

	switch request.GetType() {
	case enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION:
		resp, err := adh.historyClient.MergeDLQMessages(ctx, &historyservice.MergeDLQMessagesRequest{
			Type:                  request.GetType(),
			ShardId:               request.GetShardId(),
			SourceCluster:         request.GetSourceCluster(),
			InclusiveEndMessageId: request.GetInclusiveEndMessageId(),
			MaximumPageSize:       request.GetMaximumPageSize(),
			NextPageToken:         request.GetNextPageToken(),
		})
		if resp == nil {
			return nil, err
		}

		return &adminservice.MergeDLQMessagesResponse{
			NextPageToken: request.GetNextPageToken(),
		}, nil
	case enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE:
		token, err := adh.namespaceDLQHandler.Merge(
			ctx,
			request.GetInclusiveEndMessageId(),
			int(request.GetMaximumPageSize()),
			request.GetNextPageToken(),
		)
		if err != nil {
			return nil, err
		}

		return &adminservice.MergeDLQMessagesResponse{
			NextPageToken: token,
		}, nil
	default:
		return nil, errDLQTypeIsNotSupported
	}
}

// CloseNamespaceRestore moves the namespace's running restore to COMPLETED or FAILED.
func (adh *AdminHandler) CloseNamespaceRestore(
	ctx context.Context,
	request *adminservice.CloseNamespaceRestoreRequest,
) (_ *adminservice.CloseNamespaceRestoreResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)

	if request == nil {
		return nil, errRequestNotSet
	}
	if request.GetNamespaceId() == "" || request.GetRestoreId() == "" {
		return nil, serviceerror.NewInvalidArgument("namespace_id and restore_id are required.")
	}
	err = adh.namespaceHandler.CloseNamespaceRestore(ctx, namespace.ID(request.GetNamespaceId()), request.GetRestoreId(), request.GetState())
	if err != nil {
		return nil, err
	}
	return &adminservice.CloseNamespaceRestoreResponse{}, nil
}

// RefreshWorkflowTasks re-generates the workflow tasks
func (adh *AdminHandler) RefreshWorkflowTasks(
	ctx context.Context,
	request *adminservice.RefreshWorkflowTasksRequest,
) (_ *adminservice.RefreshWorkflowTasksResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)

	if request == nil {
		return nil, errRequestNotSet
	}
	if err := validateExecution(request.Execution); err != nil {
		return nil, err
	}
	namespaceEntry, err := adh.namespaceRegistry.GetNamespaceByID(namespace.ID(request.GetNamespaceId()))
	if err != nil {
		return nil, err
	}

	archetypeID, err := adh.validateAndResolveArchetypeID(request.GetArchetype(), request.GetArchetypeId())
	if err != nil {
		return nil, err
	}

	_, err = adh.historyClient.RefreshWorkflowTasks(ctx, &historyservice.RefreshWorkflowTasksRequest{
		NamespaceId: namespaceEntry.ID().String(),
		ArchetypeId: archetypeID,
		Request:     request,
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.RefreshWorkflowTasksResponse{}, nil
}

// StartAdminBatchOperation starts an admin batch operation.
func (adh *AdminHandler) StartAdminBatchOperation(
	ctx context.Context,
	adminRequest *adminservice.StartAdminBatchOperationRequest,
) (_ *adminservice.StartAdminBatchOperationResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if adminRequest == nil {
		return nil, errRequestNotSet
	}
	if err := validateAdminBatchOperation(adminRequest); err != nil {
		return nil, err
	}

	// Admin batch workflows run in the temporal-system namespace to operate on target namespaces.
	targetNS := adminRequest.GetNamespace()
	var targetNSID string
	// A refresh across all namespaces leaves targetNSID empty: the worker lists
	// executions without a namespace and refreshes each one in the namespace that the listing returns.
	if !adminRequest.GetAllNamespaces() {
		nsID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(targetNS))
		if err != nil {
			return nil, err
		}
		targetNSID = nsID.String()
	}
	operateJobID := adminBatchWorkflowID(adminRequest)
	sysNS, sysNSID := primitives.SystemLocalNamespace, primitives.SystemNamespaceID

	// Admin batch operations only run in the system namespace, so the concurrency limit is global.
	maxConcurrentBatchOperation := adh.config.MaxConcurrentAdminBatchOperation()
	countResp, err := adh.visibilityMgr.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{
		NamespaceID: namespace.ID(sysNSID),
		Namespace:   namespace.Name(sysNS),
		Query:       batcher.OpenAdminBatchOperationQuery,
	})
	if err != nil {
		return nil, err
	}
	openAdminBatchOperationCount := int(countResp.Count)
	if openAdminBatchOperationCount >= maxConcurrentBatchOperation {
		return nil, &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "Max concurrent admin batch operations is reached",
		}
	}

	// prepare the batch-workflow input
	batchWfInput := &batchspb.BatchOperationInput{
		AdminRequest: adminRequest,
		NamespaceId:  targetNSID,
	}
	identity := adminRequest.GetIdentity()
	var batchTypeMemo string
	switch op := adminRequest.Operation.(type) {
	case *adminservice.StartAdminBatchOperationRequest_RefreshTasksOperation:
		batchTypeMemo = "refresh_tasks"
	case *adminservice.StartAdminBatchOperationRequest_DelegationOperation:
		// These operations mutate workflow state of the target ns,
		// so the cluster should be active for the target namespace.
		if err := adh.checkTargetNamespaceActive(targetNS); err != nil {
			return nil, err
		}
		delegatedBatchType := op.DelegationOperation
		delegatedBatchRequest, err := createDelegatedBatchRequest(adminRequest, delegatedBatchType)
		if err != nil {
			return nil, err
		}
		if err := batcher.ValidateBatchOperation(delegatedBatchRequest); err != nil {
			return nil, err
		}
		batchWfInput.Request = delegatedBatchRequest
		batchWfInput.BatchType = delegatedBatchType
		batchTypeMemo = snakeCaseBatchType(delegatedBatchType)
	default:
		return nil, serviceerror.NewInvalidArgumentf("The operation type %T is not supported", op)
	}
	batchWfInputPayload, err := payloads.Encode(batchWfInput)
	if err != nil {
		return nil, err
	}
	memo := &commonpb.Memo{
		Fields: map[string]*commonpb.Payload{
			batcher.BatchOperationTypeMemo: payload.EncodeString(batchTypeMemo),
			batcher.BatchReasonMemo:        payload.EncodeString(adminRequest.GetReason()),
		},
	}
	var searchAttributes *commonpb.SearchAttributes
	searchattribute.AddSearchAttributes(
		&searchAttributes,
		chasm.SearchAttributeBatcherUser.Value(identity),
		chasm.SearchAttributeTemporalNamespaceDivision.Value(batcher.AdminNamespaceDivision),
	)

	// start batch workflow
	startReq := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:                sysNS,
		WorkflowId:               operateJobID,
		WorkflowType:             &commonpb.WorkflowType{Name: batcher.BatchWFTypeProtobufName},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: primitives.PerNSWorkerTaskQueue},
		Input:                    batchWfInputPayload,
		Identity:                 identity,
		RequestId:                uuid.NewString(),
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Memo:                     memo,
		SearchAttributes:         searchAttributes,
	}

	_, err = adh.historyClient.StartWorkflowExecution(
		ctx,
		common.CreateHistoryStartWorkflowRequest(
			sysNSID,
			startReq,
			nil,
			nil,
			time.Now().UTC(),
		),
	)
	if err != nil {
		return nil, err
	}
	return &adminservice.StartAdminBatchOperationResponse{WorkflowId: operateJobID}, nil
}

func validateAdminBatchOperation(params *adminservice.StartAdminBatchOperationRequest) error {
	if params.GetOperation() == nil ||
		params.GetReason() == "" ||
		(params.GetNamespace() == "" && !params.GetAllNamespaces()) ||
		(params.GetVisibilityQuery() == "" && len(params.GetExecutions()) == 0) {
		return serviceerror.NewInvalidArgument("must provide required parameters: Operation, Reason, one of (Namespace OR AllNamespaces), AND one of (Query OR Executions)")
	}
	if err := validateAllNamespaces(params); err != nil {
		return err
	}

	if len(params.GetJobId()) == 0 {
		return serviceerror.NewInvalidArgument("JobId is not set on request.")
	}
	if strings.Contains(params.GetJobId(), ":") {
		return serviceerror.NewInvalidArgument("JobId cannot contain ':'")
	}
	if len(params.GetVisibilityQuery()) != 0 && len(params.GetExecutions()) != 0 {
		return serviceerror.NewInvalidArgument("batch query and executions are mutually exclusive")
	}

	switch op := params.GetOperation().(type) {
	case *adminservice.StartAdminBatchOperationRequest_RefreshTasksOperation:
		// No additional validation needed
		return nil
	case *adminservice.StartAdminBatchOperationRequest_DelegationOperation:
		// The delegated batch type will be validated after the delegated request is built
		return nil
	default:
		return serviceerror.NewInvalidArgumentf("not supported admin batch type: %T", op)
	}
}

// adminBatchWorkflowID keeps the two scopes apart: JobId cannot contain ':', so only a
// single-namespace workflow ID has one.
func adminBatchWorkflowID(request *adminservice.StartAdminBatchOperationRequest) string {
	if request.GetAllNamespaces() {
		return batcher.AllNamespacesJobIDPrefix + request.GetJobId()
	}
	return request.GetNamespace() + ":" + request.GetJobId()
}

func validateAllNamespaces(params *adminservice.StartAdminBatchOperationRequest) error {
	if !params.GetAllNamespaces() {
		return nil
	}
	if _, ok := params.GetOperation().(*adminservice.StartAdminBatchOperationRequest_RefreshTasksOperation); !ok {
		return serviceerror.NewInvalidArgument("AllNamespaces is only supported for refresh tasks operations")
	}
	if params.GetNamespace() != "" {
		return serviceerror.NewInvalidArgument("Namespace must be empty when AllNamespaces is true")
	}
	if len(params.GetExecutions()) > 0 {
		return serviceerror.NewInvalidArgument("Executions must be empty when AllNamespaces is true")
	}
	// Executions don't carry a namespace, so a refresh across all namespaces must select executions by query.
	if err := batcher.ValidateAllNamespacesQuery(params.GetVisibilityQuery()); err != nil {
		return serviceerror.NewInvalidArgument(err.Error())
	}
	return nil
}

// checkTargetNamespaceActive reports whether this cluster may mutate the target namespace's
// executions. The batch workflow itself runs in the system namespace, which is local and so
// always active here, which is why the target namespace has to be checked separately.
func (adh *AdminHandler) checkTargetNamespaceActive(targetNS string) error {
	nsEntry, err := adh.namespaceRegistry.GetNamespace(namespace.Name(targetNS))
	if err != nil {
		return err
	}
	currentCluster := adh.clusterMetadata.GetCurrentClusterName()
	//nolint:forbidigo // a batch spans many workflows, so there is no single businessID to route on
	if !nsEntry.ActiveInCluster(currentCluster) {
		return serviceerror.NewNamespaceNotActive(
			targetNS,
			currentCluster,
			nsEntry.ActiveClusterName(namespace.RoutingKey{}),
		)
	}
	return nil
}

func createDelegatedBatchRequest(
	adminRequest *adminservice.StartAdminBatchOperationRequest,
	batchType enumspb.BatchOperationType,
) (*workflowservice.StartBatchOperationRequest, error) {
	delegatedBatchRequest := &workflowservice.StartBatchOperationRequest{
		Namespace:       adminRequest.GetNamespace(), // the target ns
		JobId:           adminRequest.GetJobId(),
		Reason:          adminRequest.GetReason(),
		VisibilityQuery: adminRequest.GetVisibilityQuery(),
	}
	// Only delegate destructive operations whose fields can be derived from the admin envelope.
	switch batchType {
	case enumspb.BATCH_OPERATION_TYPE_TERMINATE_WORKFLOW:
		delegatedBatchRequest.Operation = &workflowservice.StartBatchOperationRequest_TerminationOperation{
			TerminationOperation: &batchpb.BatchOperationTermination{Identity: adminRequest.GetIdentity()},
		}
	case enumspb.BATCH_OPERATION_TYPE_TERMINATE_ACTIVITY:
		delegatedBatchRequest.Operation = &workflowservice.StartBatchOperationRequest_TerminateActivitiesOperation{
			TerminateActivitiesOperation: &batchpb.BatchOperationTerminateActivities{
				Identity: adminRequest.GetIdentity(),
				Reason:   adminRequest.GetReason(),
			},
		}
	case enumspb.BATCH_OPERATION_TYPE_DELETE_WORKFLOW:
		delegatedBatchRequest.Operation = &workflowservice.StartBatchOperationRequest_DeletionOperation{
			DeletionOperation: &batchpb.BatchOperationDeletion{Identity: adminRequest.GetIdentity()},
		}
	case enumspb.BATCH_OPERATION_TYPE_DELETE_ACTIVITY:
		delegatedBatchRequest.Operation = &workflowservice.StartBatchOperationRequest_DeleteActivitiesOperation{
			DeleteActivitiesOperation: &batchpb.BatchOperationDeleteActivities{},
		}
	case enumspb.BATCH_OPERATION_TYPE_TERMINATE_NEXUS_OPERATION:
		delegatedBatchRequest.Operation = &workflowservice.StartBatchOperationRequest_TerminateNexusOperationsOperation{
			TerminateNexusOperationsOperation: &batchpb.BatchOperationTerminateNexusOperations{
				Identity: adminRequest.GetIdentity(),
				Reason:   adminRequest.GetReason(),
			},
		}
	case enumspb.BATCH_OPERATION_TYPE_DELETE_NEXUS_OPERATION:
		delegatedBatchRequest.Operation = &workflowservice.StartBatchOperationRequest_DeleteNexusOperationsOperation{
			DeleteNexusOperationsOperation: &batchpb.BatchOperationDeleteNexusOperations{},
		}
	default:
		return nil, serviceerror.NewInvalidArgumentf(
			"batch operation type %v cannot be delegated to the admin API", batchType)
	}
	targetExecutionType := batcher.TargetExecutionTypeForRequest(delegatedBatchRequest)
	for _, execution := range adminRequest.GetExecutions() {
		delegatedBatchRequest.TargetExecutions = append(delegatedBatchRequest.TargetExecutions, &commonpb.Execution{
			Type:       targetExecutionType,
			BusinessId: execution.GetWorkflowId(),
			RunId:      execution.GetRunId(),
		})
	}
	return delegatedBatchRequest, nil
}

// ResendReplicationTasks requests replication task from remote cluster
func (adh *AdminHandler) ResendReplicationTasks(
	ctx context.Context,
	request *adminservice.ResendReplicationTasksRequest,
) (_ *adminservice.ResendReplicationTasksResponse, err error) {
	return nil, serviceerror.NewUnimplemented("ResendReplicationTasks is not implemented in AdminHandler")
}

// GetTaskQueueTasks returns tasks from task queue
func (adh *AdminHandler) GetTaskQueueTasks(
	ctx context.Context,
	request *adminservice.GetTaskQueueTasksRequest,
) (_ *adminservice.GetTaskQueueTasksResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)

	if request == nil {
		return nil, errRequestNotSet
	}

	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	var taskManager persistence.TaskManager
	if request.GetMinPass() != 0 {
		if adh.fairTaskManager == nil {
			return nil, serviceerror.NewInvalidArgument("Fairness table is not available on this cluster")
		}
		taskManager = adh.fairTaskManager
		request.MaxTaskId = math.MaxInt64 // required for fairness GetTasks call
	} else {
		taskManager = adh.taskManager
	}

	resp, err := taskManager.GetTasks(ctx, &persistence.GetTasksRequest{
		NamespaceID:        namespaceID.String(),
		TaskQueue:          request.GetTaskQueue(),
		TaskType:           request.GetTaskQueueType(),
		InclusiveMinTaskID: request.GetMinTaskId(),
		ExclusiveMaxTaskID: request.GetMaxTaskId(),
		InclusiveMinPass:   request.GetMinPass(),
		Subqueue:           int(request.GetSubqueue()),
		PageSize:           int(request.GetBatchSize()),
		NextPageToken:      request.NextPageToken,
	})
	if err != nil {
		return nil, err
	}

	return &adminservice.GetTaskQueueTasksResponse{
		Tasks:         resp.Tasks,
		NextPageToken: resp.NextPageToken,
	}, nil
}

// DescribeTaskQueuePartition returns information for a given task queue partition of the task queue
func (adh *AdminHandler) DescribeTaskQueuePartition(
	ctx context.Context,
	request *adminservice.DescribeTaskQueuePartitionRequest,
) (_ *adminservice.DescribeTaskQueuePartitionResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)

	// validate request
	if request == nil {
		return nil, errRequestNotSet
	}
	if len(request.Namespace) == 0 {
		return nil, errNamespaceNotSet
	}

	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := adh.matchingClient.DescribeTaskQueuePartition(ctx, &matchingservice.DescribeTaskQueuePartitionRequest{
		NamespaceId:                   namespaceID.String(),
		TaskQueuePartition:            request.GetTaskQueuePartition(),
		Versions:                      request.GetBuildIds(),
		ReportStats:                   true,
		ReportPollers:                 true,
		ReportInternalTaskQueueStatus: true,
	})
	if err != nil {
		return nil, err
	}

	return &adminservice.DescribeTaskQueuePartitionResponse{
		VersionsInfoInternal: resp.VersionsInfoInternal,
		ScaleInfo:            resp.ScaleInfo,
	}, nil
}

// ForceUnloadTaskQueuePartition forcefully unloads a given task queue partition
func (adh *AdminHandler) ForceUnloadTaskQueuePartition(
	ctx context.Context,
	request *adminservice.ForceUnloadTaskQueuePartitionRequest,
) (_ *adminservice.ForceUnloadTaskQueuePartitionResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)

	// validate request
	if request == nil {
		return nil, errRequestNotSet
	}
	if len(request.Namespace) == 0 {
		return nil, errNamespaceNotSet
	}

	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := adh.matchingClient.ForceUnloadTaskQueuePartition(ctx, &matchingservice.ForceUnloadTaskQueuePartitionRequest{
		NamespaceId:        namespaceID.String(),
		TaskQueuePartition: request.GetTaskQueuePartition(),
	})
	if err != nil {
		return nil, err
	}

	// The response returned is for multiple build Id's
	return &adminservice.ForceUnloadTaskQueuePartitionResponse{
		WasLoaded: resp.WasLoaded,
	}, nil
}

func (adh *AdminHandler) GetTaskQueueUserData(
	ctx context.Context,
	request *adminservice.GetTaskQueueUserDataRequest,
) (_ *adminservice.GetTaskQueueUserDataResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)

	if request == nil {
		return nil, errRequestNotSet
	}
	if len(request.Namespace) == 0 {
		return nil, errNamespaceNotSet
	}

	// Admin API takes namespace name; matching requires namespace ID.
	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	// Build the partition object to get its wire-format RPC name.
	// partition_id=0 (root) → bare task queue name, e.g. "my-queue".
	// partition_id=N       → mangled name, e.g. "/_sys/my-queue/N".
	// The matching client uses this name for consistent-hash routing to the correct host,
	// and the matching engine parses it to find the right in-memory partition manager.
	// namespaceID is passed for correctness even though RpcName() only uses the task queue name.
	family, err := tqid.NewTaskQueueFamily(namespaceID.String(), request.GetTaskQueue())
	if err != nil {
		return nil, err
	}
	partition := family.TaskQueue(request.GetTaskQueueType()).NormalPartition(int(request.GetPartitionId()))

	// Fetch the user data currently loaded by the target partition.
	// LastKnownUserDataVersion=0: no cached version, always return current data.
	// LastKnownEphemeralDataVersion=-1: skip ephemeral data; we only need persisted per-type data.
	resp, err := adh.matchingClient.GetTaskQueueUserData(ctx, &matchingservice.GetTaskQueueUserDataRequest{
		NamespaceId:                   namespaceID.String(),
		TaskQueue:                     partition.RpcName(),
		TaskQueueType:                 request.GetTaskQueueType(),
		LastKnownUserDataVersion:      0,
		LastKnownEphemeralDataVersion: -1,
	})
	if err != nil {
		return nil, err
	}

	// User data is a family-level map keyed by TaskQueueType (int32).
	// Extract only the entry for the requested type and return it alongside the version,
	// so callers can compare versions across partitions to check replication lag.
	perType := resp.GetUserData().GetData().GetPerType()
	return &adminservice.GetTaskQueueUserDataResponse{
		UserData: perType[int32(request.GetTaskQueueType())],
		Version:  resp.GetUserData().GetVersion(),
	}, nil
}

func (adh *AdminHandler) DeleteWorkflowExecution(
	ctx context.Context,
	request *adminservice.DeleteWorkflowExecutionRequest,
) (_ *adminservice.DeleteWorkflowExecutionResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)

	if request == nil {
		return nil, errRequestNotSet
	}

	if err := validateExecution(request.Execution); err != nil {
		return nil, err
	}

	namespaceID := namespace.ID(request.GetNamespaceId())
	if request.GetNamespace() == "" && namespaceID.IsEmpty() {
		return nil, errNamespaceNotSet
	}
	// A name is resolved to its ID. An ID alone is used as given, because its namespace may have been deleted.
	if request.GetNamespace() != "" {
		resolvedID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
		if err != nil {
			return nil, err
		}
		if !namespaceID.IsEmpty() && namespaceID != resolvedID {
			return nil, serviceerror.NewInvalidArgument("Namespace and namespace ID refer to different namespaces.")
		}
		namespaceID = resolvedID
	}

	archetypeID, err := adh.validateAndResolveArchetypeID(request.GetArchetype(), request.GetArchetypeId())
	if err != nil {
		return nil, err
	}

	response, err := adh.historyClient.ForceDeleteWorkflowExecution(ctx,
		&historyservice.ForceDeleteWorkflowExecutionRequest{
			NamespaceId: namespaceID.String(),
			ArchetypeId: archetypeID,
			Request:     request,
		})
	if err != nil {
		return nil, err
	}
	return response.Response, nil
}

func (adh *AdminHandler) validateRemoteClusterMetadata(metadata *adminservice.DescribeClusterResponse) error {
	// Verify remote cluster config
	currentClusterInfo := adh.clusterMetadata
	if metadata.GetClusterName() == currentClusterInfo.GetCurrentClusterName() {
		// cluster name conflict
		return serviceerror.NewInvalidArgument("Cannot update current cluster metadata from rpc calls")
	}
	if metadata.GetFailoverVersionIncrement() != currentClusterInfo.GetFailoverVersionIncrement() {
		// failover version increment is mismatch with current cluster config
		return serviceerror.NewInvalidArgument("Cannot add remote cluster due to failover version increment mismatch")
	}
	if metadata.GetHistoryShardCount() <= 0 {
		// Guards the modulo below against divide-by-zero and rejects nonsense shard counts.
		return serviceerror.NewInvalidArgument("Remote cluster HistoryShardCount must be positive")
	}
	if metadata.GetHistoryShardCount() != adh.config.NumHistoryShards {
		remoteShardCount := metadata.GetHistoryShardCount()
		large := remoteShardCount
		small := adh.config.NumHistoryShards
		if large < small {
			small, large = large, small
		}
		if large%small != 0 {
			return serviceerror.NewInvalidArgument("Remote cluster shard number and local cluster shard number are not multiples.")
		}
	}
	if !metadata.IsGlobalNamespaceEnabled {
		// remote cluster doesn't support global namespace
		return serviceerror.NewInvalidArgument("Cannot add remote cluster as global namespace is not supported")
	}
	for clusterName, cluster := range currentClusterInfo.GetAllClusterInfo() {
		if clusterName != metadata.ClusterName && cluster.InitialFailoverVersion == metadata.GetInitialFailoverVersion() {
			// initial failover version conflict
			// best effort: race condition if a concurrent write to db with the same version.
			return serviceerror.NewInvalidArgument("Cannot add remote cluster due to initial failover version conflict")
		}
	}
	return nil
}

func (adh *AdminHandler) StreamWorkflowReplicationMessages(
	clientCluster adminservice.AdminService_StreamWorkflowReplicationMessagesServer,
) (retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	_, serverClusterShardID, err := history.DecodeClusterShardMD(headers.NewGRPCHeaderGetter(clientCluster.Context()))
	if err != nil {
		return err
	}

	logger := log.With(adh.logger, tag.ShardID(serverClusterShardID.ShardID))
	logger.Info("AdminStreamReplicationMessages started.")
	defer logger.Info("AdminStreamReplicationMessages stopped.")

	historyStreamCtx, cancel := context.WithCancel(clientCluster.Context())
	defer cancel()

	serverCluster, err := adh.historyClient.StreamWorkflowReplicationMessages(historyStreamCtx)
	if err != nil {
		return err
	}

	shutdownChan := channel.NewShutdownOnce()
	go func() {
		defer func() {
			shutdownChan.Shutdown()
			err = serverCluster.CloseSend()
			if err != nil {
				logger.Error("Failed to close AdminStreamReplicationMessages server", tag.Error(err))
			}
		}()

		for !shutdownChan.IsShutdown() {
			req, err := clientCluster.Recv()
			if err != nil {
				logger.Info("AdminStreamReplicationMessages client -> server encountered error", tag.Error(err))
				return
			}
			switch attr := req.GetAttributes().(type) {
			case *adminservice.StreamWorkflowReplicationMessagesRequest_SyncReplicationState:
				if err = serverCluster.Send(&historyservice.StreamWorkflowReplicationMessagesRequest{
					Attributes: &historyservice.StreamWorkflowReplicationMessagesRequest_SyncReplicationState{
						SyncReplicationState: attr.SyncReplicationState,
					},
				}); err != nil {
					logger.Info("AdminStreamReplicationMessages client -> server encountered error", tag.Error(err))
					return
				}
			default:
				logger.Info("AdminStreamReplicationMessages client -> server encountered error", tag.Error(serviceerror.NewInternalf(
					"StreamWorkflowReplicationMessages encountered unknown type: %T %v", attr, attr,
				)))
				return
			}
		}
	}()
	go func() {
		defer shutdownChan.Shutdown()

		for !shutdownChan.IsShutdown() {
			resp, err := serverCluster.Recv()
			if err != nil {
				logger.Info("AdminStreamReplicationMessages server -> client encountered error", tag.Error(err))
				var solErr *serviceerrors.ShardOwnershipLost
				var suErr *serviceerror.Unavailable
				if errors.As(err, &solErr) || errors.As(err, &suErr) {
					ctx, cl := context.WithTimeout(context.Background(), 2*time.Second)
					// getShard here to make sure we will talk to correct host when stream is retrying
					_, err := adh.historyClient.DescribeHistoryHost(ctx, &historyservice.DescribeHistoryHostRequest{ShardId: serverClusterShardID.ShardID})
					if err != nil {
						logger.Error("failed to get shard", tag.Error(err))
					}
					cl()
				}
				return
			}
			switch attr := resp.GetAttributes().(type) {
			case *historyservice.StreamWorkflowReplicationMessagesResponse_Messages:
				if err = clientCluster.Send(&adminservice.StreamWorkflowReplicationMessagesResponse{
					Attributes: &adminservice.StreamWorkflowReplicationMessagesResponse_Messages{
						Messages: attr.Messages,
					},
				}); err != nil {
					if err != io.EOF {
						logger.Info("AdminStreamReplicationMessages server -> client encountered error", tag.Error(err))
					}
					return
				}
			default:
				logger.Info("AdminStreamReplicationMessages server -> client encountered error", tag.Error(serviceerror.NewInternalf(
					"StreamWorkflowReplicationMessages encountered unknown type: %T %v", attr, attr,
				)))
				return
			}
		}
	}()
	<-shutdownChan.Channel()
	return nil
}

func (adh *AdminHandler) GetNamespace(ctx context.Context, request *adminservice.GetNamespaceRequest) (_ *adminservice.GetNamespaceResponse, err error) {
	defer log.CapturePanic(adh.logger, &err)
	if request == nil || (len(request.GetId()) == 0 && len(request.GetNamespace()) == 0) {
		return nil, errRequestNotSet
	}
	req := &persistence.GetNamespaceRequest{
		Name: request.GetNamespace(),
		ID:   request.GetId(),
	}
	resp, err := adh.persistenceMetadataManager.GetNamespace(ctx, req)
	if err != nil {
		return nil, err
	}
	info := resp.Namespace.GetInfo()
	nsConfig := resp.Namespace.GetConfig()
	replicationConfig := resp.Namespace.GetReplicationConfig()

	nsResponse := &adminservice.GetNamespaceResponse{
		Info: &namespacepb.NamespaceInfo{
			Name:        info.Name,
			State:       info.State,
			Description: info.Description,
			OwnerEmail:  info.Owner,
			Data:        info.Data,
			Id:          info.Id,
		},
		Config: &namespacepb.NamespaceConfig{
			WorkflowExecutionRetentionTtl: nsConfig.Retention,
			HistoryArchivalState:          nsConfig.HistoryArchivalState,
			HistoryArchivalUri:            nsConfig.HistoryArchivalUri,
			VisibilityArchivalState:       nsConfig.VisibilityArchivalState,
			VisibilityArchivalUri:         nsConfig.VisibilityArchivalUri,
			BadBinaries:                   nsConfig.BadBinaries,
			CustomSearchAttributeAliases:  nsConfig.CustomSearchAttributeAliases,
		},
		ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			ActiveClusterName: replicationConfig.ActiveClusterName,
			Clusters:          convertClusterReplicationConfigToProto(replicationConfig.Clusters),
			State:             replicationConfig.GetState(),
		},
		ConfigVersion:     resp.Namespace.GetConfigVersion(),
		FailoverVersion:   resp.Namespace.GetFailoverVersion(),
		IsGlobalNamespace: resp.IsGlobalNamespace,
		FailoverHistory:   convertFailoverHistoryToReplicationProto(resp.Namespace.GetReplicationConfig().GetFailoverHistory()),
		RestoreInfo:       info.GetRestoreInfo(),
	}
	// Always set, so repair can tell this server from one that predates operator
	// repair. A refusal is reported instead of failing the read: GetNamespace
	// serves other callers, and verify and repair stop on the reason.
	nsResponse.RepairScope = &adminservice.NamespaceRepairScope{}
	if err := adh.checkNamespaceRepairPolicy(ctx, info.GetId(), info.GetName(), info.GetData()); err != nil {
		nsResponse.RepairScope.RefusalReason = err.Error()
	}
	return nsResponse, nil
}

func (adh *AdminHandler) GetDLQTasks(
	ctx context.Context,
	request *adminservice.GetDLQTasksRequest,
) (*adminservice.GetDLQTasksResponse, error) {
	response, err := adh.historyClient.GetDLQTasks(ctx, &historyservice.GetDLQTasksRequest{
		DlqKey:        request.DlqKey,
		PageSize:      request.PageSize,
		NextPageToken: request.NextPageToken,
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.GetDLQTasksResponse{
		DlqTasks:      response.DlqTasks,
		NextPageToken: response.NextPageToken,
	}, nil
}

func (adh *AdminHandler) PurgeDLQTasks(
	ctx context.Context,
	request *adminservice.PurgeDLQTasksRequest,
) (*adminservice.PurgeDLQTasksResponse, error) {
	if err := validateHistoryDLQKey(request.DlqKey); err != nil {
		return nil, err
	}

	workflowID := adh.getDLQWorkflowID(request.DlqKey)
	client := adh.sdkClientFactory.GetSystemClient()
	run, err := client.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: primitives.DefaultWorkerTaskQueue,
	}, dlq.WorkflowName, dlq.WorkflowParams{
		WorkflowType: dlq.WorkflowTypeDelete,
		DeleteParams: dlq.DeleteParams{
			Key: dlq.Key{
				TaskCategoryID: int(request.DlqKey.TaskCategory),
				SourceCluster:  request.DlqKey.SourceCluster,
				TargetCluster:  request.DlqKey.TargetCluster,
			},
			MaxMessageID: request.InclusiveMaxTaskMetadata.MessageId,
		},
	})
	if err != nil {
		return nil, err
	}
	runID := run.GetRunID()
	jobToken := adminservice.DLQJobToken{
		WorkflowId: workflowID,
		RunId:      runID,
	}
	jobTokenBytes, _ := jobToken.Marshal()
	return &adminservice.PurgeDLQTasksResponse{
		JobToken: jobTokenBytes,
	}, nil
}

func (adh *AdminHandler) MergeDLQTasks(ctx context.Context, request *adminservice.MergeDLQTasksRequest) (*adminservice.MergeDLQTasksResponse, error) {
	if err := validateHistoryDLQKey(request.DlqKey); err != nil {
		return nil, err
	}

	workflowID := adh.getDLQWorkflowID(request.DlqKey)
	client := adh.sdkClientFactory.GetSystemClient()
	run, err := client.ExecuteWorkflow(ctx, sdkclient.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: primitives.DefaultWorkerTaskQueue,
	}, dlq.WorkflowName, dlq.WorkflowParams{
		WorkflowType: dlq.WorkflowTypeMerge,
		MergeParams: dlq.MergeParams{
			Key: dlq.Key{
				TaskCategoryID: int(request.DlqKey.TaskCategory),
				SourceCluster:  request.DlqKey.SourceCluster,
				TargetCluster:  request.DlqKey.TargetCluster,
			},
			MaxMessageID: request.InclusiveMaxTaskMetadata.MessageId,
			BatchSize:    int(request.BatchSize), // Let the workflow code validate and set the default value if needed.
		},
	})
	if err != nil {
		return nil, err
	}
	runID := run.GetRunID()
	jobToken := adminservice.DLQJobToken{
		WorkflowId: workflowID,
		RunId:      runID,
	}
	jobTokenBytes, _ := jobToken.Marshal()
	return &adminservice.MergeDLQTasksResponse{
		JobToken: jobTokenBytes,
	}, nil
}

func (adh *AdminHandler) DescribeDLQJob(ctx context.Context, request *adminservice.DescribeDLQJobRequest) (*adminservice.DescribeDLQJobResponse, error) {
	jt := adminservice.DLQJobToken{}
	err := jt.Unmarshal([]byte(request.JobToken))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidDLQJobToken, err)
	}
	client := adh.sdkClientFactory.GetSystemClient()
	execution, err := client.DescribeWorkflowExecution(ctx, jt.WorkflowId, jt.RunId)
	if err != nil {
		return nil, err
	}
	response, err := client.QueryWorkflow(ctx, jt.WorkflowId, jt.RunId, dlq.QueryTypeProgress)
	if err != nil {
		return nil, err
	}
	var queryResponse dlq.ProgressQueryResponse
	if err = response.Get(&queryResponse); err != nil {
		return nil, err
	}
	var state enumsspb.DLQOperationState
	switch execution.WorkflowExecutionInfo.Status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		state = enumsspb.DLQ_OPERATION_STATE_RUNNING
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		state = enumsspb.DLQ_OPERATION_STATE_COMPLETED
	default:
		state = enumsspb.DLQ_OPERATION_STATE_FAILED
	}
	var opType enumsspb.DLQOperationType
	switch queryResponse.WorkflowType {
	case dlq.WorkflowTypeDelete:
		opType = enumsspb.DLQ_OPERATION_TYPE_PURGE
	case dlq.WorkflowTypeMerge:
		opType = enumsspb.DLQ_OPERATION_TYPE_MERGE
	default:
		return nil, serviceerror.NewInternalf("Invalid DLQ workflow type: %v", opType)
	}
	return &adminservice.DescribeDLQJobResponse{
		DlqKey: &commonspb.HistoryDLQKey{
			TaskCategory:  int32(queryResponse.DlqKey.TaskCategoryID),
			SourceCluster: queryResponse.DlqKey.SourceCluster,
			TargetCluster: queryResponse.DlqKey.TargetCluster,
		},
		OperationType:          opType,
		OperationState:         state,
		MaxMessageId:           queryResponse.MaxMessageIDToProcess,
		LastProcessedMessageId: queryResponse.LastProcessedMessageID,
		MessagesProcessed:      queryResponse.NumberOfMessagesProcessed,
		StartTime:              execution.WorkflowExecutionInfo.StartTime,
		EndTime:                execution.WorkflowExecutionInfo.CloseTime,
	}, nil
}

func (adh *AdminHandler) CancelDLQJob(ctx context.Context, request *adminservice.CancelDLQJobRequest) (*adminservice.CancelDLQJobResponse, error) {
	jt := adminservice.DLQJobToken{}
	err := jt.Unmarshal([]byte(request.JobToken))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidDLQJobToken, err)
	}
	client := adh.sdkClientFactory.GetSystemClient()
	execution, err := client.DescribeWorkflowExecution(ctx, jt.WorkflowId, jt.RunId)
	if err != nil {
		return nil, err
	}
	if execution.WorkflowExecutionInfo.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return &adminservice.CancelDLQJobResponse{Canceled: false}, nil
	}
	err = client.TerminateWorkflow(ctx, jt.WorkflowId, jt.RunId, request.Reason)
	if err != nil {
		return nil, err
	}
	return &adminservice.CancelDLQJobResponse{Canceled: true}, nil
}

// AddTasks just translates the admin service's request proto into a history service request proto and then sends it.
func (adh *AdminHandler) AddTasks(
	ctx context.Context,
	request *adminservice.AddTasksRequest,
) (*adminservice.AddTasksResponse, error) {
	historyTasks := make([]*historyservice.AddTasksRequest_Task, len(request.Tasks))
	for i, task := range request.Tasks {
		historyTasks[i] = &historyservice.AddTasksRequest_Task{
			CategoryId: task.CategoryId,
			Blob:       task.Blob,
		}
	}
	historyServiceRequest := &historyservice.AddTasksRequest{
		ShardId: request.ShardId,
		Tasks:   historyTasks,
	}
	_, err := adh.historyClient.AddTasks(ctx, historyServiceRequest)
	if err != nil {
		return nil, err
	}
	return &adminservice.AddTasksResponse{}, nil
}

func (adh *AdminHandler) ListQueues(
	ctx context.Context,
	request *adminservice.ListQueuesRequest,
) (*adminservice.ListQueuesResponse, error) {
	historyServiceRequest := &historyservice.ListQueuesRequest{
		QueueType:     request.QueueType,
		PageSize:      request.PageSize,
		NextPageToken: request.NextPageToken,
	}
	resp, err := adh.historyClient.ListQueues(ctx, historyServiceRequest)
	if err != nil {
		return nil, err
	}
	queues := make([]*adminservice.ListQueuesResponse_QueueInfo, len(resp.Queues))
	for i, queue := range resp.Queues {
		queues[i] = &adminservice.ListQueuesResponse_QueueInfo{
			QueueName:     queue.QueueName,
			MessageCount:  queue.MessageCount,
			LastMessageId: queue.LastMessageId,
		}
	}
	return &adminservice.ListQueuesResponse{
		Queues:        queues,
		NextPageToken: resp.NextPageToken,
	}, nil
}

func (adh *AdminHandler) SyncWorkflowState(ctx context.Context, request *adminservice.SyncWorkflowStateRequest) (_ *adminservice.SyncWorkflowStateResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	if err := validateExecution(request.Execution); err != nil {
		return nil, err
	}

	res, err := adh.historyClient.SyncWorkflowState(ctx, &historyservice.SyncWorkflowStateRequest{
		NamespaceId:         request.NamespaceId,
		Execution:           request.Execution,
		VersionHistories:    request.VersionHistories,
		VersionedTransition: request.VersionedTransition,
		TargetClusterId:     request.TargetClusterId,
		ArchetypeId:         request.ArchetypeId,
	})
	if err != nil {
		return nil, err
	}
	return &adminservice.SyncWorkflowStateResponse{
		VersionedTransitionArtifact: res.VersionedTransitionArtifact,
	}, nil
}

func (adh *AdminHandler) GenerateLastHistoryReplicationTasks(
	ctx context.Context,
	request *adminservice.GenerateLastHistoryReplicationTasksRequest,
) (_ *adminservice.GenerateLastHistoryReplicationTasksResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	if err := validateExecution(request.Execution); err != nil {
		return nil, err
	}

	namespaceEntry, err := adh.namespaceRegistry.GetNamespace(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	archetypeID, err := adh.validateAndResolveArchetypeID(request.GetArchetype(), request.GetArchetypeId())
	if err != nil {
		return nil, err
	}

	resp, err := adh.historyClient.GenerateLastHistoryReplicationTasks(
		ctx,
		&historyservice.GenerateLastHistoryReplicationTasksRequest{
			NamespaceId:    namespaceEntry.ID().String(),
			Execution:      request.Execution,
			TargetClusters: request.TargetClusters,
			ArchetypeId:    archetypeID,
		},
	)
	if err != nil {
		return nil, err
	}
	return &adminservice.GenerateLastHistoryReplicationTasksResponse{
		StateTransitionCount: resp.StateTransitionCount,
		HistoryLength:        resp.HistoryLength,
	}, nil
}

func (adh *AdminHandler) getDLQWorkflowID(
	key *commonspb.HistoryDLQKey,
) string {
	return fmt.Sprintf(
		"manage-dlq-tasks-%s",
		persistence.GetHistoryTaskQueueName(
			int(key.TaskCategory),
			key.SourceCluster,
			key.TargetCluster,
		),
	)
}

// validateAndResolveArchetypeID validates the archetype and archetypeID fields and returns the resolved archetype ID.
// It performs the following checks:
// 1. If archetypeID is specified (non-zero), validates it's registered in the chasm registry.
// 2. If both archetypeID and archetype are specified, validates they match each other.
// 3. If only archetype is specified, converts it to an ID.
// 4. If neither is specified (archetypeID is zero and archetype is empty), defaults to WorkflowArchetypeID.
func (adh *AdminHandler) validateAndResolveArchetypeID(
	archetype chasm.Archetype,
	archetypeID uint32,
) (chasm.ArchetypeID, error) {
	// If archetypeID is specified, use it
	if archetypeID != chasm.UnspecifiedArchetypeID {
		// Validate that the archetypeID is registered in the chasm registry
		archetypeFqn, ok := adh.chasmRegistry.ComponentFqnByID(archetypeID)
		if !ok {
			return chasm.UnspecifiedArchetypeID, serviceerror.NewInvalidArgumentf(
				"unknown archetype ID: %d", archetypeID)
		}

		// If both archetype and archetypeID are specified, validate they match
		if len(archetype) > 0 && archetype != archetypeFqn {
			return chasm.UnspecifiedArchetypeID, serviceerror.NewInvalidArgumentf(
				"archetype mismatch: archetypeID (%d) does not match archetype name (%s), registered name %s",
				archetypeID, archetype, archetypeFqn)
		}

		return chasm.ArchetypeID(archetypeID), nil
	}

	// If only archetype is specified, convert it to an ID
	if len(archetype) == 0 {
		// For backwards compatibility, default to Workflow
		return chasm.WorkflowArchetypeID, nil
	}

	archetypeID, ok := adh.chasmRegistry.ComponentIDByFqn(archetype)
	if !ok {
		return chasm.UnspecifiedArchetypeID, serviceerror.NewInvalidArgumentf("unknown archetype: %s", archetype)
	}
	return archetypeID, nil
}

func validateHistoryDLQKey(
	key *commonspb.HistoryDLQKey,
) error {
	if len(key.SourceCluster) == 0 {
		return errSourceClusterNotSet
	}

	if len(key.TargetCluster) == 0 {
		return errTargetClusterNotSet
	}

	// history service is responsible for validating
	// categoryID using task category registry

	return nil
}

func convertClusterReplicationConfigToProto(
	input []string,
) []*replicationpb.ClusterReplicationConfig {
	output := make([]*replicationpb.ClusterReplicationConfig, 0, len(input))
	for _, clusterName := range input {
		output = append(output, &replicationpb.ClusterReplicationConfig{ClusterName: clusterName})
	}
	return output
}

func convertFailoverHistoryToReplicationProto(
	failoverHistoy []*persistencespb.FailoverStatus,
) []*replicationpb.FailoverStatus {
	var replicationProto []*replicationpb.FailoverStatus
	for _, failoverStatus := range failoverHistoy {
		replicationProto = append(replicationProto, &replicationpb.FailoverStatus{
			FailoverTime:    failoverStatus.GetFailoverTime(),
			FailoverVersion: failoverStatus.GetFailoverVersion(),
		})
	}

	return replicationProto
}

func (adh *AdminHandler) MigrateSchedule(ctx context.Context, request *adminservice.MigrateScheduleRequest) (_ *adminservice.MigrateScheduleResponse, retErr error) {
	defer log.CapturePanic(adh.logger, &retErr)
	if request == nil {
		return nil, errRequestNotSet
	}
	if request.GetNamespace() == "" {
		return nil, errNamespaceNotSet
	}
	if request.GetScheduleId() == "" {
		return nil, errScheduleIDNotSet
	}
	if request.GetTarget() == adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_UNSPECIFIED {
		return nil, errMigrationTargetNotSet
	}
	if request.GetIdentity() == "" {
		return nil, errIdentityNotSet
	}

	namespaceID, err := adh.namespaceRegistry.GetNamespaceID(namespace.Name(request.GetNamespace()))
	if err != nil {
		return nil, err
	}

	switch request.GetTarget() {
	case adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_CHASM:
		return adh.migrateScheduleToChasm(ctx, request, namespaceID.String())
	case adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_WORKFLOW:
		return adh.migrateScheduleToWorkflow(ctx, request, namespaceID.String())
	default:
		return nil, serviceerror.NewInvalidArgumentf("unknown migration target: %v", request.GetTarget())
	}
}

// The first byte of a WCI list page token is the phase: CHASM, then the workflow backend.
const (
	wciListPhaseCHASM    byte = 0
	wciListPhaseWorkflow byte = 1
)

// wciListWorkflowMaxPageSize bounds the workflow phase, which describes each row on history in turn.
const wciListWorkflowMaxPageSize = 100

// ListWorkerControllerInstances lists running WCIs on both backends: CHASM, then the workflow. A custom query uses
// the WCI search attributes, so it lists CHASM only.
func (adh *AdminHandler) ListWorkerControllerInstances(
	ctx context.Context,
	request *adminservice.ListWorkerControllerInstancesRequest,
) (_ *adminservice.ListWorkerControllerInstancesResponse, retErr error) {
	defer log.CapturePanic(adh.logger, &retErr)
	if request == nil {
		return nil, errRequestNotSet
	}
	if request.GetNamespace() == "" {
		return nil, errNamespaceNotSet
	}
	pageSize := int(request.GetPageSize())
	if maxPageSize := adh.config.VisibilityMaxPageSize(request.GetNamespace()); pageSize <= 0 || pageSize > maxPageSize {
		pageSize = maxPageSize
	}
	phase, token := wciListPhaseCHASM, []byte(nil)
	if t := request.GetNextPageToken(); len(t) > 0 {
		phase, token = t[0], t[1:]
		if len(token) == 0 {
			token = nil
		}
	}
	if phase == wciListPhaseWorkflow {
		return adh.listWorkflowWorkerControllerInstances(ctx, request.GetNamespace(), min(pageSize, wciListWorkflowMaxPageSize), token)
	}

	query := request.GetQuery()
	if query == "" {
		query = workercontroller.RunningListQuery
	}
	resp, err := chasm.ListExecutions[*workercontroller.WorkerControllerInstance, *workercontrollerpb.WorkerControllerInstanceMemo](ctx, &chasm.ListExecutionsRequest{
		NamespaceName: request.GetNamespace(),
		Query:         query,
		PageSize:      pageSize,
		NextPageToken: token,
	})
	if err != nil {
		return nil, err
	}
	instances := make([]*adminservice.ListWorkerControllerInstancesResponse_Instance, len(resp.Executions))
	for i, ex := range resp.Executions {
		sa := ex.ChasmSearchAttributes
		status, _ := chasm.SearchAttributeValue(sa, workercontroller.StatusSearchAttribute)
		validation, _ := chasm.SearchAttributeValue(sa, workercontroller.ValidationStatusSearchAttribute)
		providers, _ := chasm.SearchAttributeValue(sa, workercontroller.ComputeProvidersSearchAttribute)
		deploymentName, _ := chasm.SearchAttributeValue(sa, workercontroller.DeploymentNameSearchAttribute)
		deploymentVersion, _ := chasm.SearchAttributeValue(sa, workercontroller.DeploymentVersionSearchAttribute)
		instance := &adminservice.ListWorkerControllerInstancesResponse_Instance{
			InstanceId:           ex.BusinessID,
			RunId:                ex.RunID,
			Status:               status,
			ValidationStatus:     validation,
			ComputeProviders:     providers,
			DeploymentName:       deploymentName,
			DeploymentVersion:    deploymentVersion,
			StartTime:            timestamppb.New(ex.StartTime),
			StateTransitionCount: ex.StateTransitionCount,
			CreateTime:           ex.ChasmMemo.GetCreateTime(),
			LastUpdateTime:       ex.ChasmMemo.GetLastUpdateTime(),
			Backend:              wciBackendCHASM,
		}
		// chasm.ListExecutions turns a missing close time into the Unix epoch.
		if !ex.CloseTime.IsZero() && ex.CloseTime.Unix() != 0 {
			instance.CloseTime = timestamppb.New(ex.CloseTime)
		}
		instances[i] = instance
	}
	var next []byte
	switch {
	case len(resp.NextPageToken) > 0:
		next = append([]byte{wciListPhaseCHASM}, resp.NextPageToken...)
	case request.GetQuery() == "":
		next = []byte{wciListPhaseWorkflow}
	default:
	}
	return &adminservice.ListWorkerControllerInstancesResponse{Instances: instances, NextPageToken: next}, nil
}

const (
	wciBackendCHASM    = "chasm"
	wciBackendWorkflow = "workflow"
)

// listWorkflowWorkerControllerInstances lists running WCI workflows. One whose WCI is running on CHASM is mid-handover
// and already listed there; one migrating to the workflow isn't, so it stays.
func (adh *AdminHandler) listWorkflowWorkerControllerInstances(
	ctx context.Context,
	namespaceName string,
	pageSize int,
	token []byte,
) (*adminservice.ListWorkerControllerInstancesResponse, error) {
	nsEntry, err := adh.namespaceRegistry.GetNamespace(namespace.Name(namespaceName))
	if err != nil {
		return nil, err
	}
	resp, err := adh.visibilityMgr.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID:   nsEntry.ID(),
		Namespace:     nsEntry.Name(),
		PageSize:      pageSize,
		NextPageToken: token,
		Query:         wciiface.WorkerControllerInstanceVisibilityBaseListQuery,
	})
	if err != nil {
		return nil, err
	}
	var instances []*adminservice.ListWorkerControllerInstancesResponse_Instance
	for _, ex := range resp.Executions {
		instanceID := ex.GetExecution().GetWorkflowId()
		if wciclient.IsSessionWorkerControllerInstanceWorkflowID(instanceID) {
			continue
		}
		onCHASM, err := adh.wciRunningOnCHASM(ctx, nsEntry.ID().String(), instanceID)
		if err != nil {
			return nil, err
		}
		if onCHASM {
			continue
		}
		instance := &adminservice.ListWorkerControllerInstancesResponse_Instance{
			InstanceId:           instanceID,
			RunId:                ex.GetExecution().GetRunId(),
			Status:               workercontroller.StatusRunning,
			StartTime:            ex.GetStartTime(),
			StateTransitionCount: ex.GetStateTransitionCount(),
			Backend:              wciBackendWorkflow,
		}
		// The memo is set shortly after the run starts.
		if memo, err := wciiface.DecodeWorkerControllerInstanceMemo(ex.GetMemo()); err == nil {
			instance.DeploymentName = memo.DeploymentName
			instance.DeploymentVersion = memo.DeploymentName + ":" + memo.BuildId
			instance.CreateTime = memo.CreateTime
		}
		instances = append(instances, instance)
	}
	var next []byte
	if len(resp.NextPageToken) > 0 {
		next = append([]byte{wciListPhaseWorkflow}, resp.NextPageToken...)
	}
	return &adminservice.ListWorkerControllerInstancesResponse{Instances: instances, NextPageToken: next}, nil
}

func (adh *AdminHandler) wciRunningOnCHASM(ctx context.Context, namespaceID, instanceID string) (bool, error) {
	resp, err := adh.wciClient.DescribeWorkerControllerInstance(ctx, &workercontrollerpb.DescribeWorkerControllerInstanceRequest{
		NamespaceId: namespaceID,
		InstanceId:  instanceID,
	})
	if err == nil {
		return resp.GetStatus() == workercontroller.StatusRunning, nil
	}
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return false, nil
	}
	// ErrClosed crosses gRPC as a plain FailedPrecondition.
	if precondition, ok := errors.AsType[*serviceerror.FailedPrecondition](err); ok && strings.Contains(precondition.Message, workercontroller.ErrClosed.Error()) {
		return false, nil
	}
	return false, err
}

func (adh *AdminHandler) migrateScheduleToChasm(
	ctx context.Context,
	request *adminservice.MigrateScheduleRequest,
	namespaceID string,
) (*adminservice.MigrateScheduleResponse, error) {
	workflowID := scheduler.WorkflowIDPrefix + request.GetScheduleId()

	_, err := adh.historyClient.SignalWorkflowExecution(ctx,
		&historyservice.SignalWorkflowExecutionRequest{
			NamespaceId: namespaceID,
			SignalRequest: &workflowservice.SignalWorkflowExecutionRequest{
				Namespace:         request.Namespace,
				WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: workflowID},
				SignalName:        scheduler.SignalNameMigrateToChasm,
				Identity:          request.Identity,
				RequestId:         request.RequestId,
			},
		},
	)
	if err != nil {
		return nil, err
	}
	return &adminservice.MigrateScheduleResponse{}, nil
}

func (adh *AdminHandler) migrateScheduleToWorkflow(
	ctx context.Context,
	request *adminservice.MigrateScheduleRequest,
	namespaceID string,
) (*adminservice.MigrateScheduleResponse, error) {
	workflowID := scheduler.WorkflowIDPrefix + request.GetScheduleId()
	descResp, err := adh.historyClient.DescribeWorkflowExecution(ctx, &historyservice.DescribeWorkflowExecutionRequest{
		NamespaceId: namespaceID,
		Request: &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: request.GetNamespace(),
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: workflowID,
			},
		},
	})
	info := descResp.GetWorkflowExecutionInfo()
	switch {
	case err != nil && !common.IsNotFoundError(err):
		return nil, err
	case common.IsNotFoundError(err) || info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		// A closed workflow does not occupy the V1 ID: the create path only treats
		// RUNNING workflows as occupying it (isRealSchedulerInV1KeySpace), and an
		// expired sentinel completes rather than disappearing, staying describable
		// for the namespace's whole retention period. Blocking on it here would
		// stall rollback for days instead of the 15 minutes a sentinel reserves.
	case info.GetType().GetName() == dummy.DummyWFTypeName:
		startTime := info.GetStartTime().AsTime()
		adh.logger.Warn(
			"schedule migration to workflow blocked by workflow sentinel",
			tag.ScheduleID(request.GetScheduleId()),
			tag.Duration("sentinel-idle-time", max(time.Until(startTime.Add(chasmscheduler.SentinelIdleTime)), 0)),
			// Age disambiguates a sentinel still inside its idle window from one
			// running past it (idle-time reads 0s in both cases).
			tag.Duration("sentinel-age", time.Since(startTime)),
		)
		return nil, chasmscheduler.ErrSentinelBlocked
	default:
		adh.logger.Warn(
			"schedule migration to workflow found existing workflow",
			tag.ScheduleID(request.GetScheduleId()),
			tag.WorkflowType(info.GetType().GetName()),
		)
	}

	_, err = adh.schedulerClient.MigrateToWorkflow(ctx,
		&schedulerpb.MigrateToWorkflowRequest{
			NamespaceId: namespaceID,
			ScheduleId:  request.GetScheduleId(),
			Identity:    request.GetIdentity(),
			RequestId:   request.GetRequestId(),
		},
	)
	if err != nil {
		return nil, err
	}
	return &adminservice.MigrateScheduleResponse{}, nil
}

func (adh *AdminHandler) ListExecutions(
	ctx context.Context,
	request *adminservice.ListExecutionsRequest,
) (_ *adminservice.ListExecutionsResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	pageSize := request.GetPageSize()
	maxPageSize := int32(adh.config.VisibilityMaxPageSize(request.GetNamespace()))
	if pageSize <= 0 || pageSize > maxPageSize {
		request.PageSize = maxPageSize
	}

	return adh.visibilityMgr.AdminListExecutions(ctx, request)
}

func (adh *AdminHandler) CountExecutions(
	ctx context.Context,
	request *adminservice.CountExecutionsRequest,
) (_ *adminservice.CountExecutionsResponse, retError error) {
	defer log.CapturePanic(adh.logger, &retError)

	if request == nil {
		return nil, errRequestNotSet
	}

	return adh.visibilityMgr.AdminCountExecutions(ctx, request)
}
