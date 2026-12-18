//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination replication_task_handler_mock.go

package nsreplication

import (
	"context"

	otellog "go.opentelemetry.io/otel/log"
	enumspb "go.temporal.io/api/enums/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/common/wideevents"
	"go.temporal.io/testx/failpoint"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
	"google.golang.org/protobuf/proto"
)

var NamespaceReplicationTaskInterceptor = testonlyfailpoint.NewValueKey[func(context.Context, *replicationspb.NamespaceTaskAttributes, func() error) error]("namespace.replication.task_interceptor", "Intercept an incoming namespace replication task.")

var (
	// ErrEmptyNamespaceReplicationTask is the error to indicate empty replication task
	ErrEmptyNamespaceReplicationTask = serviceerror.NewInvalidArgument("empty namespace replication task")
	// ErrInvalidNamespaceOperation is the error to indicate empty namespace operation attribute
	ErrInvalidNamespaceOperation = serviceerror.NewInvalidArgument("invalid namespace operation attribute")
	// ErrInvalidNamespaceID is the error to indicate empty rID attribute
	ErrInvalidNamespaceID = serviceerror.NewInvalidArgument("invalid namespace ID attribute")
	// ErrInvalidNamespaceInfo is the error to indicate empty info attribute
	ErrInvalidNamespaceInfo = serviceerror.NewInvalidArgument("invalid namespace info attribute")
	// ErrInvalidNamespaceConfig is the error to indicate empty config attribute
	ErrInvalidNamespaceConfig = serviceerror.NewInvalidArgument("invalid namespace config attribute")
	// ErrInvalidNamespaceReplicationConfig is the error to indicate empty replication config attribute
	ErrInvalidNamespaceReplicationConfig = serviceerror.NewInvalidArgument("invalid namespace replication config attribute")
	// ErrInvalidNamespaceConfigVersion is the error to indicate empty config version attribute
	ErrInvalidNamespaceConfigVersion = serviceerror.NewInvalidArgument("invalid namespace config version attribute")
	// ErrInvalidNamespaceFailoverVersion is the error to indicate empty failover version attribute
	ErrInvalidNamespaceFailoverVersion = serviceerror.NewInvalidArgument("invalid namespace failover version attribute")
	// ErrInvalidNamespaceState is the error to indicate invalid namespace state
	ErrInvalidNamespaceState = serviceerror.NewInvalidArgument("invalid namespace state attribute")
	// ErrNameUUIDCollision is the error to indicate namespace name / UUID collision
	ErrNameUUIDCollision = serviceerror.NewInvalidArgument("namespace replication encountered name / UUID collision")
)

// NOTE: the counterpart of namespace replication transmission logic is in service/frontend package

type (
	// ApplyOutcome reports how a namespace mutation affected receiver state.
	ApplyOutcome int

	// TaskExecutor is the interface for executing namespace replication tasks
	TaskExecutor interface {
		Execute(ctx context.Context, task *replicationspb.NamespaceTaskAttributes) error
	}

	// MutationTaskExecutor applies namespace mutations and reports the receiver outcome.
	MutationTaskExecutor interface {
		ExecuteWithOutcome(ctx context.Context, task *replicationspb.NamespaceTaskAttributes, options MutationApplyOptions) (ApplyOutcome, error)
	}

	// MutationApplyOptions controls how a receiver applies a namespace mutation.
	// The zero value preserves ordinary replication behavior.
	MutationApplyOptions struct {
		// Admission controls processing when the namespace does not exist locally.
		Admission AdmissionOptions
		// OperatorRepair preserves receiver-local configuration and checks namespace
		// identity before updating an existing snapshot.
		OperatorRepair bool
	}

	// TaskExecutorOption configures a namespace replication task executor.
	TaskExecutorOption func(*taskExecutorImpl)

	taskExecutorImpl struct {
		currentCluster               string
		metadataManager              persistence.MetadataManager
		dataMerger                   MutationDataMerger
		admitter                     NamespaceReplicationAdmitter
		logger                       log.Logger
		metricsHandler               metrics.Handler
		eventLogger                  otellog.Logger
		emitNamespaceLifecycleEvents dynamicconfig.BoolPropertyFn
		failpointRegistry            *failpoint.Registry
		repairPolicy                 RepairPolicy
	}
)

// noLocalConfigVersion is the config version a data merger sees for a namespace
// this cluster does not have yet, lower than any real one.
const noLocalConfigVersion int64 = -1

const (
	ApplyOutcomeUnspecified ApplyOutcome = iota
	ApplyOutcomeCreated
	ApplyOutcomeApplied
	ApplyOutcomeNoOpStale
	ApplyOutcomeDuplicate
	ApplyOutcomeNotAdmitted
)

// NewTaskExecutor creates a new instance of namespace replicator
func NewTaskExecutor[R testhooks.RegistryInput](
	currentCluster string,
	metadataManagerV2 persistence.MetadataManager,
	dataMerger NamespaceDataMerger,
	admitter NamespaceReplicationAdmitter,
	logger log.Logger,
	registryInput R,
	options ...TaskExecutorOption,
) TaskExecutor {
	var failpointRegistry *failpoint.Registry
	if testhooks.Enabled {
		failpointRegistry = testhooks.RegistryOf(registryInput)
	}
	return newTaskExecutor(
		currentCluster,
		metadataManagerV2,
		NewDefaultMutationDataMerger(dataMerger),
		admitter,
		logger,
		failpointRegistry,
		options...,
	)
}

// NewMutationTaskExecutor creates a namespace mutation executor that reports apply outcomes.
func NewMutationTaskExecutor(
	currentCluster string,
	metadataManagerV2 persistence.MetadataManager,
	dataMerger MutationDataMerger,
	admitter NamespaceReplicationAdmitter,
	logger log.Logger,
	failpointRegistry *failpoint.Registry,
	options ...TaskExecutorOption,
) MutationTaskExecutor {
	return newTaskExecutor(
		currentCluster,
		metadataManagerV2,
		dataMerger,
		admitter,
		logger,
		failpointRegistry,
		options...,
	)
}

func newTaskExecutor(
	currentCluster string,
	metadataManagerV2 persistence.MetadataManager,
	dataMerger MutationDataMerger,
	admitter NamespaceReplicationAdmitter,
	logger log.Logger,
	failpointRegistry *failpoint.Registry,
	options ...TaskExecutorOption,
) *taskExecutorImpl {
	executor := &taskExecutorImpl{
		currentCluster:    currentCluster,
		metadataManager:   metadataManagerV2,
		dataMerger:        dataMerger,
		admitter:          admitter,
		logger:            logger,
		failpointRegistry: failpointRegistry,
	}
	for _, option := range options {
		option(executor)
	}
	return executor
}

// WithNamespaceReplicationMetrics configures namespace replication outcome metrics.
func WithNamespaceReplicationMetrics(metricsHandler metrics.Handler) TaskExecutorOption {
	return func(executor *taskExecutorImpl) {
		executor.metricsHandler = metricsHandler
	}
}

// WithNamespaceReplicationLifecycleEvents configures processed lifecycle event emission.
func WithNamespaceReplicationLifecycleEvents(
	eventLogger otellog.Logger,
	emitNamespaceLifecycleEvents dynamicconfig.BoolPropertyFn,
) TaskExecutorOption {
	return func(executor *taskExecutorImpl) {
		executor.eventLogger = eventLogger
		executor.emitNamespaceLifecycleEvents = emitNamespaceLifecycleEvents
	}
}

// WithOperatorRepairPolicy checks operator repairs of an existing namespace
// against the stored namespace, not only the payload: a payload can omit what
// the policy looks for.
func WithOperatorRepairPolicy(policy RepairPolicy) TaskExecutorOption {
	return func(executor *taskExecutorImpl) {
		executor.repairPolicy = policy
	}
}

// Execute handles receiving of the namespace replication task
func (h *taskExecutorImpl) Execute(
	ctx context.Context,
	task *replicationspb.NamespaceTaskAttributes,
) error {
	if err := h.validateNamespaceReplicationTask(task); err != nil {
		return err
	}
	execute := func() error {
		outcome, err := h.executeValidatedTask(ctx, task, MutationApplyOptions{})
		if err == nil && outcome == ApplyOutcomeDuplicate {
			h.observeDuplicate(ctx, task)
		}
		return err
	}
	if testonlyfailpoint.Enabled {
		hook, ok := NamespaceReplicationTaskInterceptor.Execute(ctx, h.failpointRegistry, failpointscope.NamespaceName.Is(namespace.Name(task.GetInfo().GetName())))
		if ok {
			return hook(ctx, task, execute)
		}
	}
	return execute()
}

// ExecuteWithOutcome applies a receiver mutation without the legacy queue test
// interceptor and returns the state effect of the successful attempt. A stale
// no-op does not rule out a committed write from an earlier ambiguous attempt.
func (h *taskExecutorImpl) ExecuteWithOutcome(
	ctx context.Context,
	task *replicationspb.NamespaceTaskAttributes,
	options MutationApplyOptions,
) (ApplyOutcome, error) {
	if err := h.validateNamespaceReplicationTask(task); err != nil {
		return ApplyOutcomeUnspecified, err
	}
	outcome, err := h.executeValidatedTask(ctx, task, options)
	if err == nil && outcome == ApplyOutcomeDuplicate && task.GetNamespaceOperation() == enumsspb.NAMESPACE_OPERATION_UPDATE {
		// An UPDATE can lose a missing-row CREATE race to an older snapshot.
		// Retry through apply-if-higher before acknowledging the newer update.
		return ApplyOutcomeUnspecified, serviceerror.NewUnavailable("namespace created concurrently; retry namespace update")
	}
	if err == nil && outcome == ApplyOutcomeDuplicate {
		h.observeDuplicate(ctx, task)
	}
	return outcome, err
}

func (h *taskExecutorImpl) observeDuplicate(ctx context.Context, task *replicationspb.NamespaceTaskAttributes) {
	h.recordOutcome(ctx, task, metricsOutcomeNoChange)
	h.emitNamespaceReplicationProcessed(ctx, wideevents.NamespaceReplicationOutcomeDuplicate, nil, nil, nil)
}

func (h *taskExecutorImpl) executeValidatedTask(
	ctx context.Context,
	task *replicationspb.NamespaceTaskAttributes,
	options MutationApplyOptions,
) (ApplyOutcome, error) {
	if shouldProcess, err := h.shouldProcessTask(ctx, task, options.Admission); !shouldProcess || err != nil {
		if !shouldProcess && err == nil {
			h.recordOutcome(ctx, task, metricsOutcomeNotAdmitted)
			h.emitNamespaceReplicationProcessed(
				ctx,
				wideevents.NamespaceReplicationOutcomeNotAdmitted,
				nil,
				nil,
				nil,
			)
		}
		if err != nil {
			return ApplyOutcomeUnspecified, err
		}
		return ApplyOutcomeNotAdmitted, nil
	}

	switch task.GetNamespaceOperation() {
	case enumsspb.NAMESPACE_OPERATION_CREATE:
		return h.handleNamespaceCreationReplicationTask(ctx, task)
	case enumsspb.NAMESPACE_OPERATION_UPDATE:
		return h.handleNamespaceUpdateReplicationTask(ctx, task, options)
	default:
		return ApplyOutcomeUnspecified, ErrInvalidNamespaceOperation
	}
}

func (h *taskExecutorImpl) shouldProcessTask(ctx context.Context, task *replicationspb.NamespaceTaskAttributes, options AdmissionOptions) (bool, error) {
	resp, err := h.metadataManager.GetNamespace(ctx, &persistence.GetNamespaceRequest{
		Name: task.Info.GetName(),
	})
	switch err.(type) {
	case nil:
		if resp.Namespace.Info.Id != task.GetId() {
			h.logger.Error(
				"namespace replication encountered UUID collision processing namespace replication task",
				tag.WorkflowNamespaceID(resp.Namespace.Info.Id),
				tag.String("Task Namespace Id", task.GetId()),
				tag.String("Task Namespace Info Id", task.Info.GetId()))
			return false, ErrNameUUIDCollision
		}
		if !resp.IsGlobalNamespace {
			h.logger.Warn(
				"Namespace replication task skipped because namespace is local",
				tag.WorkflowNamespaceID(resp.Namespace.Info.Id),
				tag.WorkflowNamespace(resp.Namespace.Info.Name),
				tag.String("namespace-operation", task.GetNamespaceOperation().String()),
			)
			return false, nil
		}

		return true, nil
	case *serviceerror.NamespaceNotFound:
		if options.Membership == UseSourceMembership {
			return true, nil
		}
		return h.admitter.Admit(ctx, h.currentCluster, task, options), nil
	default:
		// return the original err
		return false, err
	}
}

// handleNamespaceCreationReplicationTask handles the namespace creation replication task
func (h *taskExecutorImpl) handleNamespaceCreationReplicationTask(
	ctx context.Context,
	task *replicationspb.NamespaceTaskAttributes,
) (ApplyOutcome, error) {
	// task already validated
	err := h.validateNamespaceStatus(task.Info.State)
	if err != nil {
		return ApplyOutcomeUnspecified, err
	}

	// Nothing is local yet, but the data merger still runs so a deployment can
	// normalize the data this cluster adopts.
	data := task.Info.GetData()
	merged, dataMerged := h.dataMerger.MergeMutationData(
		namespace.ID(task.GetId()),
		namespace.Name(task.Info.GetName()),
		nil,
		data,
		noLocalConfigVersion,
		task.GetConfigVersion(),
	)
	if dataMerged {
		data = merged
	}

	request := &persistence.CreateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info: &persistencespb.NamespaceInfo{
				Id:          task.GetId(),
				Name:        task.Info.GetName(),
				State:       task.Info.GetState(),
				Description: task.Info.GetDescription(),
				Owner:       task.Info.GetOwnerEmail(),
				Data:        data,
				RestoreInfo: task.GetRestoreInfo(),
			},
			Config: &persistencespb.NamespaceConfig{
				Retention:                    task.Config.GetWorkflowExecutionRetentionTtl(),
				BadBinaries:                  task.Config.GetBadBinaries(),
				HistoryArchivalState:         task.Config.GetHistoryArchivalState(),
				HistoryArchivalUri:           task.Config.GetHistoryArchivalUri(),
				VisibilityArchivalState:      task.Config.GetVisibilityArchivalState(),
				VisibilityArchivalUri:        task.Config.GetVisibilityArchivalUri(),
				CustomSearchAttributeAliases: task.Config.GetCustomSearchAttributeAliases(),
			},
			ReplicationConfig: &persistencespb.NamespaceReplicationConfig{
				ActiveClusterName: task.ReplicationConfig.GetActiveClusterName(),
				Clusters:          ConvertClusterReplicationConfigFromProto(task.ReplicationConfig.Clusters),
				State:             task.ReplicationConfig.GetState(),
				FailoverHistory:   ConvertFailoverHistoryToPersistenceProto(task.GetFailoverHistory()),
			},
			ConfigVersion:   task.GetConfigVersion(),
			FailoverVersion: task.GetFailoverVersion(),
		},
		IsGlobalNamespace: true, // local namespace will not be replicated
	}

	_, err = h.metadataManager.CreateNamespace(ctx, request)
	if err != nil {
		// SQL and Cassandra handle namespace UUID collision differently
		// here, whenever seeing a error replicating a namespace
		// do a check if there is a name / UUID collision

		recordExists := true
		resp, getErr := h.metadataManager.GetNamespace(ctx, &persistence.GetNamespaceRequest{
			Name: task.Info.GetName(),
		})
		switch getErr.(type) {
		case nil:
			if resp.Namespace.Info.Id != task.GetId() {
				h.logger.Error("namespace replication encountered UUID collision during NamespaceCreationReplicationTask",
					tag.WorkflowNamespaceID(resp.Namespace.Info.Id),
					tag.String("Task Namespace Id", task.GetId()),
					tag.String("Task Namespace Info Id", task.Info.GetId()),
					tag.Error(err))
				return ApplyOutcomeUnspecified, ErrNameUUIDCollision
			}
		case *serviceerror.NamespaceNotFound:
			// no check is necessary
			recordExists = false
		default:
			// return the original err
			h.logger.Error(
				"namespace replication encountered error during NamespaceCreationReplicationTask",
				tag.WorkflowNamespace(task.Info.GetName()),
				tag.WorkflowNamespaceID(task.Info.GetId()),
				tag.Error(err))
			return ApplyOutcomeUnspecified, err
		}

		resp, getErr = h.metadataManager.GetNamespace(ctx, &persistence.GetNamespaceRequest{
			ID: task.GetId(),
		})
		switch getErr.(type) {
		case nil:
			if resp.Namespace.Info.Name != task.Info.GetName() {
				h.logger.Error(
					"namespace replication encountered name collision during NamespaceCreationReplicationTask",
					tag.WorkflowNamespace(resp.Namespace.Info.Name),
					tag.String("Task Namespace Name", task.Info.GetName()),
					tag.Error(err))
				return ApplyOutcomeUnspecified, ErrNameUUIDCollision
			}
		case *serviceerror.NamespaceNotFound:
			// no check is necessary
			recordExists = false
		default:
			// return the original err
			return ApplyOutcomeUnspecified, err
		}

		if recordExists {
			// name -> id & id -> name check pass, this is duplication request
			return ApplyOutcomeDuplicate, nil
		}
		return ApplyOutcomeUnspecified, err
	}

	h.recordOutcome(ctx, task, metricsOutcomeApplied)
	h.emitNamespaceReplicationProcessed(
		ctx,
		wideevents.NamespaceReplicationOutcomeCreated,
		nil,
		request,
		nil,
	)
	return ApplyOutcomeCreated, nil
}

// handleNamespaceUpdateReplicationTask handles the namespace update replication task
func (h *taskExecutorImpl) handleNamespaceUpdateReplicationTask(
	ctx context.Context,
	task *replicationspb.NamespaceTaskAttributes,
	options MutationApplyOptions,
) (ApplyOutcome, error) {
	// task already validated
	err := h.validateNamespaceStatus(task.Info.State)
	if err != nil {
		return ApplyOutcomeUnspecified, err
	}

	// first we need to get the current notification version since we need to it for conditional update
	metadata, err := h.metadataManager.GetMetadata(ctx)
	if err != nil {
		return ApplyOutcomeUnspecified, err
	}
	notificationVersion := metadata.NotificationVersion

	// plus, we need to check whether the config version is <= the config version set in the input
	// plus, we need to check whether the failover version is <= the failover version set in the input
	resp, err := h.metadataManager.GetNamespace(ctx, &persistence.GetNamespaceRequest{
		Name: task.Info.GetName(),
	})
	if err != nil {
		if _, isNotFound := err.(*serviceerror.NamespaceNotFound); isNotFound {
			// this can happen if the create namespace replication task is to processed.
			// e.g. new cluster which does not have anything
			return h.handleNamespaceCreationReplicationTask(ctx, task)
		}
		return ApplyOutcomeUnspecified, err
	}
	localNamespacePreMutation := h.cloneLocalNamespaceForReplicationEvent(ctx, resp.Namespace)

	recordUpdated := false
	if options.OperatorRepair && resp.Namespace.GetInfo().GetId() != task.GetId() {
		return ApplyOutcomeUnspecified, ErrNameUUIDCollision
	}
	if options.OperatorRepair && h.repairPolicy != nil {
		// The update below is conditional on the notification version read before
		// this namespace, so a namespace that changes after this check fails the
		// write, and the retry checks it again.
		info := resp.Namespace.GetInfo()
		if err := h.repairPolicy(ctx, info.GetId(), info.GetName(), info.GetData()); err != nil {
			return ApplyOutcomeUnspecified, err
		}
	}
	request := &persistence.UpdateNamespaceRequest{
		Namespace:           resp.Namespace,
		NotificationVersion: notificationVersion,
		IsGlobalNamespace:   resp.IsGlobalNamespace,
	}

	mergedData, dataMerged := h.dataMerger.MergeMutationData(
		namespace.ID(task.GetId()),
		namespace.Name(task.GetInfo().GetName()),
		resp.Namespace.Info.Data,
		task.Info.Data,
		resp.Namespace.ConfigVersion,
		task.GetConfigVersion(),
	)
	if dataMerged {
		recordUpdated = true
		request.Namespace.Info.Data = mergedData
	}

	if resp.Namespace.ConfigVersion < task.GetConfigVersion() {
		recordUpdated = true
		// Use merged data if available, otherwise use task data
		data := task.Info.Data
		if dataMerged {
			data = mergedData
		}
		request.Namespace.Info = &persistencespb.NamespaceInfo{
			Id:          task.GetId(),
			Name:        task.Info.GetName(),
			State:       task.Info.GetState(),
			Description: task.Info.GetDescription(),
			Owner:       task.Info.GetOwnerEmail(),
			Data:        data,
			RestoreInfo: task.GetRestoreInfo(),
		}
		config := &persistencespb.NamespaceConfig{}
		if options.OperatorRepair && request.Namespace.Config != nil {
			// Repair changes replicated fields without clearing receiver-local config,
			// including when preparing the active source's config version.
			config = proto.CloneOf(request.Namespace.Config)
		}
		config.Retention = task.Config.GetWorkflowExecutionRetentionTtl()
		config.HistoryArchivalState = task.Config.GetHistoryArchivalState()
		config.HistoryArchivalUri = task.Config.GetHistoryArchivalUri()
		config.VisibilityArchivalState = task.Config.GetVisibilityArchivalState()
		config.VisibilityArchivalUri = task.Config.GetVisibilityArchivalUri()
		config.CustomSearchAttributeAliases = task.Config.GetCustomSearchAttributeAliases()
		request.Namespace.Config = config
		request.Namespace.Config.BadBinaries = task.Config.GetBadBinaries()
		request.Namespace.ReplicationConfig.Clusters = ConvertClusterReplicationConfigFromProto(task.ReplicationConfig.Clusters)
		request.Namespace.ConfigVersion = task.GetConfigVersion()
	}
	if resp.Namespace.FailoverVersion < task.GetFailoverVersion() {
		recordUpdated = true
		// Source-local ramps must not survive an active-cluster change.
		if resp.Namespace.ReplicationConfig.GetActiveClusterName() != task.ReplicationConfig.GetActiveClusterName() {
			request.Namespace.ReplicationConfig.ClusterReplicationRamps = nil
		}
		request.Namespace.ReplicationConfig.ActiveClusterName = task.ReplicationConfig.GetActiveClusterName()
		request.Namespace.ReplicationConfig.State = task.ReplicationConfig.GetState()
		request.Namespace.FailoverVersion = task.GetFailoverVersion()
		request.Namespace.FailoverNotificationVersion = notificationVersion
		request.Namespace.ReplicationConfig.FailoverHistory = ConvertFailoverHistoryToPersistenceProto(task.GetFailoverHistory())
	}

	if !recordUpdated {
		h.recordOutcome(ctx, task, metricsOutcomeNoChange)
		if localNamespacePreMutation != nil {
			h.emitNamespaceReplicationProcessed(
				ctx,
				wideevents.NamespaceReplicationOutcomeNoChange,
				localNamespacePreMutation,
				nil,
				nil,
			)
		}
		return ApplyOutcomeNoOpStale, nil
	}

	if err := h.metadataManager.UpdateNamespace(ctx, request); err != nil {
		return ApplyOutcomeUnspecified, err
	}
	h.recordOutcome(ctx, task, metricsOutcomeApplied)
	if localNamespacePreMutation != nil {
		h.emitNamespaceReplicationProcessed(
			ctx,
			wideevents.NamespaceReplicationOutcomeUpdated,
			localNamespacePreMutation,
			nil,
			request,
		)
	}
	return ApplyOutcomeApplied, nil
}

func (h *taskExecutorImpl) recordOutcome(
	ctx context.Context,
	task *replicationspb.NamespaceTaskAttributes,
	outcome string,
) {
	var telemetryPanic error
	defer log.CapturePanic(h.logger, &telemetryPanic)
	recordOutcome(ctx, h.metricsHandler, task, outcome)
}

func (h *taskExecutorImpl) cloneLocalNamespaceForReplicationEvent(
	ctx context.Context,
	namespaceDetail *persistencespb.NamespaceDetail,
) (cloned *persistencespb.NamespaceDetail) {
	var telemetryPanic error
	defer log.CapturePanic(h.logger, &telemetryPanic)
	if h.eventLogger == nil ||
		h.emitNamespaceLifecycleEvents == nil ||
		!h.emitNamespaceLifecycleEvents() {
		return nil
	}
	if _, ok := wideevents.NamespaceReplicationTaskContextFromContext(ctx); !ok {
		return nil
	}
	clonedNamespace, ok := proto.Clone(namespaceDetail).(*persistencespb.NamespaceDetail)
	if !ok {
		h.logger.Error("Failed to clone local namespace for namespace replication lifecycle event")
		return nil
	}
	return clonedNamespace
}

func (h *taskExecutorImpl) emitNamespaceReplicationProcessed(
	ctx context.Context,
	outcome wideevents.NamespaceReplicationOutcome,
	localNamespacePreMutation *persistencespb.NamespaceDetail,
	createRequest *persistence.CreateNamespaceRequest,
	updateRequest *persistence.UpdateNamespaceRequest,
) {
	var telemetryPanic error
	defer log.CapturePanic(h.logger, &telemetryPanic)
	if h.eventLogger == nil ||
		h.emitNamespaceLifecycleEvents == nil ||
		!h.emitNamespaceLifecycleEvents() {
		return
	}

	metadata, ok := wideevents.NamespaceReplicationTaskContextFromContext(ctx)
	if !ok {
		return
	}

	wideevents.EmitNamespaceReplicationLifecycle(h.eventLogger, wideevents.NamespaceReplicationLifecycleInput{
		Phase:                     wideevents.NamespaceReplicationProcessed,
		Outcome:                   outcome,
		EventData:                 metadata.EventData,
		SourceCluster:             metadata.SourceCluster,
		TargetCluster:             metadata.TargetCluster,
		SourceTaskID:              metadata.SourceTaskID,
		AttemptCount:              metadata.AttemptCount,
		LocalNamespacePreMutation: localNamespacePreMutation,
		CreateNamespaceRequest:    createRequest,
		UpdateNamespaceRequest:    updateRequest,
	})
}

func (h *taskExecutorImpl) validateNamespaceReplicationTask(task *replicationspb.NamespaceTaskAttributes) error {
	if task == nil {
		return ErrEmptyNamespaceReplicationTask
	}

	if task.Id == "" {
		return ErrInvalidNamespaceID
	} else if task.Info == nil {
		return ErrInvalidNamespaceInfo
	} else if task.Config == nil {
		return ErrInvalidNamespaceConfig
	} else if task.ReplicationConfig == nil {
		return ErrInvalidNamespaceReplicationConfig
	}
	return nil
}

func ConvertClusterReplicationConfigFromProto(
	input []*replicationpb.ClusterReplicationConfig,
) []string {
	var output []string
	for _, cluster := range input {
		clusterName := cluster.GetClusterName()
		output = append(output, clusterName)
	}
	return output
}

func ConvertFailoverHistoryToPersistenceProto(failoverHistory []*replicationpb.FailoverStatus) []*persistencespb.FailoverStatus {
	var res []*persistencespb.FailoverStatus
	for _, status := range failoverHistory {
		res = append(res, &persistencespb.FailoverStatus{
			FailoverTime:    status.GetFailoverTime(),
			FailoverVersion: status.GetFailoverVersion(),
		})
	}
	return res
}

func (h *taskExecutorImpl) validateNamespaceStatus(input enumspb.NamespaceState) error {
	switch input {
	case enumspb.NAMESPACE_STATE_REGISTERED,
		enumspb.NAMESPACE_STATE_DEPRECATED,
		enumspb.NAMESPACE_STATE_SOFT_DELETED:
		return nil
	default:
		return ErrInvalidNamespaceState
	}
}
