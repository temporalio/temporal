//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination namespace_handler_mock.go

package frontend

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	otellog "go.opentelemetry.io/otel/log"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	rulespb "go.temporal.io/api/rules/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	namespacereplicationpb "go.temporal.io/server/chasm/lib/namespacereplication/gen/namespacereplicationpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/archiver/provider"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsmanager"
	"go.temporal.io/server/common/namespace/nsreplication"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/rpc"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/util"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// namespaceHandler implements the namespace-related APIs specified by the [workflowservice] package,
	// such as registering, updating, and querying namespaces.
	namespaceHandler struct {
		logger                 log.Logger
		eventLogger            otellog.Logger
		metadataMgr            persistence.MetadataManager
		namespaceRegistry      namespace.Registry
		clusterMetadata        cluster.Metadata
		namespaceReplicator    nsreplication.Replicator
		namespaceAttrValidator *nsmanager.Validator
		archivalMetadata       archiver.ArchivalMetadata
		archiverProvider       provider.ArchiverProvider
		visibilityMgr          manager.VisibilityManager
		saProvider             searchattribute.Provider
		timeSource             clock.TimeSource
		config                 *Config
		chasmNsReplClient      namespacereplicationpb.NamespaceReplicationServiceClient
		metricsHandler         metrics.Handler
		// replicationResolverFactory resolves replica membership. Deployments can
		// derive membership from namespace state other than ReplicationConfig.Clusters.
		replicationResolverFactory namespace.ReplicationResolverFactory
	}

	namespaceReplicationTransportMode int
)

const (
	maxReplicationHistorySize         = 10
	namespaceReplicationShadowTimeout = time.Minute
)

const (
	namespaceReplicationTransportLegacy namespaceReplicationTransportMode = iota
	namespaceReplicationTransportShadow
	namespaceReplicationTransportCHASM
)

var (
	// err indicating that this cluster is not the master, so cannot do namespace registration or update
	errNotMasterCluster                   = serviceerror.NewInvalidArgument("Cluster is not master cluster, cannot do namespace registration or namespace update.")
	errCannotDoNamespaceFailoverAndUpdate = serviceerror.NewInvalidArgument("Cannot set active cluster to current cluster when other parameters are set.")
	errInvalidRetentionPeriod             = serviceerror.NewInvalidArgument("A valid retention period is not set on request.")
	errInvalidNamespaceStateUpdate        = serviceerror.NewInvalidArgument("Invalid namespace state update.")
	errSoftDeleteSystemNamespace          = serviceerror.NewFailedPrecondition("The system namespace can't be soft-deleted.")

	errCustomSearchAttributeFieldAlreadyAllocated = serviceerror.NewInvalidArgument("Custom search attribute field name already allocated.")
)

// newNamespaceHandler create a new namespace handler
func newNamespaceHandler(
	logger log.Logger,
	eventLogger otellog.Logger,
	metadataMgr persistence.MetadataManager,
	namespaceRegistry namespace.Registry,
	clusterMetadata cluster.Metadata,
	namespaceReplicator nsreplication.Replicator,
	archivalMetadata archiver.ArchivalMetadata,
	archiverProvider provider.ArchiverProvider,
	visibilityMgr manager.VisibilityManager,
	saProvider searchattribute.Provider,
	timeSource clock.TimeSource,
	config *Config,
	chasmNsReplClient namespacereplicationpb.NamespaceReplicationServiceClient,
	metricsHandler metrics.Handler,
	replicationResolverFactory namespace.ReplicationResolverFactory,
) *namespaceHandler {
	return &namespaceHandler{
		logger:                 logger,
		eventLogger:            eventLogger,
		metadataMgr:            metadataMgr,
		namespaceRegistry:      namespaceRegistry,
		clusterMetadata:        clusterMetadata,
		namespaceReplicator:    namespaceReplicator,
		namespaceAttrValidator: nsmanager.NewValidator(clusterMetadata),
		archivalMetadata:       archivalMetadata,
		archiverProvider:       archiverProvider,
		visibilityMgr:          visibilityMgr,
		saProvider:             saProvider,
		timeSource:             timeSource,
		config:                 config,
		chasmNsReplClient:      chasmNsReplClient,
		metricsHandler:         metricsHandler,

		replicationResolverFactory: replicationResolverFactory,
	}
}

// replicationClusters returns the cells that hold a replica of the namespace.
func (d *namespaceHandler) replicationClusters(detail *persistencespb.NamespaceDetail) []string {
	return d.replicationResolverFactory(detail).ClusterNames(namespace.EmptyBusinessID)
}

func (d *namespaceHandler) isMultiClusterNamespace(detail *persistencespb.NamespaceDetail, isGlobal bool) bool {
	if !isGlobal {
		return false
	}
	resolver := d.replicationResolverFactory(detail)
	resolver.SetGlobalFlag(isGlobal)
	return len(resolver.ClusterNames(namespace.EmptyBusinessID)) > 1
}

// RegisterNamespace register a new namespace
//
//nolint:revive // cognitive complexity grandfathered
func (d *namespaceHandler) RegisterNamespace(
	ctx context.Context,
	registerRequest *workflowservice.RegisterNamespaceRequest,
) (*workflowservice.RegisterNamespaceResponse, error) {

	if !d.clusterMetadata.IsGlobalNamespaceEnabled() {
		if registerRequest.GetIsGlobalNamespace() {
			return nil, serviceerror.NewInvalidArgument("Cannot register global namespace when not enabled")
		}

		registerRequest.IsGlobalNamespace = false
	} else {
		// cluster global namespace enabled
		if !d.clusterMetadata.IsMasterCluster() && registerRequest.GetIsGlobalNamespace() {
			return nil, errNotMasterCluster
		}
	}

	if err := d.validateRetentionDuration(
		registerRequest.WorkflowExecutionRetentionPeriod,
		registerRequest.IsGlobalNamespace,
	); err != nil {
		return nil, err
	}

	// first check if the name is already registered as the local namespace
	_, err := d.metadataMgr.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: registerRequest.GetNamespace()})
	switch err.(type) {
	case nil:
		// namespace already exists, cannot proceed
		return nil, serviceerror.NewNamespaceAlreadyExistsf("Namespace %q already exists", registerRequest.GetNamespace())
	case *serviceerror.NamespaceNotFound:
		// namespace does not exists, proceeds
	default:
		// other err
		return nil, err
	}

	var activeClusterName string
	// input validation on cluster names
	if registerRequest.GetActiveClusterName() != "" {
		activeClusterName = registerRequest.GetActiveClusterName()
	} else {
		activeClusterName = d.clusterMetadata.GetCurrentClusterName()
	}
	var clusters []string
	for _, clusterConfig := range registerRequest.Clusters {
		clusterName := clusterConfig.GetClusterName()
		clusters = append(clusters, clusterName)
	}
	clusters = persistence.GetOrUseDefaultClusters(activeClusterName, clusters)

	currentHistoryArchivalState := namespace.NeverEnabledState()
	nextHistoryArchivalState := currentHistoryArchivalState
	clusterHistoryArchivalConfig := d.archivalMetadata.GetHistoryConfig()
	if clusterHistoryArchivalConfig.ClusterConfiguredForArchival() {
		archivalEvent, err := d.toArchivalRegisterEvent(
			registerRequest.HistoryArchivalState,
			registerRequest.GetHistoryArchivalUri(),
			clusterHistoryArchivalConfig.GetNamespaceDefaultState(),
			clusterHistoryArchivalConfig.GetNamespaceDefaultURI(),
		)
		if err != nil {
			return nil, err
		}

		nextHistoryArchivalState, _, err = currentHistoryArchivalState.GetNextState(archivalEvent, d.validateHistoryArchivalURI)
		if err != nil {
			return nil, err
		}
	}

	currentVisibilityArchivalState := namespace.NeverEnabledState()
	nextVisibilityArchivalState := currentVisibilityArchivalState
	clusterVisibilityArchivalConfig := d.archivalMetadata.GetVisibilityConfig()
	if clusterVisibilityArchivalConfig.ClusterConfiguredForArchival() {
		archivalEvent, err := d.toArchivalRegisterEvent(
			registerRequest.VisibilityArchivalState,
			registerRequest.GetVisibilityArchivalUri(),
			clusterVisibilityArchivalConfig.GetNamespaceDefaultState(),
			clusterVisibilityArchivalConfig.GetNamespaceDefaultURI(),
		)
		if err != nil {
			return nil, err
		}

		nextVisibilityArchivalState, _, err = currentVisibilityArchivalState.GetNextState(archivalEvent, d.validateVisibilityArchivalURI)
		if err != nil {
			return nil, err
		}
	}

	info := &persistencespb.NamespaceInfo{
		Id:          uuid.NewString(),
		Name:        registerRequest.GetNamespace(),
		State:       enumspb.NAMESPACE_STATE_REGISTERED,
		Owner:       registerRequest.GetOwnerEmail(),
		Description: registerRequest.GetDescription(),
		Data:        registerRequest.Data,
	}
	config := &persistencespb.NamespaceConfig{
		Retention:                    registerRequest.GetWorkflowExecutionRetentionPeriod(),
		HistoryArchivalState:         nextHistoryArchivalState.State,
		HistoryArchivalUri:           nextHistoryArchivalState.URI,
		VisibilityArchivalState:      nextVisibilityArchivalState.State,
		VisibilityArchivalUri:        nextVisibilityArchivalState.URI,
		BadBinaries:                  &namespacepb.BadBinaries{Binaries: map[string]*namespacepb.BadBinaryInfo{}},
		CustomSearchAttributeAliases: nil,
	}
	replicationConfig := &persistencespb.NamespaceReplicationConfig{
		ActiveClusterName: activeClusterName,
		Clusters:          clusters,
		State:             enumspb.REPLICATION_STATE_NORMAL,
	}
	isGlobalNamespace := registerRequest.GetIsGlobalNamespace()

	if err := d.namespaceAttrValidator.ValidateNamespaceConfig(config); err != nil {
		return nil, err
	}
	if isGlobalNamespace {
		if err := d.namespaceAttrValidator.ValidateNamespaceReplicationConfigForGlobalNamespace(
			replicationConfig,
		); err != nil {
			return nil, err
		}
	} else {
		if err := d.namespaceAttrValidator.ValidateNamespaceReplicationConfigForLocalNamespace(
			replicationConfig,
		); err != nil {
			return nil, err
		}
	}

	failoverVersion := common.EmptyVersion
	if registerRequest.GetIsGlobalNamespace() {
		failoverVersion = d.clusterMetadata.GetNextFailoverVersion(activeClusterName, 0)
	}

	namespaceRequest := &persistence.CreateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info:              info,
			Config:            config,
			ReplicationConfig: replicationConfig,
			ConfigVersion:     0,
			FailoverVersion:   failoverVersion,
		},
		IsGlobalNamespace: isGlobalNamespace,
	}
	transportMode := d.effectiveNamespaceReplicationTransportMode()
	replicationClusters := d.replicationClusters(namespaceRequest.Namespace)
	shouldReplicate := nsreplication.ShouldReplicateNamespace(false, isGlobalNamespace, replicationClusters, false, info.GetState())
	legacyRoute := legacyReplicationRoute(transportMode, shouldReplicate)

	applyLegacy := func() (string, error) {
		response, err := d.metadataMgr.CreateNamespace(ctx, namespaceRequest)
		if err != nil {
			return "", err
		}
		event := buildNamespaceRegisteredInput(namespaceRequest, response.ID, registerRequest)
		event.Replication = legacyRoute
		d.emitNamespaceRegistered(event)
		err = d.namespaceReplicator.HandleTransmissionTask(
			ctx,
			enumsspb.NAMESPACE_OPERATION_CREATE,
			namespaceRequest.Namespace.Info,
			namespaceRequest.Namespace.Config,
			namespaceRequest.Namespace.ReplicationConfig,
			replicationClusters,
			false,
			namespaceRequest.Namespace.ConfigVersion,
			namespaceRequest.Namespace.FailoverVersion,
			namespaceRequest.IsGlobalNamespace,
			nil,
			false, // forceReplicate
		)
		return response.ID, err
	}

	var namespaceID string
	switch transportMode {
	case namespaceReplicationTransportCHASM:
		if shouldReplicate {
			namespaceID = info.GetId()
			mutation := &namespacereplicationpb.NamespaceMutation{
				Operation:         enumsspb.NAMESPACE_OPERATION_CREATE,
				NamespaceDetail:   namespaceRequest.Namespace,
				PeerCells:         peerCellsFromClusters(d.clusterMetadata.GetCurrentClusterName(), replicationClusters, nil),
				RemovedPeers:      removedPeersFromClusters(d.clusterMetadata.GetCurrentClusterName(), replicationClusters, nil),
				IsGlobalNamespace: isGlobalNamespace,
			}
			err = d.triggerNamespaceMutation(ctx, namespaceID+":"+uuid.NewString(), mutation)
			if err == nil {
				event := buildNamespaceRegisteredInput(namespaceRequest, namespaceID, registerRequest)
				event.Replication = chasmReplicationRoute(mutation)
				d.emitNamespaceRegistered(event)
			}
		} else {
			namespaceID, err = applyLegacy()
		}
	case namespaceReplicationTransportShadow:
		namespaceID, err = applyLegacy()
		if err == nil {
			d.invokeShadowNamespaceMutation(
				ctx,
				enumsspb.NAMESPACE_OPERATION_CREATE,
				namespaceRequest.Namespace,
				nsreplication.NamespaceDetailFromTransmissionTask(
					namespaceRequest.Namespace.Info,
					namespaceRequest.Namespace.Config,
					namespaceRequest.Namespace.ReplicationConfig,
					namespaceRequest.Namespace.ConfigVersion,
					namespaceRequest.Namespace.FailoverVersion,
					nil,
				),
				0,
				replicationClusters,
				nil,
				isGlobalNamespace,
				false,
			)
		}
	default:
		namespaceID, err = applyLegacy()
	}
	if err != nil {
		return nil, err
	}

	d.logger.Info("Register namespace succeeded",
		tag.WorkflowNamespace(registerRequest.GetNamespace()),
		tag.WorkflowNamespaceID(namespaceID),
	)

	return &workflowservice.RegisterNamespaceResponse{}, nil
}

// ListNamespaces list all namespaces
func (d *namespaceHandler) ListNamespaces(
	ctx context.Context,
	listRequest *workflowservice.ListNamespacesRequest,
) (*workflowservice.ListNamespacesResponse, error) {

	pageSize := 100
	if listRequest.GetPageSize() != 0 {
		pageSize = int(listRequest.GetPageSize())
	}

	resp, err := d.metadataMgr.ListNamespaces(ctx, &persistence.ListNamespacesRequest{
		PageSize:       pageSize,
		NextPageToken:  listRequest.NextPageToken,
		IncludeDeleted: listRequest.GetNamespaceFilter().GetIncludeDeleted(),
	})

	if err != nil {
		return nil, err
	}

	var namespaces []*workflowservice.DescribeNamespaceResponse
	for _, namespace := range resp.Namespaces {
		desc := &workflowservice.DescribeNamespaceResponse{
			IsGlobalNamespace: namespace.IsGlobalNamespace,
			FailoverVersion:   namespace.Namespace.FailoverVersion,
		}
		desc.NamespaceInfo, desc.Config, desc.ReplicationConfig, desc.FailoverHistory =
			d.createResponse(
				namespace.Namespace.Info,
				namespace.Namespace.Config,
				namespace.Namespace.ReplicationConfig,
				d.isMultiClusterNamespace(namespace.Namespace, namespace.IsGlobalNamespace))
		namespaces = append(namespaces, desc)
	}

	response := &workflowservice.ListNamespacesResponse{
		Namespaces:    namespaces,
		NextPageToken: resp.NextPageToken,
	}

	return response, nil
}

// DescribeNamespace describe the namespace
func (d *namespaceHandler) DescribeNamespace(
	ctx context.Context,
	describeRequest *workflowservice.DescribeNamespaceRequest,
) (*workflowservice.DescribeNamespaceResponse, error) {

	if describeRequest.GetWeakConsistency() {
		return d.describeNamespaceFromRegistry(describeRequest)
	}

	// TODO, we should migrate the non global namespace to new table, see #773
	req := &persistence.GetNamespaceRequest{
		Name: describeRequest.GetNamespace(),
		ID:   describeRequest.GetId(),
	}
	resp, err := d.metadataMgr.GetNamespace(ctx, req)
	if err != nil {
		return nil, err
	}

	response := &workflowservice.DescribeNamespaceResponse{
		IsGlobalNamespace: resp.IsGlobalNamespace,
		FailoverVersion:   resp.Namespace.FailoverVersion,
	}
	response.NamespaceInfo, response.Config, response.ReplicationConfig, response.FailoverHistory =
		d.createResponse(resp.Namespace.Info, resp.Namespace.Config, resp.Namespace.ReplicationConfig,
			d.isMultiClusterNamespace(resp.Namespace, resp.IsGlobalNamespace))
	return response, nil
}

// describeNamespaceFromRegistry serves DescribeNamespace from the in-memory namespace registry. The response may be stale,
// and may return NamespaceNotFound for namespaces created within the registry's refresh window.
func (d *namespaceHandler) describeNamespaceFromRegistry(request *workflowservice.DescribeNamespaceRequest) (*workflowservice.DescribeNamespaceResponse, error) {
	opts := namespace.GetNamespaceOptions{DisableReadthrough: true}
	var ns *namespace.Namespace
	var err error
	switch {
	case request.GetId() != "" && request.GetNamespace() != "":
		return nil, serviceerror.NewInvalidArgument("GetNamespace operation failed. Both ID and Name specified in request.")
	case request.GetId() != "":
		ns, err = d.namespaceRegistry.GetNamespaceByIDWithOptions(namespace.ID(request.GetId()), opts)
	case request.GetNamespace() != "":
		ns, err = d.namespaceRegistry.GetNamespaceWithOptions(namespace.Name(request.GetNamespace()), opts)
	default:
		return nil, errNamespaceNotSet
	}
	if err != nil {
		return nil, err
	}

	response := &workflowservice.DescribeNamespaceResponse{
		IsGlobalNamespace: ns.IsGlobalNamespace(),
		FailoverVersion:   ns.FailoverVersion(namespace.EmptyBusinessID),
	}
	response.NamespaceInfo, response.Config, response.ReplicationConfig, response.FailoverHistory =
		d.createResponse(ns.Info(), ns.Config(), ns.ReplicationConfig(),
			ns.ReplicationPolicy() == namespace.ReplicationPolicyMultiCluster)
	return response, nil
}

// UpdateNamespace update the namespace
func (d *namespaceHandler) UpdateNamespace(
	ctx context.Context,
	updateRequest *workflowservice.UpdateNamespaceRequest,
) (*workflowservice.UpdateNamespaceResponse, error) {
	response, _, err := d.updateNamespace(ctx, updateRequest, internalUpdateOptions{})
	return response, err
}

// internalUpdateOptions let the namespace lifecycle APIs reuse UpdateNamespace. The public
// UpdateNamespace never sets them.
type internalUpdateOptions struct {
	// namespaceID reads the namespace by ID instead of by the request's name.
	namespaceID namespace.ID
	// allowSoftDelete permits the REGISTERED to SOFT_DELETED state change.
	allowSoftDelete bool
	// allowRestore permits the SOFT_DELETED to REGISTERED state change.
	allowRestore bool
	// mutate runs on the namespace as read, before the request is applied, and can change it in the
	// same write. It returns whether it changed anything, which makes the update a write.
	mutate func(*persistence.GetNamespaceResponse) (bool, error)
}

//nolint:revive // cognitive complexity grandfathered
func (d *namespaceHandler) updateNamespace(
	ctx context.Context,
	updateRequest *workflowservice.UpdateNamespaceRequest,
	opts internalUpdateOptions,
) (*workflowservice.UpdateNamespaceResponse, *persistencespb.NamespaceDetail, error) {
	getResponse, notificationVersion, err := d.readNamespaceForWrite(ctx, namespace.Name(updateRequest.GetNamespace()), opts.namespaceID)
	if err != nil {
		return nil, nil, err
	}
	previousReplicationClusters := d.replicationClusters(common.CloneProto(getResponse.Namespace))
	// Snapshot pre-mutation namespace fields for the namespace_updated wide event emitted on success
	// below; the after-snapshot is taken from the persisted record once the mutations complete.
	eventBefore := namespaceStateFields(getResponse.Namespace, getResponse.IsGlobalNamespace)
	mutated := false
	if opts.mutate != nil {
		if mutated, err = opts.mutate(getResponse); err != nil {
			return nil, nil, err
		}
	}
	info := getResponse.Namespace.Info
	config := getResponse.Namespace.Config
	replicationConfig := getResponse.Namespace.ReplicationConfig
	oldReplicationClusters := slices.Clone(replicationConfig.Clusters)
	failoverHistory := getResponse.Namespace.ReplicationConfig.FailoverHistory
	configVersion := getResponse.Namespace.ConfigVersion
	failoverVersion := getResponse.Namespace.FailoverVersion
	failoverNotificationVersion := getResponse.Namespace.FailoverNotificationVersion
	isGlobalNamespace := getResponse.IsGlobalNamespace || updateRequest.PromoteNamespace
	needsNamespacePromotion := !getResponse.IsGlobalNamespace && updateRequest.PromoteNamespace

	currentHistoryArchivalState := &namespace.ArchivalConfigState{
		State: config.HistoryArchivalState,
		URI:   config.HistoryArchivalUri,
	}
	nextHistoryArchivalState := currentHistoryArchivalState
	historyArchivalConfigChanged := false
	clusterHistoryArchivalConfig := d.archivalMetadata.GetHistoryConfig()
	if updateRequest.Config != nil && clusterHistoryArchivalConfig.ClusterConfiguredForArchival() {
		cfg := updateRequest.GetConfig()
		archivalEvent, err := d.toArchivalUpdateEvent(cfg.HistoryArchivalState, cfg.GetHistoryArchivalUri(), clusterHistoryArchivalConfig.GetNamespaceDefaultURI())
		if err != nil {
			return nil, nil, err
		}
		nextHistoryArchivalState, historyArchivalConfigChanged, err = currentHistoryArchivalState.GetNextState(archivalEvent, d.validateHistoryArchivalURI)
		if err != nil {
			return nil, nil, err
		}
	}

	currentVisibilityArchivalState := &namespace.ArchivalConfigState{
		State: config.VisibilityArchivalState,
		URI:   config.VisibilityArchivalUri,
	}
	nextVisibilityArchivalState := currentVisibilityArchivalState
	visibilityArchivalConfigChanged := false
	clusterVisibilityArchivalConfig := d.archivalMetadata.GetVisibilityConfig()
	if updateRequest.Config != nil && clusterVisibilityArchivalConfig.ClusterConfiguredForArchival() {
		cfg := updateRequest.GetConfig()
		archivalEvent, err := d.toArchivalUpdateEvent(cfg.VisibilityArchivalState, cfg.GetVisibilityArchivalUri(), clusterVisibilityArchivalConfig.GetNamespaceDefaultURI())
		if err != nil {
			return nil, nil, err
		}
		nextVisibilityArchivalState, visibilityArchivalConfigChanged, err = currentVisibilityArchivalState.GetNextState(archivalEvent, d.validateVisibilityArchivalURI)
		if err != nil {
			return nil, nil, err
		}
	}

	// whether active cluster is changed
	activeClusterChanged := false
	// whether anything other than active cluster is changed
	configurationChanged := mutated
	// whether replication cluster list is changed
	clusterListChanged := false

	if updateRequest.UpdateInfo != nil {
		updatedInfo := updateRequest.UpdateInfo
		if updatedInfo.GetDescription() != "" {
			configurationChanged = true
			info.Description = updatedInfo.GetDescription()
		}
		if updatedInfo.GetOwnerEmail() != "" {
			configurationChanged = true
			info.Owner = updatedInfo.GetOwnerEmail()
		}
		if updatedInfo.Data != nil {
			configurationChanged = true
			// only do merging
			info.Data = d.mergeNamespaceData(info.Data, updatedInfo.Data)
		}
		if updatedInfo.State != enumspb.NAMESPACE_STATE_UNSPECIFIED && info.State != updatedInfo.State {
			configurationChanged = true
			if err := validateStateUpdate(getResponse, updateRequest, opts); err != nil {
				return nil, nil, err
			}
			info.State = updatedInfo.State
		}
	}
	if updateRequest.Config != nil {
		updatedConfig := updateRequest.Config
		if updatedConfig.GetWorkflowExecutionRetentionTtl() != nil {
			configurationChanged = true

			config.Retention = updatedConfig.GetWorkflowExecutionRetentionTtl()
			if err := d.validateRetentionDuration(
				config.Retention,
				isGlobalNamespace,
			); err != nil {
				return nil, nil, err
			}
		}
		if historyArchivalConfigChanged {
			configurationChanged = true
			config.HistoryArchivalState = nextHistoryArchivalState.State
			config.HistoryArchivalUri = nextHistoryArchivalState.URI
		}
		if visibilityArchivalConfigChanged {
			configurationChanged = true
			config.VisibilityArchivalState = nextVisibilityArchivalState.State
			config.VisibilityArchivalUri = nextVisibilityArchivalState.URI
		}
		if updatedConfig.BadBinaries != nil {
			if len(updatedConfig.BadBinaries.GetBinaries()) > 0 {
				configurationChanged = true
			}
			maxLength := d.config.MaxBadBinaries(updateRequest.GetNamespace())
			// only do merging
			bb := d.mergeBadBinaries(config.BadBinaries.Binaries, updatedConfig.BadBinaries.Binaries, time.Now().UTC())
			config.BadBinaries = &bb
			if len(config.BadBinaries.Binaries) > maxLength {
				return nil, nil, serviceerror.NewInvalidArgumentf("Total resetBinaries cannot exceed the max limit: %v", maxLength)
			}
		}
		if len(updatedConfig.CustomSearchAttributeAliases) > 0 {
			configurationChanged = true
			if err := d.validateSearchAttributeAliases(updatedConfig.CustomSearchAttributeAliases); err != nil {
				return nil, nil, err
			}
			csaAliases, err := d.upsertCustomSearchAttributesAliases(
				config.CustomSearchAttributeAliases,
				updatedConfig.CustomSearchAttributeAliases,
			)
			if err != nil {
				return nil, nil, err
			}
			config.CustomSearchAttributeAliases = csaAliases
		}
	}

	if updateRequest.GetDeleteBadBinary() != "" {
		binChecksum := updateRequest.GetDeleteBadBinary()
		_, ok := config.BadBinaries.Binaries[binChecksum]
		if !ok {
			return nil, nil, serviceerror.NewInvalidArgumentf("Bad binary checksum %v doesn't exists.", binChecksum)
		}
		configurationChanged = true
		delete(config.BadBinaries.Binaries, binChecksum)
	}

	if updateRequest.ReplicationConfig != nil {
		updateReplicationConfig := updateRequest.ReplicationConfig
		effectiveActiveCluster := replicationConfig.GetActiveClusterName()
		if updateReplicationConfig.GetActiveClusterName() != "" {
			effectiveActiveCluster = updateReplicationConfig.GetActiveClusterName()
		}
		if len(updateReplicationConfig.Clusters) != 0 {
			configurationChanged = true
			clusterListChanged = true
			var clustersNew []string
			for _, clusterConfig := range updateReplicationConfig.Clusters {
				clustersNew = append(clustersNew, clusterConfig.GetClusterName())
			}
			replicationConfig.Clusters = clustersNew
			updatedRamps, err := d.updateReplicationRamps(
				replicationConfig.GetClusterReplicationRamps(),
				oldReplicationClusters,
				updateReplicationConfig.Clusters,
				effectiveActiveCluster,
			)
			if err != nil {
				return nil, nil, err
			}
			replicationConfig.ClusterReplicationRamps = updatedRamps
		}
		if updateReplicationConfig.State != enumspb.REPLICATION_STATE_UNSPECIFIED &&
			updateReplicationConfig.State != replicationConfig.State {
			if err := validateReplicationStateUpdate(getResponse, updateRequest); err != nil {
				return nil, nil, err
			}
			configurationChanged = true
			replicationConfig.State = updateReplicationConfig.State
		}

		if updateReplicationConfig.GetActiveClusterName() != "" {
			if updateReplicationConfig.GetActiveClusterName() != replicationConfig.GetActiveClusterName() {
				replicationConfig.ClusterReplicationRamps = nil
			}
			activeClusterChanged = true
			replicationConfig.ActiveClusterName = updateReplicationConfig.GetActiveClusterName()
			replicationConfig.State = enumspb.REPLICATION_STATE_NORMAL
		}
	}

	if err := d.namespaceAttrValidator.ValidateNamespaceConfig(config); err != nil {
		return nil, nil, err
	}
	if isGlobalNamespace {
		if err := d.namespaceAttrValidator.ValidateNamespaceReplicationConfigForGlobalNamespace(
			replicationConfig,
		); err != nil {
			return nil, nil, err
		}
		if !d.clusterMetadata.IsGlobalNamespaceEnabled() {
			return nil, nil, serviceerror.NewInvalidArgumentf("global namespace is not enabled on this "+
				"cluster, cannot update global namespace or promote local namespace: %v", updateRequest.Namespace)
		}
	} else {
		if err := d.namespaceAttrValidator.ValidateNamespaceReplicationConfigForLocalNamespace(
			replicationConfig,
		); err != nil {
			return nil, nil, err
		}
	}

	if configurationChanged && activeClusterChanged && isGlobalNamespace {
		return nil, nil, errCannotDoNamespaceFailoverAndUpdate
	}
	transportMode := d.effectiveNamespaceReplicationTransportMode()
	namespaceChanged := configurationChanged || activeClusterChanged || needsNamespacePromotion
	if namespaceChanged {
		if (needsNamespacePromotion || activeClusterChanged) && isGlobalNamespace {
			failoverVersion = d.clusterMetadata.GetNextFailoverVersion(
				replicationConfig.ActiveClusterName,
				failoverVersion,
			)
			failoverNotificationVersion = notificationVersion
		}
		// set the versions
		if configurationChanged {
			configVersion++
		}

		if (configurationChanged || activeClusterChanged) && isGlobalNamespace {
			// N.B., it should be sufficient to check only for activeClusterChanged. In order to be defensive, we also
			// check for configurationChanged. If nothing needs to be updated this will be a no-op.
			failoverHistory = d.maybeUpdateFailoverHistory(
				failoverHistory,
				updateRequest.ReplicationConfig,
				getResponse.Namespace,
				failoverVersion,
			)
		}

		replicationConfig.FailoverHistory = failoverHistory
	}
	detail := &persistencespb.NamespaceDetail{
		Info:                        info,
		Config:                      config,
		ReplicationConfig:           replicationConfig,
		ConfigVersion:               configVersion,
		FailoverVersion:             failoverVersion,
		FailoverNotificationVersion: failoverNotificationVersion,
	}
	var updateReq *persistence.UpdateNamespaceRequest
	if namespaceChanged {
		updateReq = &persistence.UpdateNamespaceRequest{
			Namespace:           detail,
			IsGlobalNamespace:   isGlobalNamespace,
			NotificationVersion: notificationVersion,
		}
	}

	replicationClusters := d.replicationClusters(detail)
	replicationClustersChanged := clusterListChanged ||
		!slices.Equal(slices.Sorted(slices.Values(previousReplicationClusters)), slices.Sorted(slices.Values(replicationClusters)))
	shouldReplicate := nsreplication.ShouldReplicateNamespace(false, isGlobalNamespace, replicationClusters, replicationClustersChanged, info.GetState())
	legacyRoute := legacyReplicationRoute(transportMode, shouldReplicate)

	applyLegacy := func() error {
		if updateReq != nil {
			if err := d.metadataMgr.UpdateNamespace(ctx, updateReq); err != nil {
				return err
			}
			event := buildNamespaceUpdatedInput(
				eventBefore,
				updateReq.Namespace,
				isGlobalNamespace,
				activeClusterChanged && isGlobalNamespace,
				needsNamespacePromotion,
				updateRequest,
			)
			event.Replication = legacyRoute
			d.emitNamespaceUpdated(event)
		}
		return d.namespaceReplicator.HandleTransmissionTask(
			ctx,
			enumsspb.NAMESPACE_OPERATION_UPDATE,
			info,
			config,
			replicationConfig,
			replicationClusters,
			replicationClustersChanged,
			configVersion,
			failoverVersion,
			isGlobalNamespace,
			failoverHistory,
			false, // forceReplicate
		)
	}

	switch transportMode {
	case namespaceReplicationTransportCHASM:
		if shouldReplicate {
			mutation := &namespacereplicationpb.NamespaceMutation{
				Operation:         enumsspb.NAMESPACE_OPERATION_UPDATE,
				NamespaceDetail:   detail,
				ExpectedVersion:   notificationVersion,
				PeerCells:         peerCellsFromClusters(d.clusterMetadata.GetCurrentClusterName(), replicationClusters, previousReplicationClusters),
				RemovedPeers:      removedPeersFromClusters(d.clusterMetadata.GetCurrentClusterName(), replicationClusters, previousReplicationClusters),
				IsGlobalNamespace: isGlobalNamespace,
				// A no-op republishes the source snapshot without a local write
				// or consuming a notification-version CAS slot.
				ReplicateOnly: updateReq == nil,
			}
			err = d.triggerNamespaceMutation(ctx, info.GetId()+":"+uuid.NewString(), mutation)
			if err == nil && updateReq != nil {
				event := buildNamespaceUpdatedInput(
					eventBefore,
					updateReq.Namespace,
					isGlobalNamespace,
					activeClusterChanged && isGlobalNamespace,
					needsNamespacePromotion,
					updateRequest,
				)
				event.Replication = chasmReplicationRoute(mutation)
				d.emitNamespaceUpdated(event)
			}
		} else {
			err = applyLegacy()
		}
	case namespaceReplicationTransportShadow:
		err = applyLegacy()
		if err == nil {
			d.invokeShadowNamespaceMutation(
				ctx,
				enumsspb.NAMESPACE_OPERATION_UPDATE,
				detail,
				nsreplication.NamespaceDetailFromTransmissionTask(
					info,
					config,
					replicationConfig,
					configVersion,
					failoverVersion,
					failoverHistory,
				),
				notificationVersion,
				replicationClusters,
				previousReplicationClusters,
				isGlobalNamespace,
				replicationClustersChanged,
			)
		}
	default:
		err = applyLegacy()
	}
	if err != nil {
		return nil, nil, err
	}

	response := &workflowservice.UpdateNamespaceResponse{
		IsGlobalNamespace: isGlobalNamespace,
		FailoverVersion:   failoverVersion,
	}
	response.NamespaceInfo, response.Config, response.ReplicationConfig, _ =
		d.createResponse(info, config, replicationConfig, d.isMultiClusterNamespace(detail, isGlobalNamespace))

	d.logger.Info("Update namespace succeeded",
		tag.WorkflowNamespace(info.Name),
		tag.WorkflowNamespaceID(info.Id),
	)
	return response, detail, nil
}

// readNamespaceForWrite reads the notification version, which is the lock on the namespace table,
// then the namespace. It must be read first: the version is the expected value of the update's
// compare-and-swap.
func (d *namespaceHandler) readNamespaceForWrite(
	ctx context.Context,
	nsName namespace.Name,
	nsID namespace.ID,
) (*persistence.GetNamespaceResponse, int64, error) {
	metadata, err := d.metadataMgr.GetMetadata(ctx)
	if err != nil {
		return nil, 0, err
	}
	getResponse, err := d.metadataMgr.GetNamespace(ctx, &persistence.GetNamespaceRequest{
		Name: nsName.String(),
		ID:   nsID.String(),
	})
	if err != nil {
		return nil, 0, err
	}
	return getResponse, metadata.NotificationVersion, nil
}

// SoftDeleteNamespace moves a REGISTERED namespace to SOFT_DELETED, marking a running restore
// FAILED in the same write. It is an UpdateNamespace of the state, so it gets the same validation,
// versioning, and replication. On a namespace that is already SOFT_DELETED the update changes
// nothing and replicates the record again, so a retry still reaches peers. If the namespace has a
// running restore and is active on another cluster, it returns a *restoreActiveElsewhereError
// without writing.
func (d *namespaceHandler) SoftDeleteNamespace(ctx context.Context, nsName namespace.Name, nsID namespace.ID) error {
	_, _, err := d.updateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace:  nsName.String(),
		UpdateInfo: &namespacepb.UpdateNamespaceInfo{State: enumspb.NAMESPACE_STATE_SOFT_DELETED},
	}, internalUpdateOptions{
		namespaceID:     nsID,
		allowSoftDelete: true,
		mutate:          d.failRunningRestore,
	})
	return err
}

func (d *namespaceHandler) updateReplicationRamps(
	existing map[string]*persistencespb.NamespaceReplicationRamp,
	oldClusters []string,
	newClusterConfigs []*replicationpb.ClusterReplicationConfig,
	activeCluster string,
) (map[string]*persistencespb.NamespaceReplicationRamp, error) {
	ramps, err := updateExistingReplicationRamps(existing, oldClusters, newClusterConfigs)
	if err != nil {
		return ramps, err
	}
	return addNewReplicationRamps(
		ramps,
		oldClusters,
		newClusterConfigs,
		activeCluster,
		timestamppb.New(d.timeSource.Now()),
	)
}

func updateExistingReplicationRamps(
	existing map[string]*persistencespb.NamespaceReplicationRamp,
	oldClusters []string,
	newClusterConfigs []*replicationpb.ClusterReplicationConfig,
) (map[string]*persistencespb.NamespaceReplicationRamp, error) {
	newClusters := make([]string, len(newClusterConfigs))
	for i, clusterConfig := range newClusterConfigs {
		newClusters[i] = clusterConfig.GetClusterName()
	}
	ramps := maps.Clone(existing)
	for clusterName := range ramps {
		if !slices.Contains(newClusters, clusterName) {
			delete(ramps, clusterName)
		}
	}

	for _, clusterConfig := range newClusterConfigs {
		clusterName := clusterConfig.GetClusterName()
		duration := clusterConfig.GetReplicationRampDuration()
		if duration == nil || !slices.Contains(oldClusters, clusterName) {
			continue
		}
		ramp := existing[clusterName]
		if err := duration.CheckValid(); err != nil {
			return nil, serviceerror.NewInvalidArgumentf(
				"Invalid replication ramp duration for cluster %q: %v",
				clusterName,
				err,
			)
		}
		if duration.AsDuration() != 0 {
			if ramp != nil && ramp.GetDuration() != nil &&
				duration.AsDuration() == ramp.GetDuration().AsDuration() {
				continue
			}
			return nil, serviceerror.NewInvalidArgumentf(
				"Replication ramp duration for existing cluster %q can only be set to zero",
				clusterName,
			)
		}
		delete(ramps, clusterName)
	}
	return ramps, nil
}

func addNewReplicationRamps(
	ramps map[string]*persistencespb.NamespaceReplicationRamp,
	oldClusters []string,
	newClusterConfigs []*replicationpb.ClusterReplicationConfig,
	activeCluster string,
	startTime *timestamppb.Timestamp,
) (map[string]*persistencespb.NamespaceReplicationRamp, error) {
	for _, clusterConfig := range newClusterConfigs {
		clusterName := clusterConfig.GetClusterName()
		if clusterName == activeCluster || slices.Contains(oldClusters, clusterName) {
			continue
		}
		duration := clusterConfig.GetReplicationRampDuration()
		if duration == nil {
			continue
		}
		if err := duration.CheckValid(); err != nil {
			return nil, serviceerror.NewInvalidArgumentf(
				"Invalid replication ramp duration for cluster %q: %v",
				clusterName,
				err,
			)
		}
		if duration.AsDuration() <= 0 {
			continue
		}
		if ramps == nil {
			ramps = make(map[string]*persistencespb.NamespaceReplicationRamp)
		}
		ramps[clusterName] = &persistencespb.NamespaceReplicationRamp{
			StartTime: startTime,
			Duration:  durationpb.New(duration.AsDuration()),
		}
	}
	return ramps, nil
}

// DeprecateNamespace deprecates a namespace
// Deprecated.
func (d *namespaceHandler) DeprecateNamespace(
	ctx context.Context,
	deprecateRequest *workflowservice.DeprecateNamespaceRequest,
) (*workflowservice.DeprecateNamespaceResponse, error) {

	clusterMetadata := d.clusterMetadata
	// TODO remove the IsGlobalNamespaceEnabled check once cross DC is public
	if clusterMetadata.IsGlobalNamespaceEnabled() && !clusterMetadata.IsMasterCluster() {
		return nil, errNotMasterCluster
	}

	// must get the metadata (notificationVersion) first
	// this version can be regarded as the lock on the v2 namespace table
	// and since we do not know which table will return the namespace afterwards
	// this call has to be made
	metadata, err := d.metadataMgr.GetMetadata(ctx)
	if err != nil {
		return nil, err
	}
	notificationVersion := metadata.NotificationVersion
	getResponse, err := d.metadataMgr.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: deprecateRequest.GetNamespace()})
	if err != nil {
		return nil, err
	}
	// The interceptor checks the registry, which can be stale.
	if getResponse.Namespace.Info.State == enumspb.NAMESPACE_STATE_SOFT_DELETED {
		return nil, errInvalidNamespaceStateUpdate
	}

	eventBefore := namespaceStateFields(getResponse.Namespace, getResponse.IsGlobalNamespace)

	getResponse.Namespace.ConfigVersion = getResponse.Namespace.ConfigVersion + 1
	getResponse.Namespace.Info.State = enumspb.NAMESPACE_STATE_DEPRECATED
	updateReq := &persistence.UpdateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info:                        getResponse.Namespace.Info,
			Config:                      getResponse.Namespace.Config,
			ReplicationConfig:           getResponse.Namespace.ReplicationConfig,
			ConfigVersion:               getResponse.Namespace.ConfigVersion,
			FailoverVersion:             getResponse.Namespace.FailoverVersion,
			FailoverNotificationVersion: getResponse.Namespace.FailoverNotificationVersion,
		},
		NotificationVersion: notificationVersion,
		IsGlobalNamespace:   getResponse.IsGlobalNamespace,
	}
	err = d.metadataMgr.UpdateNamespace(ctx, updateReq)
	if err != nil {
		return nil, err
	}

	d.emitNamespaceUpdated(buildNamespaceUpdatedInput(
		eventBefore,
		updateReq.Namespace,
		getResponse.IsGlobalNamespace,
		false,
		false,
		nil,
	))
	return nil, nil
}

func (d *namespaceHandler) CreateWorkflowRule(
	ctx context.Context,
	ruleSpec *rulespb.WorkflowRuleSpec,
	createdByIdentity string,
	description string,
	nsName string,
	forceScan bool,
	requestID string,
) (*rulespb.WorkflowRule, error) {

	if ruleSpec.GetId() == "" {
		return nil, serviceerror.NewInvalidArgument("Workflow Rule ID is not set.")
	}

	metadata, err := d.metadataMgr.GetMetadata(ctx)
	if err != nil {
		return nil, err
	}
	getNamespaceResponse, err := d.metadataMgr.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: nsName})
	if err != nil {
		return nil, err
	}

	existingNamespace := getNamespaceResponse.Namespace
	config := getNamespaceResponse.Namespace.Config

	// Snapshot pre-mutation fields for the namespace_updated event emitted on success below; a
	// workflow-rule create is a config mutation, mirroring how DeprecateNamespace reuses this event.
	eventBefore := namespaceStateFields(existingNamespace, getNamespaceResponse.IsGlobalNamespace)

	if config.WorkflowRules == nil {
		config.WorkflowRules = make(map[string]*rulespb.WorkflowRule)
	} else {
		maxRules := d.config.MaxWorkflowRulesPerNamespace(nsName)
		if len(config.WorkflowRules) >= maxRules {
			d.removeOldestExpiredWorkflowRule(nsName, config.WorkflowRules)
		}
		if len(config.WorkflowRules) >= maxRules {
			return nil, serviceerror.NewInvalidArgumentf("Workflow Rule limit exceeded. Max: %v", maxRules)
		}
	}

	_, ok := config.WorkflowRules[ruleSpec.GetId()]
	if ok {
		return nil, serviceerror.NewInvalidArgument("Workflow Rule with this ID already exists.")
	}

	workflowRule := &rulespb.WorkflowRule{
		Spec:              ruleSpec,
		CreateTime:        timestamppb.New(d.timeSource.Now()),
		CreatedByIdentity: createdByIdentity,
		Description:       description,
	}
	config.WorkflowRules[ruleSpec.GetId()] = workflowRule

	updateReq := &persistence.UpdateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info:                        existingNamespace.Info,
			Config:                      config,
			ReplicationConfig:           existingNamespace.ReplicationConfig,
			ConfigVersion:               existingNamespace.ConfigVersion + 1,
			FailoverVersion:             existingNamespace.FailoverVersion,
			FailoverNotificationVersion: existingNamespace.FailoverNotificationVersion,
		},
		IsGlobalNamespace:   getNamespaceResponse.IsGlobalNamespace,
		NotificationVersion: metadata.NotificationVersion,
	}
	err = d.metadataMgr.UpdateNamespace(ctx, updateReq)
	if err != nil {
		return nil, err
	}

	updatedInput := buildNamespaceUpdatedInput(eventBefore, updateReq.Namespace, getNamespaceResponse.IsGlobalNamespace, false, false, nil)
	updatedInput.WorkflowRuleCreated = ruleSpec.GetId()
	updatedInput.WorkflowRuleCreatedDetail = workflowRule.String()
	updatedInput.WorkflowRuleForceScan = forceScan
	updatedInput.WorkflowRuleRequestID = requestID
	d.emitNamespaceUpdated(updatedInput)

	return workflowRule, nil
}

func (d *namespaceHandler) removeOldestExpiredWorkflowRule(nsName string, rules map[string]*rulespb.WorkflowRule) {
	oldestTime := d.timeSource.Now()
	var oldestKey string
	found := false

	for key, rule := range rules {
		expirationTime := rule.GetSpec().GetExpirationTime()
		if expirationTime == nil {
			continue
		}
		if expirationTime.AsTime().Before(oldestTime) {
			oldestTime = expirationTime.AsTime()
			oldestKey = key
			found = true
		}
	}

	if found {
		d.logger.Info(
			"Removed expired workflow rule",
			tag.WorkflowRuleID(oldestKey),
			tag.WorkflowNamespace(nsName),
		)
		delete(rules, oldestKey)
	}
}

func (d *namespaceHandler) DescribeWorkflowRule(
	ctx context.Context, ruleID string, nsName string,
) (*rulespb.WorkflowRule, error) {
	getNamespaceResponse, err := d.metadataMgr.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: nsName})
	if err != nil {
		return nil, err
	}

	if getNamespaceResponse.Namespace.Config.WorkflowRules == nil {
		return nil, serviceerror.NewInvalidArgument("Workflow Rule with this ID not Found.")
	}

	rule, ok := getNamespaceResponse.Namespace.Config.WorkflowRules[ruleID]
	if !ok {
		return nil, serviceerror.NewInvalidArgument("Workflow Rule with this ID not Found.")
	}

	return rule, nil
}

func (d *namespaceHandler) DeleteWorkflowRule(
	ctx context.Context, ruleID string, nsName string,
) error {
	if ruleID == "" {
		return serviceerror.NewInvalidArgument("Workflow Rule ID is not set.")
	}

	metadata, err := d.metadataMgr.GetMetadata(ctx)
	if err != nil {
		return err
	}

	getNamespaceResponse, err := d.metadataMgr.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: nsName})
	if err != nil {
		return err
	}

	existingNamespace := getNamespaceResponse.Namespace
	config := getNamespaceResponse.Namespace.Config
	if config.WorkflowRules == nil {
		return serviceerror.NewInvalidArgument("Workflow Rule with this ID not Found.")
	}
	deletedRule, ok := config.WorkflowRules[ruleID]
	if !ok {
		return serviceerror.NewInvalidArgument("Workflow Rule with this ID not Found.")
	}

	// Snapshot pre-mutation fields for the namespace_updated event emitted on success below; a
	// workflow-rule delete is a config mutation, mirroring how DeprecateNamespace reuses this event.
	eventBefore := namespaceStateFields(existingNamespace, getNamespaceResponse.IsGlobalNamespace)

	delete(config.WorkflowRules, ruleID)

	updateReq := &persistence.UpdateNamespaceRequest{
		Namespace: &persistencespb.NamespaceDetail{
			Info:                        existingNamespace.Info,
			Config:                      config,
			ReplicationConfig:           existingNamespace.ReplicationConfig,
			ConfigVersion:               existingNamespace.ConfigVersion + 1,
			FailoverVersion:             existingNamespace.FailoverVersion,
			FailoverNotificationVersion: existingNamespace.FailoverNotificationVersion,
		},
		IsGlobalNamespace:   getNamespaceResponse.IsGlobalNamespace,
		NotificationVersion: metadata.NotificationVersion,
	}
	if err := d.metadataMgr.UpdateNamespace(ctx, updateReq); err != nil {
		return err
	}

	updatedInput := buildNamespaceUpdatedInput(eventBefore, updateReq.Namespace, getNamespaceResponse.IsGlobalNamespace, false, false, nil)
	updatedInput.WorkflowRuleDeleted = ruleID
	updatedInput.WorkflowRuleDeletedDetail = deletedRule.String()
	d.emitNamespaceUpdated(updatedInput)
	return nil
}

func (d *namespaceHandler) ListWorkflowRules(
	ctx context.Context, nsName string,
) ([]*rulespb.WorkflowRule, error) {
	getNamespaceResponse, err := d.metadataMgr.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: nsName})
	if err != nil {
		return nil, err
	}

	workflowRulesMap := getNamespaceResponse.Namespace.Config.WorkflowRules
	if workflowRulesMap == nil {
		return []*rulespb.WorkflowRule{}, nil
	}

	workflowRules := make([]*rulespb.WorkflowRule, 0, len(workflowRulesMap))
	for _, rule := range workflowRulesMap {
		workflowRules = append(workflowRules, rule)
	}
	return workflowRules, nil
}

func (d *namespaceHandler) createResponse(
	info *persistencespb.NamespaceInfo,
	config *persistencespb.NamespaceConfig,
	replicationConfig *persistencespb.NamespaceReplicationConfig,
	multiCluster bool,
) (*namespacepb.NamespaceInfo, *namespacepb.NamespaceConfig, *replicationpb.NamespaceReplicationConfig, []*replicationpb.FailoverStatus) {
	numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute := d.config.NumConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute(info.Name)
	updateCallbacksEnabled := d.config.EnableChasm(info.Name) &&
		d.config.EnableCHASMCallbacks(info.Name) &&
		d.config.EnableWorkflowUpdateCallbacks(info.Name)

	// Config settings for standalone Nexus operations.
	chasmEnabled := d.config.EnableChasm(info.Name)
	sanoEnabled := chasmEnabled && d.config.StandaloneNexusOperationsEnabled(info.Name)
	sanoBatchEnabled := d.config.EnableBatchOperationsForStandaloneNexusOperations(info.Name)
	sanoCallbackKinds := d.config.StandaloneNexusOperationEnabledCallbackKinds(info.Name)
	workerHeartbeats := d.config.WorkerHeartbeatsEnabled(info.Name)

	infoResult := &namespacepb.NamespaceInfo{
		Name:        info.Name,
		State:       info.State,
		Description: info.Description,
		OwnerEmail:  info.Owner,
		Data:        info.Data,
		Id:          info.Id,

		Capabilities: &namespacepb.NamespaceInfo_Capabilities{
			EagerWorkflowStart:                            d.config.EnableEagerWorkflowStart(info.Name),
			SyncUpdate:                                    d.config.EnableUpdateWorkflowExecution(info.Name),
			AsyncUpdate:                                   d.config.EnableUpdateWorkflowExecutionAsyncAccepted(info.Name),
			ReportedProblemsSearchAttribute:               numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute > 0,
			WorkerHeartbeats:                              workerHeartbeats,
			AutomaticActivityRescheduling:                 workerHeartbeats && chasmEnabled && !multiCluster && d.config.EnableDurableWorkerHeartbeats(info.Name),
			WorkflowPause:                                 d.config.WorkflowPauseEnabled(info.Name),
			StandaloneActivities:                          d.config.Activity.Enabled(info.Name),
			StandaloneActivityStartDelay:                  d.config.Activity.Enabled(info.Name) && d.config.Activity.StartDelayEnabled(info.Name),
			StandaloneActivityOperatorCommands:            d.config.Activity.Enabled(info.Name) && d.config.Activity.EnableStandaloneActivityOperatorCommands(info.Name),
			StandaloneActivityBatchOperations:             d.config.EnableBatcher(info.Name) && d.config.Activity.Enabled(info.Name) && d.config.EnableBatchOperationsForStandaloneActivities(info.Name),
			StandaloneNexusOperation:                      sanoEnabled,
			StandaloneNexusOperationBatchOperations:       sanoEnabled && d.config.EnableBatcher(info.Name) && sanoBatchEnabled,
			StandaloneNexusOperationNexusHandlerCallbacks: sanoEnabled && slices.Contains(sanoCallbackKinds, callbacks.KindNexusHandler),
			WorkerPollCompleteOnShutdown:                  d.config.EnableCancelWorkerPollsOnShutdown(info.Name),
			WorkerCommands:                                d.config.WorkerCommandsEnabled(info.Name),
			WorkflowUpdateCallbacks:                       updateCallbacksEnabled,
			PollerAutoscaling:                             true,
			PollerAutoscalingAutoEnroll:                   d.config.PollerAutoscalingAutoEnroll(info.Name),
			WorkflowTaskCompletionPagination:              d.config.EnableWorkflowTaskCompletionPagination(info.Name),
		},
		Limits: &namespacepb.NamespaceInfo_Limits{
			BlobSizeLimitError:                   int64(d.config.BlobSizeLimitError(info.Name)),
			MemoSizeLimitError:                   int64(d.config.MemoSizeLimitError(info.Name)),
			WorkflowTaskCompletionSizeLimitError: int64(d.config.WorkflowTaskCompletionBufferSizeLimit(info.Name)),
		},
		SupportsSchedules: d.config.EnableSchedules(info.Name),
	}

	configResult := &namespacepb.NamespaceConfig{
		WorkflowExecutionRetentionTtl: config.Retention,
		HistoryArchivalState:          config.HistoryArchivalState,
		HistoryArchivalUri:            config.HistoryArchivalUri,
		VisibilityArchivalState:       config.VisibilityArchivalState,
		VisibilityArchivalUri:         config.VisibilityArchivalUri,
		BadBinaries:                   config.BadBinaries,
		CustomSearchAttributeAliases:  config.CustomSearchAttributeAliases,
	}

	var clusters []*replicationpb.ClusterReplicationConfig
	for _, cluster := range replicationConfig.Clusters {
		clusters = append(clusters, &replicationpb.ClusterReplicationConfig{
			ClusterName: cluster,
		})
	}
	replicationConfigResult := &replicationpb.NamespaceReplicationConfig{
		ActiveClusterName: replicationConfig.ActiveClusterName,
		Clusters:          clusters,
		State:             replicationConfig.GetState(),
	}

	var failoverHistory []*replicationpb.FailoverStatus
	for _, entry := range replicationConfig.GetFailoverHistory() {
		failoverHistory = append(failoverHistory, &replicationpb.FailoverStatus{
			FailoverTime:    entry.GetFailoverTime(),
			FailoverVersion: entry.GetFailoverVersion(),
		})
	}

	return infoResult, configResult, replicationConfigResult, failoverHistory
}

func (d *namespaceHandler) mergeBadBinaries(
	old map[string]*namespacepb.BadBinaryInfo,
	new map[string]*namespacepb.BadBinaryInfo,
	createTime time.Time,
) namespacepb.BadBinaries {

	if old == nil {
		old = map[string]*namespacepb.BadBinaryInfo{}
	}
	for k, v := range new {
		v.CreateTime = timestamppb.New(createTime)
		old[k] = v
	}
	return namespacepb.BadBinaries{
		Binaries: old,
	}
}

func (d *namespaceHandler) mergeNamespaceData(
	old map[string]string,
	new map[string]string,
) map[string]string {

	if old == nil {
		old = map[string]string{}
	}
	maps.Copy(old, new)
	return old
}

// validateSearchAttributeAliases rejects aliases of an Elasticsearch visibility store that have
// the name of a pre-allocated field (eg: Keyword01) or of a cluster-level custom search attribute.
// Such an alias would make the name refer to two fields.
// With dual visibility, the namespace aliases are shared by both visibility stores, and the
// operator API keeps them consistent, so they are not validated here.
func (d *namespaceHandler) validateSearchAttributeAliases(fieldToAliasMap map[string]string) error {
	if _, ok := d.visibilityMgr.(*visibility.VisibilityManagerDual); ok {
		return nil
	}
	if !d.visibilityMgr.HasStoreName(esconfig.PersistenceName) {
		return nil
	}
	searchAttributes, err := d.saProvider.GetSearchAttributes(d.visibilityMgr.GetIndexName(), false)
	if err != nil {
		return serviceerror.NewUnavailablef(errUnableToGetSearchAttributesMessage, err)
	}
	for _, alias := range fieldToAliasMap {
		if alias == "" {
			// An empty alias removes the field's alias.
			continue
		}
		if sadefs.IsPreallocatedCSAFieldNameOfAnyType(alias) {
			return serviceerror.NewInvalidArgumentf(errSearchAttributeIsPreallocatedFieldMessage, alias)
		}
		if isClusterLevelCustomSearchAttribute(searchAttributes.Custom(), alias) {
			return serviceerror.NewInvalidArgumentf(errSearchAttributeIsClusterLevelMessage, alias)
		}
	}
	return nil
}

func (d *namespaceHandler) upsertCustomSearchAttributesAliases(
	current map[string]string,
	upsert map[string]string,
) (map[string]string, error) {
	result := util.CloneMapNonNil(current)
	currentAliasToField := util.InverseMap(current)
	for key, value := range upsert {
		if value == "" {
			delete(result, key)
		} else if _, aliasExists := currentAliasToField[value]; aliasExists {
			d.logger.Warn(
				fmt.Sprintf(errSearchAttributeAlreadyExistsMessage, value),
				tag.String("visibility-search-attribute", value),
			)
		} else if _, ok := current[key]; ok {
			return nil, errCustomSearchAttributeFieldAlreadyAllocated
		} else {
			result[key] = value
		}
	}
	return result, nil
}

func (d *namespaceHandler) toArchivalRegisterEvent(
	state enumspb.ArchivalState,
	URI string,
	defaultState enumspb.ArchivalState,
	defaultURI string,
) (*namespace.ArchivalConfigEvent, error) {

	event := &namespace.ArchivalConfigEvent{
		State:      state,
		URI:        URI,
		DefaultURI: defaultURI,
	}
	if event.State == enumspb.ARCHIVAL_STATE_UNSPECIFIED {
		event.State = defaultState
	}
	if err := event.Validate(); err != nil {
		return nil, err
	}
	return event, nil
}

func (d *namespaceHandler) toArchivalUpdateEvent(
	state enumspb.ArchivalState,
	URI string,
	defaultURI string,
) (*namespace.ArchivalConfigEvent, error) {

	event := &namespace.ArchivalConfigEvent{
		State:      state,
		URI:        URI,
		DefaultURI: defaultURI,
	}
	if err := event.Validate(); err != nil {
		return nil, err
	}
	return event, nil
}

func (d *namespaceHandler) validateHistoryArchivalURI(URIString string) error {
	URI, err := archiver.NewURI(URIString)
	if err != nil {
		return err
	}

	a, err := d.archiverProvider.GetHistoryArchiver(URI.Scheme())
	if err != nil {
		return err
	}

	return a.ValidateURI(URI)
}

func (d *namespaceHandler) validateVisibilityArchivalURI(URIString string) error {
	URI, err := archiver.NewURI(URIString)
	if err != nil {
		return err
	}

	a, err := d.archiverProvider.GetVisibilityArchiver(URI.Scheme())
	if err != nil {
		return err
	}

	return a.ValidateURI(URI)
}

// maybeUpdateFailoverHistory adds an entry if the Namespace is becoming active in a new cluster.
func (d *namespaceHandler) maybeUpdateFailoverHistory(
	failoverHistory []*persistencespb.FailoverStatus,
	updateReplicationConfig *replicationpb.NamespaceReplicationConfig,
	namespaceDetail *persistencespb.NamespaceDetail,
	newFailoverVersion int64,
) []*persistencespb.FailoverStatus {
	d.logger.Debug(
		"maybeUpdateFailoverHistory",
		tag.Any("failoverHistory", failoverHistory),
		tag.Any("updateReplConfig", updateReplicationConfig),
		tag.Any("namespaceDetail", namespaceDetail),
	)
	if updateReplicationConfig == nil {
		d.logger.Debug("updateReplicationConfig was nil")
		return failoverHistory
	}

	lastFailoverVersion := int64(-1)
	if l := len(namespaceDetail.ReplicationConfig.FailoverHistory); l > 0 {
		lastFailoverVersion = namespaceDetail.ReplicationConfig.FailoverHistory[l-1].FailoverVersion
	}
	if lastFailoverVersion != newFailoverVersion {
		now := d.timeSource.Now()
		failoverHistory = append(
			failoverHistory, &persistencespb.FailoverStatus{
				FailoverTime:    timestamppb.New(now),
				FailoverVersion: newFailoverVersion,
			},
		)
	}
	if l := len(failoverHistory); l > maxReplicationHistorySize {
		failoverHistory = failoverHistory[l-maxReplicationHistorySize : l]
	}
	return failoverHistory
}

// validateRetentionDuration ensures that retention duration can't be set below a sane minimum.
func (d *namespaceHandler) validateRetentionDuration(retention *durationpb.Duration, isGlobalNamespace bool) error {
	if err := timestamp.ValidateAndCapProtoDuration(retention); err != nil {
		return errInvalidRetentionPeriod
	}

	var minRetention time.Duration
	if isGlobalNamespace {
		minRetention = d.config.NamespaceMinRetentionGlobal()
	} else {
		minRetention = d.config.NamespaceMinRetentionLocal()
	}

	if timestamp.DurationValue(retention) < minRetention {
		return errInvalidRetentionPeriod
	}
	return nil
}

func validateReplicationStateUpdate(existingNamespace *persistence.GetNamespaceResponse, nsUpdateRequest *workflowservice.UpdateNamespaceRequest) error {
	if nsUpdateRequest.ReplicationConfig == nil ||
		nsUpdateRequest.ReplicationConfig.State == enumspb.REPLICATION_STATE_UNSPECIFIED ||
		nsUpdateRequest.ReplicationConfig.State == existingNamespace.Namespace.ReplicationConfig.State {
		return nil // no change
	}

	// SOFT_DELETED allows migrating a soft-deleted namespace, and finishing a handover it entered.
	if state := existingNamespace.Namespace.Info.State; state != enumspb.NAMESPACE_STATE_REGISTERED &&
		state != enumspb.NAMESPACE_STATE_SOFT_DELETED {
		return serviceerror.NewInvalidArgumentf(
			"update ReplicationState is only supported when namespace is in %s or %s state, current state: %s",
			enumspb.NAMESPACE_STATE_REGISTERED,
			enumspb.NAMESPACE_STATE_SOFT_DELETED,
			state,
		)
	}

	if nsUpdateRequest.ReplicationConfig.State == enumspb.REPLICATION_STATE_HANDOVER {
		if !existingNamespace.IsGlobalNamespace {
			return serviceerror.NewInvalidArgumentf(
				"%s can only be set for global namespace",
				enumspb.REPLICATION_STATE_HANDOVER,
			)
		}
		// verify namespace has more than 1 replication clusters
		replicationClusterCount := len(existingNamespace.Namespace.ReplicationConfig.Clusters)
		if len(nsUpdateRequest.ReplicationConfig.Clusters) > 0 {
			replicationClusterCount = len(nsUpdateRequest.ReplicationConfig.Clusters)
		}
		if replicationClusterCount < 2 {
			return serviceerror.NewInvalidArgumentf("%s require more than one replication clusters", enumspb.REPLICATION_STATE_HANDOVER)
		}
	}
	return nil
}

// validateStateUpdate checks the request's namespace state change. The options permit the soft
// delete and restore changes, which only SoftDeleteNamespace and RestoreNamespace request.
func validateStateUpdate(
	existingNamespace *persistence.GetNamespaceResponse,
	nsUpdateRequest *workflowservice.UpdateNamespaceRequest,
	opts internalUpdateOptions,
) error {
	if nsUpdateRequest.UpdateInfo == nil {
		return nil // no change
	}
	oldState := existingNamespace.Namespace.Info.State
	newState := nsUpdateRequest.UpdateInfo.State
	if newState == enumspb.NAMESPACE_STATE_UNSPECIFIED || oldState == newState {
		return nil // no change
	}

	if existingNamespace.Namespace.ReplicationConfig != nil &&
		existingNamespace.Namespace.ReplicationConfig.State == enumspb.REPLICATION_STATE_HANDOVER {
		return serviceerror.NewInvalidArgument("cannot update namespace state while its replication state in REPLICATION_STATE_HANDOVER")
	}

	switch oldState {
	case enumspb.NAMESPACE_STATE_REGISTERED:
		switch newState {
		case enumspb.NAMESPACE_STATE_DELETED, enumspb.NAMESPACE_STATE_DEPRECATED:
			return nil
		case enumspb.NAMESPACE_STATE_SOFT_DELETED:
			if !opts.allowSoftDelete {
				return errInvalidNamespaceStateUpdate
			}
			if existingNamespace.Namespace.Info.Id == primitives.SystemNamespaceID {
				return errSoftDeleteSystemNamespace
			}
			return nil
		default:
			return errInvalidNamespaceStateUpdate
		}

	case enumspb.NAMESPACE_STATE_DEPRECATED:
		switch newState {
		case enumspb.NAMESPACE_STATE_DELETED:
			return nil
		default:
			return errInvalidNamespaceStateUpdate
		}

	case enumspb.NAMESPACE_STATE_DELETED:
		return errInvalidNamespaceStateUpdate
	case enumspb.NAMESPACE_STATE_SOFT_DELETED:
		// Changed only by RestoreNamespace.
		if newState == enumspb.NAMESPACE_STATE_REGISTERED && opts.allowRestore {
			return nil
		}
		return errInvalidNamespaceStateUpdate
	default:
		return errInvalidNamespaceStateUpdate
	}
}

func (d *namespaceHandler) invokeShadowNamespaceMutation(
	ctx context.Context,
	operation enumsspb.NamespaceOperation,
	chasmDetail *persistencespb.NamespaceDetail,
	legacyDetail *persistencespb.NamespaceDetail,
	expectedVersion int64,
	currentClusters []string,
	previousClusters []string,
	isGlobalNamespace bool,
	clusterListChanged bool,
) {
	if !nsreplication.ShouldReplicateNamespace(
		false,
		isGlobalNamespace,
		currentClusters,
		clusterListChanged,
		chasmDetail.GetInfo().GetState(),
	) {
		return
	}

	legacyTask := nsreplication.NamespaceDetailToTaskAttributes(operation, legacyDetail)
	namespaceID := chasmDetail.GetInfo().GetId()
	businessID := namespaceID + ":" + uuid.NewString()
	peerCells := peerCellsFromClusters(d.clusterMetadata.GetCurrentClusterName(), currentClusters, previousClusters)
	legacyPayload, err := nsreplication.MarshalNamespaceTask(legacyTask)
	d.recordShadowSourceOutcome(legacyTask, legacyPayload, businessID, peerCells, "prepare", err)
	if err != nil {
		d.logger.Error("namespace replication shadow legacy reference preparation failed", tag.Error(err))
		return
	}

	// Shadow validation must not add latency or failure coupling to the
	// authoritative legacy request. Preserve its trace context but detach from
	// its cancellation and deadline. This timeout bounds only the detached
	// TriggerNamespaceMutation start/poll RPC; if StartExecution already persisted
	// the component, its local transition and peer fan-out continue independently.
	go func() {
		backgroundCtx, cancel := rpc.ResetContextTimeout(ctx, namespaceReplicationShadowTimeout)
		defer cancel()
		backgroundCtx = headers.SetCallerInfo(backgroundCtx, headers.SystemBackgroundLowCallerInfo)
		err := d.triggerNamespaceMutation(backgroundCtx, businessID, &namespacereplicationpb.NamespaceMutation{
			Operation:               operation,
			NamespaceDetail:         chasmDetail,
			ExpectedVersion:         expectedVersion,
			PeerCells:               peerCells,
			RemovedPeers:            removedPeersFromClusters(d.clusterMetadata.GetCurrentClusterName(), currentClusters, previousClusters),
			IsGlobalNamespace:       isGlobalNamespace,
			Shadow:                  true,
			ShadowLegacyTaskPayload: legacyPayload,
		})
		d.recordShadowSourceOutcome(legacyTask, legacyPayload, businessID, peerCells, "trigger", err)
		if err != nil {
			d.logger.Warn(
				"namespace replication shadow trigger RPC did not complete",
				tag.WorkflowNamespaceID(namespaceID),
				tag.Error(err),
			)
		}
	}()
}

func (m namespaceReplicationTransportMode) String() string {
	switch m {
	case namespaceReplicationTransportShadow:
		return dynamicconfig.NamespaceReplicationTransportModeShadow
	case namespaceReplicationTransportCHASM:
		return dynamicconfig.NamespaceReplicationTransportModeCHASM
	default:
		return dynamicconfig.NamespaceReplicationTransportModeLegacy
	}
}

func (d *namespaceHandler) effectiveNamespaceReplicationTransportMode() namespaceReplicationTransportMode {
	configuredMode := d.config.NamespaceReplicationTransportMode()
	switch configuredMode {
	case dynamicconfig.NamespaceReplicationTransportModeLegacy:
		return namespaceReplicationTransportLegacy
	case dynamicconfig.NamespaceReplicationTransportModeShadow:
		return namespaceReplicationTransportShadow
	case dynamicconfig.NamespaceReplicationTransportModeCHASM:
		return namespaceReplicationTransportCHASM
	default:
		d.logger.Warn(
			"unknown namespace replication transport mode; using legacy transport",
			tag.NewStringTag("mode", configuredMode),
		)
		return namespaceReplicationTransportLegacy
	}
}

func (d *namespaceHandler) triggerNamespaceMutation(
	ctx context.Context,
	businessID string,
	mutation *namespacereplicationpb.NamespaceMutation,
) error {
	info := mutation.GetNamespaceDetail().GetInfo()
	_, err := d.chasmNsReplClient.TriggerNamespaceMutation(ctx, &namespacereplicationpb.TriggerNamespaceMutationRequest{
		NamespaceId:       info.GetId(),
		SystemNamespaceId: primitives.SystemNamespaceID,
		BusinessId:        businessID,
		Mutation:          mutation,
	})
	if err != nil && !mutation.GetShadow() {
		// A timeout or Unavailable can leave the local commit outcome unknown.
		// The business ID links the error to the execution if one started.
		d.logger.Warn(
			"namespace replication authoritative trigger returned an error",
			tag.WorkflowNamespaceID(info.GetId()),
			tag.WorkflowNamespace(info.GetName()),
			tag.NewStringTag("business_id", businessID),
			tag.Operation(mutation.GetOperation().String()),
			tag.Error(err),
		)
	}
	return err
}

func peerCellsFromClusters(currentCluster string, newClusters, previousClusters []string) []string {
	seen := make(map[string]struct{}, len(newClusters)+len(previousClusters))
	var peerCells []string
	add := func(clusters []string) {
		for _, clusterName := range clusters {
			if clusterName == currentCluster {
				continue
			}
			if _, ok := seen[clusterName]; ok {
				continue
			}
			seen[clusterName] = struct{}{}
			peerCells = append(peerCells, clusterName)
		}
	}
	add(newClusters)
	add(previousClusters)
	return peerCells
}

// removedPeersFromClusters returns the peers that leave the replica set. The
// source records them with the mutation so delivery does not derive membership
// again, which could disagree when membership depends on more than the snapshot.
func removedPeersFromClusters(currentCluster string, newClusters, previousClusters []string) *namespacereplicationpb.RemovedPeers {
	removed := &namespacereplicationpb.RemovedPeers{}
	for _, clusterName := range previousClusters {
		if clusterName == currentCluster || slices.Contains(newClusters, clusterName) || slices.Contains(removed.Cells, clusterName) {
			continue
		}
		removed.Cells = append(removed.Cells, clusterName)
	}
	return removed
}
