package visibility

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	chasmspb "go.temporal.io/server/api/chasm/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type (
	// visibilityManagerImpl is responsible for:
	//  - convert request (serialized some fields),
	//  - call underlying store (standard or advanced),
	//  - convert response.
	visibilityManagerImpl struct {
		store                          store.VisibilityStore
		logger                         log.Logger
		metricsHandler                 metrics.Handler
		searchAttributesMapperProvider searchattribute.MapperProvider
		namespaceRegistry              namespace.Registry
		chasmRegistry                  *chasm.Registry
	}
)

const (
	// MemoEncoding is default encoding for visibility memo.
	MemoEncoding = enumspb.ENCODING_TYPE_PROTO3
)

var _ manager.VisibilityManager = (*visibilityManagerImpl)(nil)
var _ manager.AdminVisibilityManager = (*visibilityManagerImpl)(nil)

func newVisibilityManagerImpl(
	store store.VisibilityStore,
	logger log.Logger,
	metricsHandler metrics.Handler,
	searchAttributesMapperProvider searchattribute.MapperProvider,
	namespaceRegistry namespace.Registry,
	chasmRegistry *chasm.Registry,
) *visibilityManagerImpl {
	return &visibilityManagerImpl{
		store:                          store,
		logger:                         logger,
		metricsHandler:                 metricsHandler,
		searchAttributesMapperProvider: searchAttributesMapperProvider,
		namespaceRegistry:              namespaceRegistry,
		chasmRegistry:                  chasmRegistry,
	}
}

func (p *visibilityManagerImpl) Close() {
	p.store.Close()
}

func (p *visibilityManagerImpl) GetReadStoreName(_ namespace.Name) string {
	return p.store.GetName()
}

func (p *visibilityManagerImpl) GetStoreNames() []string {
	return []string{p.store.GetName()}
}

func (p *visibilityManagerImpl) HasStoreName(stName string) bool {
	return p.store.GetName() == stName
}

func (p *visibilityManagerImpl) GetIndexName() string {
	return p.store.GetIndexName()
}

func (p *visibilityManagerImpl) ValidateCustomSearchAttributes(
	searchAttributes map[string]any,
) (map[string]any, error) {
	return p.store.ValidateCustomSearchAttributes(searchAttributes)
}

func (p *visibilityManagerImpl) RecordWorkflowExecutionStarted(
	ctx context.Context,
	request *manager.RecordWorkflowExecutionStartedRequest,
) error {
	requestBase, err := p.newInternalVisibilityRequestBase(request.VisibilityRequestBase)
	if err != nil {
		return err
	}
	req := &store.InternalRecordWorkflowExecutionStartedRequest{
		InternalVisibilityRequestBase: requestBase,
	}
	return p.store.RecordWorkflowExecutionStarted(ctx, req)
}

func (p *visibilityManagerImpl) RecordWorkflowExecutionClosed(
	ctx context.Context,
	request *manager.RecordWorkflowExecutionClosedRequest,
) error {
	requestBase, err := p.newInternalVisibilityRequestBase(request.VisibilityRequestBase)
	if err != nil {
		return err
	}
	req := &store.InternalRecordWorkflowExecutionClosedRequest{
		InternalVisibilityRequestBase: requestBase,
		CloseTime:                     request.CloseTime,
		HistoryLength:                 request.HistoryLength,
		HistorySizeBytes:              request.HistorySizeBytes,
		ExecutionDuration:             request.ExecutionDuration,
		StateTransitionCount:          request.StateTransitionCount,
	}
	return p.store.RecordWorkflowExecutionClosed(ctx, req)
}

func (p *visibilityManagerImpl) UpsertWorkflowExecution(
	ctx context.Context,
	request *manager.UpsertWorkflowExecutionRequest,
) error {
	requestBase, err := p.newInternalVisibilityRequestBase(request.VisibilityRequestBase)
	if err != nil {
		return err
	}
	req := &store.InternalUpsertWorkflowExecutionRequest{
		InternalVisibilityRequestBase: requestBase,
	}
	return p.store.UpsertWorkflowExecution(ctx, req)
}

func (p *visibilityManagerImpl) DeleteWorkflowExecution(
	ctx context.Context,
	request *manager.VisibilityDeleteWorkflowExecutionRequest,
) error {
	return p.store.DeleteWorkflowExecution(ctx, request)
}

func (p *visibilityManagerImpl) ListWorkflowExecutions(
	ctx context.Context,
	request *manager.ListWorkflowExecutionsRequestV2,
) (*manager.ListWorkflowExecutionsResponse, error) {
	response, err := p.store.ListWorkflowExecutions(ctx, request)
	if err != nil {
		return nil, err
	}

	return p.convertInternalListResponse(response, request.Namespace)
}

func (p *visibilityManagerImpl) ListChasmExecutions(
	ctx context.Context,
	request *visibilityservice.ListChasmExecutionsRequest,
) (*visibilityservice.ListChasmExecutionsResponse, error) {
	response, err := p.store.ListChasmExecutions(ctx, request)
	if err != nil {
		return nil, err
	}

	rc, ok := p.chasmRegistry.ComponentByID(request.ArchetypeId)
	if !ok {
		return nil, serviceerror.NewInvalidArgument(fmt.Sprintf("unknown archetype ID: %d", request.ArchetypeId))
	}
	mapper := rc.SearchAttributesMapper()

	executions := make([]*chasmspb.VisibilityExecutionInfo, 0, len(response.Executions))
	for _, exec := range response.Executions {
		executionInfo, err := p.convertToChasmExecutionInfo(
			exec,
			mapper,
			namespace.Name(request.Namespace),
		)
		if err != nil {
			return nil, err
		}
		executions = append(executions, executionInfo)
	}

	return &visibilityservice.ListChasmExecutionsResponse{
		Executions:    executions,
		NextPageToken: response.NextPageToken,
	}, nil
}

// convertInternalExecutionToChasmInfo converts a store.InternalExecutionInfo to ChasmExecutionInfo.
func (p *visibilityManagerImpl) convertToChasmExecutionInfo(
	exec *store.InternalExecutionInfo,
	mapper *chasm.VisibilitySearchAttributesMapper,
	namespaceName namespace.Name,
) (*chasmspb.VisibilityExecutionInfo, error) {
	customSAs, chasmSAs := splitSearchAttributes(exec.SearchAttributes)

	chasmAliasedSAs, err := aliasChasmSearchAttributes(chasmSAs, mapper)
	if err != nil {
		return nil, err
	}

	if len(chasmAliasedSAs.GetIndexedFields()) == 0 {
		chasmAliasedSAs = &commonpb.SearchAttributes{
			IndexedFields: make(map[string]*commonpb.Payload),
		}
	}
	// Surface registered system search attribute overrides (e.g. TaskQueue, ExecutionTime), which
	// are stored in dedicated system columns rather than the search attribute blob.
	for field, valueType := range mapper.OverriddenSystemFields() {
		if value, ok := chasmSystemOverrideValue(exec, field); ok {
			chasmAliasedSAs.IndexedFields[field] = sadefs.MustEncodeValue(value, valueType)
		}
	}

	customAliasedSAs, err := searchattribute.AliasFields(
		p.searchAttributesMapperProvider,
		customSAs,
		namespaceName.String(),
	)
	if err != nil {
		return nil, err
	}

	userMemo, chasmMemoPayload, err := splitUserAndChasmMemo(exec)
	if err != nil {
		return nil, err
	}

	return &chasmspb.VisibilityExecutionInfo{
		BusinessId:             exec.WorkflowID,
		RunId:                  exec.RunID,
		StartTime:              timestamppb.New(exec.StartTime),
		CloseTime:              timestamppb.New(exec.CloseTime),
		HistoryLength:          exec.HistoryLength,
		HistorySizeBytes:       exec.HistorySizeBytes,
		StateTransitionCount:   exec.StateTransitionCount,
		ChasmSearchAttributes:  chasmAliasedSAs,
		CustomSearchAttributes: customAliasedSAs,
		Memo:                   userMemo,
		ChasmMemo:              chasmMemoPayload,
	}, nil
}

// chasmSystemOverrideValue returns the value for a registered system search attribute override
// (e.g. TaskQueue, ExecutionTime), read from the dedicated column on InternalExecutionInfo.
// Supported fields must match sadefs.IsChasmOverridableSystem (enforced at registration and by
// TestChasmSystemOverrideReadBridgeCoversOverridableFields).
func chasmSystemOverrideValue(exec *store.InternalExecutionInfo, field string) (any, bool) {
	switch field {
	case sadefs.WorkflowType:
		return exec.TypeName, true
	case sadefs.ExecutionTime:
		return exec.ExecutionTime, true
	case sadefs.TaskQueue:
		return exec.TaskQueue, true
	case sadefs.ParentWorkflowID:
		return exec.ParentWorkflowID, true
	case sadefs.ParentRunID:
		return exec.ParentRunID, true
	case sadefs.RootWorkflowID:
		return exec.RootWorkflowID, true
	case sadefs.RootRunID:
		return exec.RootRunID, true
	default:
		return nil, false
	}
}

// splitSearchAttributes splits decoded search attributes into CHASM and custom attributes.
func splitSearchAttributes(searchAttributes *commonpb.SearchAttributes) (customSAs, chasmSAs *commonpb.SearchAttributes) {
	chasmSAs = &commonpb.SearchAttributes{IndexedFields: make(map[string]*commonpb.Payload)}
	customSAs = &commonpb.SearchAttributes{IndexedFields: make(map[string]*commonpb.Payload)}
	for name, payloadValue := range searchAttributes.GetIndexedFields() {
		if sadefs.IsChasmSearchAttribute(name) {
			chasmSAs.IndexedFields[name] = payloadValue
		} else {
			customSAs.IndexedFields[name] = payloadValue
		}
	}
	return
}

// splitUserAndChasmMemo extracts user memo and CHASM memo from the combined memo.
func splitUserAndChasmMemo(exec *store.InternalExecutionInfo) (userMemo *commonpb.Memo, chasmMemoPayload *commonpb.Payload, err error) {
	combinedMemo, err := deserializeMemo(exec.Memo)
	if err != nil {
		return
	}

	if combinedMemo != nil && isChasmExecution(exec.SearchAttributes) {
		// Archetype exists - split memo into user and chasm parts
		userPayload := combinedMemo.Fields[chasm.UserMemoKey]
		if err := payload.Decode(userPayload, &userMemo); err != nil {
			return nil, nil, serialization.NewDeserializationError(
				enumspb.ENCODING_TYPE_PROTO3, fmt.Errorf("unable to decode user memo from combined memo payload: %w", err))
		}
		chasmMemoPayload = combinedMemo.Fields[chasm.ChasmMemoKey]
	} else {
		// Archetype doesn't match or no combined memo - return entire memo as user memo
		userMemo = combinedMemo
	}
	return
}

func (p *visibilityManagerImpl) CountChasmExecutions(
	ctx context.Context,
	request *visibilityservice.CountChasmExecutionsRequest,
) (*visibilityservice.CountChasmExecutionsResponse, error) {
	internalResp, err := p.store.CountChasmExecutions(ctx, request)
	if err != nil {
		return nil, err
	}

	return p.convertToCountChasmExecutionsResponse(internalResp)
}

func (p *visibilityManagerImpl) CountWorkflowExecutions(
	ctx context.Context,
	request *manager.CountWorkflowExecutionsRequest,
) (*manager.CountWorkflowExecutionsResponse, error) {
	internalResp, err := p.store.CountWorkflowExecutions(ctx, request)
	if err != nil {
		return nil, err
	}

	return p.convertToCountWorkflowExecutionsResponse(internalResp)
}

func (p *visibilityManagerImpl) GetWorkflowExecution(
	ctx context.Context,
	request *manager.GetWorkflowExecutionRequest,
) (*manager.GetWorkflowExecutionResponse, error) {
	response, err := p.store.GetWorkflowExecution(ctx, request)
	if err != nil {
		return nil, err
	}
	execution, err := p.convertToWorkflowExecutionInfo(response.Execution, request.Namespace)
	if err != nil {
		return nil, err
	}
	return &manager.GetWorkflowExecutionResponse{Execution: execution}, err
}

func (p *visibilityManagerImpl) AddSearchAttributes(
	ctx context.Context,
	request *manager.AddSearchAttributesRequest,
) error {
	adminStore, ok := p.store.(store.AdminVisibilityStore)
	if !ok {
		return manager.ErrNotAdminVisibilityStore
	}

	return adminStore.AddSearchAttributes(ctx, request)
}

// AdminListExecutions implements [manager.AdminVisibilityManager].
func (p *visibilityManagerImpl) AdminListExecutions(
	ctx context.Context,
	request *adminservice.ListExecutionsRequest,
) (*adminservice.ListExecutionsResponse, error) {
	adminStore, ok := p.store.(store.AdminVisibilityStore)
	if !ok {
		return nil, manager.ErrNotAdminVisibilityStore
	}

	storeResp, err := adminStore.AdminListExecutions(ctx, request)
	if err != nil {
		return nil, err
	}

	resp := &adminservice.ListExecutionsResponse{
		Executions:    make([]*adminservice.VisibilityExecutionInfo, 0, len(storeResp.Executions)),
		NextPageToken: storeResp.NextPageToken,
	}
	for _, storeExecution := range storeResp.Executions {
		nsName, err := p.namespaceRegistry.GetNamespaceName(namespace.ID(storeExecution.NamespaceID))
		if err != nil {
			// If namespace not found, maybe the namespace was deleted.
			// Log it, and continue with EmptyName.
			p.logger.Warn(
				"failed to get namespace by ID",
				tag.WorkflowNamespaceID(storeExecution.NamespaceID),
				tag.Error(err),
			)
			nsName = namespace.EmptyName
		}

		archetypeID, err := extractArchetypeID(storeExecution.SearchAttributes)
		if err != nil || archetypeID == chasm.UnspecifiedArchetypeID {
			archetypeID = chasm.WorkflowArchetypeID
		}

		execInfo := &adminservice.VisibilityExecutionInfo{
			NamespaceId: storeExecution.NamespaceID,
			Namespace:   nsName.String(),
			ArchetypeId: archetypeID,
			BusinessId:  storeExecution.WorkflowID,
			RunId:       storeExecution.RunID,
			State:       statusToState(storeExecution.Status),
			StartTime:   timestamppb.New(storeExecution.StartTime),
		}
		if storeExecution.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			execInfo.CloseTime = timestamppb.New(storeExecution.CloseTime)
			execInfo.ExecutionDuration = durationpb.New(storeExecution.ExecutionDuration)
			execInfo.HistoryLength = storeExecution.HistoryLength
			execInfo.HistorySizeBytes = storeExecution.HistorySizeBytes
			execInfo.StateTransitionCount = storeExecution.StateTransitionCount
		}
		resp.Executions = append(resp.Executions, execInfo)
	}
	return resp, nil
}

// AdminCountExecutions implements [manager.AdminVisibilityManager].
func (p *visibilityManagerImpl) AdminCountExecutions(
	ctx context.Context,
	request *adminservice.CountExecutionsRequest,
) (*adminservice.CountExecutionsResponse, error) {
	adminStore, ok := p.store.(store.AdminVisibilityStore)
	if !ok {
		return nil, manager.ErrNotAdminVisibilityStore
	}

	storeResp, err := adminStore.AdminCountExecutions(ctx, request)
	if err != nil {
		return nil, err
	}

	resp := &adminservice.CountExecutionsResponse{
		Count: storeResp.Count,
	}
	if len(storeResp.Groups) > 0 {
		resp.Groups = make(
			[]*adminservice.CountExecutionsResponse_AggregationGroup,
			len(storeResp.Groups),
		)
		for i, group := range storeResp.Groups {
			resp.Groups[i] = &adminservice.CountExecutionsResponse_AggregationGroup{
				GroupValues: group.GroupValues,
				Count:       group.Count,
			}
		}
	}
	return resp, nil
}

func (p *visibilityManagerImpl) convertToCountWorkflowExecutionsResponse(
	internal *store.InternalCountExecutionsResponse,
) (*manager.CountWorkflowExecutionsResponse, error) {
	response := &manager.CountWorkflowExecutionsResponse{
		Count: internal.Count,
	}

	if len(internal.Groups) > 0 {
		response.Groups = make([]*workflowservice.CountWorkflowExecutionsResponse_AggregationGroup, 0, len(internal.Groups))
		for _, group := range internal.Groups {
			response.Groups = append(response.Groups, &workflowservice.CountWorkflowExecutionsResponse_AggregationGroup{
				GroupValues: group.GroupValues,
				Count:       group.Count,
			})
		}
	}

	return response, nil
}

func (p *visibilityManagerImpl) convertToCountChasmExecutionsResponse(
	internal *store.InternalCountExecutionsResponse,
) (*visibilityservice.CountChasmExecutionsResponse, error) {
	response := &visibilityservice.CountChasmExecutionsResponse{
		Count: internal.Count,
		Groups: make(
			[]*visibilityservice.CountChasmExecutionsResponse_AggregationGroup,
			len(internal.Groups),
		),
	}

	for k, group := range internal.Groups {
		response.Groups[k] = &visibilityservice.CountChasmExecutionsResponse_AggregationGroup{
			GroupValues: group.GroupValues,
			Count:       group.Count,
		}
	}

	return response, nil
}

func (p *visibilityManagerImpl) newInternalVisibilityRequestBase(
	request *manager.VisibilityRequestBase,
) (*store.InternalVisibilityRequestBase, error) {
	if request == nil {
		return nil, nil
	}
	memoBlob, err := serializeMemo(request.Memo)
	if err != nil {
		return nil, err
	}

	var searchAttrs *commonpb.SearchAttributes
	if len(request.SearchAttributes.GetIndexedFields()) > 0 {
		// Remove any system search attribute from the map.
		// This is necessary because the validation can supress errors when trying
		// to set a value on a system search attribute.
		searchAttrs = &commonpb.SearchAttributes{
			IndexedFields: make(map[string]*commonpb.Payload),
		}
		for key, value := range request.SearchAttributes.IndexedFields {
			if !sadefs.IsSystem(key) {
				searchAttrs.IndexedFields[key] = value
			}
		}
	}

	var (
		parentWorkflowID *string
		parentRunID      *string
	)
	if request.ParentExecution != nil {
		parentWorkflowID = &request.ParentExecution.WorkflowId
		parentRunID = &request.ParentExecution.RunId
	}

	return &store.InternalVisibilityRequestBase{
		NamespaceID:      request.NamespaceID.String(),
		WorkflowID:       request.Execution.GetWorkflowId(),
		RunID:            request.Execution.GetRunId(),
		WorkflowTypeName: request.WorkflowTypeName,
		StartTime:        request.StartTime,
		CreateTime:       request.CreateTime,
		Status:           request.Status,
		ExecutionTime:    request.ExecutionTime,
		TaskID:           request.TaskID,
		ShardID:          request.ShardID,
		TaskQueue:        request.TaskQueue,
		Memo:             memoBlob,
		SearchAttributes: searchAttrs,
		ParentWorkflowID: parentWorkflowID,
		ParentRunID:      parentRunID,
		RootWorkflowID:   request.RootExecution.GetWorkflowId(),
		RootRunID:        request.RootExecution.GetRunId(),
	}, nil
}

func (p *visibilityManagerImpl) convertInternalListResponse(
	internalResponse *store.InternalListExecutionsResponse,
	namespaceName namespace.Name,
) (*manager.ListWorkflowExecutionsResponse, error) {
	if internalResponse == nil {
		return nil, nil
	}

	resp := &manager.ListWorkflowExecutionsResponse{}
	resp.Executions = make([]*workflowpb.WorkflowExecutionInfo, len(internalResponse.Executions))
	for i, execution := range internalResponse.Executions {
		var err error
		resp.Executions[i], err = p.convertToWorkflowExecutionInfo(execution, namespaceName)
		if err != nil {
			return nil, err
		}
	}

	resp.NextPageToken = internalResponse.NextPageToken
	return resp, nil
}

func (p *visibilityManagerImpl) convertToWorkflowExecutionInfo(
	internalExecution *store.InternalExecutionInfo,
	namespaceName namespace.Name,
) (*workflowpb.WorkflowExecutionInfo, error) {
	if internalExecution == nil {
		return nil, nil
	}

	customSAs, _ := splitSearchAttributes(internalExecution.SearchAttributes)
	if statePayload := customSAs.IndexedFields[sadefs.TemporalTimeSkippingState]; statePayload != nil {
		var state *string
		err := payload.Decode(statePayload, &state)
		if err == nil && state != nil {
			switch *state {
			case sadefs.TimeSkippingStateDisabledUnused, sadefs.TimeSkippingStateDisabledUsed,
				sadefs.TimeSkippingStateEnabledUnused, sadefs.TimeSkippingStateEnabledUsed:
				customSAs.IndexedFields[sadefs.TemporalTimeSkippingEnabled] = sadefs.MustEncodeValue((*state)[0] == sadefs.TimeSkippingStateTrue, enumspb.INDEXED_VALUE_TYPE_BOOL)
				customSAs.IndexedFields[sadefs.TemporalTimeSkippingHasSkippedDuration] = sadefs.MustEncodeValue((*state)[1] == sadefs.TimeSkippingStateTrue, enumspb.INDEXED_VALUE_TYPE_BOOL)
			default:
				err = fmt.Errorf("invalid time-skipping visibility state: %q", *state)
			}
		}
		if err != nil {
			// Time skipping is experimental, so omit invalid state and continue serializing the list response.
			// TODO@time-skipping: Remove this fallback when time skipping is no longer experimental.
			delete(customSAs.IndexedFields, sadefs.TemporalTimeSkippingEnabled)
			delete(customSAs.IndexedFields, sadefs.TemporalTimeSkippingHasSkippedDuration)
			p.logger.Warn("Unable to decode time-skipping visibility state",
				tag.WorkflowID(internalExecution.WorkflowID),
				tag.WorkflowRunID(internalExecution.RunID),
				tag.Error(err),
			)
			metrics.ExecutionTimeSkippingTransitionedErrorCounter.With(p.metricsHandler).Record(1, metrics.NamespaceTag(namespaceName.String()))
		}
	}
	delete(customSAs.IndexedFields, sadefs.TemporalTimeSkippingState)
	aliasedCustomSAs, err := searchattribute.AliasFields(p.searchAttributesMapperProvider, customSAs, namespaceName.String())
	if err != nil {
		return nil, err
	}
	userMemo, _, err := splitUserAndChasmMemo(internalExecution)
	if err != nil {
		return nil, err
	}

	executionInfo := &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: internalExecution.WorkflowID,
			RunId:      internalExecution.RunID,
		},
		Type: &commonpb.WorkflowType{
			Name: internalExecution.TypeName,
		},
		StartTime:        timestamppb.New(internalExecution.StartTime),
		ExecutionTime:    timestamppb.New(internalExecution.ExecutionTime),
		Memo:             userMemo,
		SearchAttributes: aliasedCustomSAs,
		TaskQueue:        internalExecution.TaskQueue,
		Status:           internalExecution.Status,
		RootExecution: &commonpb.WorkflowExecution{
			WorkflowId: internalExecution.RootWorkflowID,
			RunId:      internalExecution.RootRunID,
		},
		// TODO: poplulate FirstRunId once it has been added as a system search attribute.
	}

	if internalExecution.ParentWorkflowID != "" {
		executionInfo.ParentExecution = &commonpb.WorkflowExecution{
			WorkflowId: internalExecution.ParentWorkflowID,
			RunId:      internalExecution.ParentRunID,
		}
	}

	// for close records. Running and paused workflows are still open executions and
	// must not have a CloseTime; only truly closed workflows have one.
	if internalExecution.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING &&
		internalExecution.Status != enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED {
		executionInfo.CloseTime = timestamppb.New(internalExecution.CloseTime)
		executionInfo.ExecutionDuration = durationpb.New(internalExecution.ExecutionDuration)
		executionInfo.HistoryLength = internalExecution.HistoryLength
		executionInfo.HistorySizeBytes = internalExecution.HistorySizeBytes
		executionInfo.StateTransitionCount = internalExecution.StateTransitionCount
	}

	// Workflows created before 1.11 have ExecutionTime set to Unix epoch zero time (1/1/1970) for non-cron/non-retry case.
	// Use StartTime as ExecutionTime for this case (if there was a backoff it must be set).
	// Remove this "if" block when ExecutionTime field has actual correct value (added 6/9/21).
	// Affects only non-advanced visibility.
	if !executionInfo.ExecutionTime.AsTime().After(time.Unix(0, 0)) {
		executionInfo.ExecutionTime = timestamppb.New(internalExecution.StartTime)
	}

	return executionInfo, nil
}

func deserializeMemo(data *commonpb.DataBlob) (*commonpb.Memo, error) {
	if data == nil || len(data.Data) == 0 {
		return &commonpb.Memo{}, nil
	}

	switch data.EncodingType {
	case enumspb.ENCODING_TYPE_PROTO3:
		memo := &commonpb.Memo{}
		err := proto.Unmarshal(data.Data, memo)
		if err != nil {
			return nil, serialization.NewDeserializationError(
				enumspb.ENCODING_TYPE_PROTO3, fmt.Errorf("unable to deserialize memo from data blob: %w", err))
		}
		return memo, nil
	default:
		return nil, serialization.NewUnknownEncodingTypeError(data.GetEncodingType().String(), enumspb.ENCODING_TYPE_PROTO3)
	}
}

func serializeMemo(memo *commonpb.Memo) (*commonpb.DataBlob, error) {
	if memo == nil {
		memo = &commonpb.Memo{}
	}

	data, err := proto.Marshal(memo)
	if err != nil {
		return nil, serviceerror.NewInternalf("Unable to serialize memo to data blob: %v", err)
	}

	return &commonpb.DataBlob{
		Data:         data,
		EncodingType: MemoEncoding,
	}, nil
}

func isChasmExecution(searchAttributes *commonpb.SearchAttributes) bool {
	archetypeID, err := extractArchetypeID(searchAttributes)
	return err == nil && archetypeID != chasm.UnspecifiedArchetypeID
}

func extractArchetypeID(searchAttributes *commonpb.SearchAttributes) (chasm.ArchetypeID, error) {
	valuePayload, ok := searchAttributes.GetIndexedFields()[sadefs.TemporalNamespaceDivision]
	if !ok {
		return chasm.UnspecifiedArchetypeID, nil
	}

	var value string
	err := payload.Decode(valuePayload, &value)
	if err != nil {
		return chasm.UnspecifiedArchetypeID, err
	}

	archetypeID, err := strconv.Atoi(value)
	return chasm.ArchetypeID(archetypeID), err
}

// aliasChasmSearchAttributes aliases CHASM search attribute field names.
// This function mirrors the pattern of searchattribute.AliasFields for custom search attributes.
func aliasChasmSearchAttributes(
	searchAttributes *commonpb.SearchAttributes,
	mapper *chasm.VisibilitySearchAttributesMapper,
) (*commonpb.SearchAttributes, error) {
	if mapper == nil || len(searchAttributes.GetIndexedFields()) == 0 {
		return nil, nil
	}

	result := &commonpb.SearchAttributes{
		IndexedFields: make(map[string]*commonpb.Payload),
	}
	for fieldName, saPayload := range searchAttributes.GetIndexedFields() {
		if !sadefs.IsChasmSearchAttribute(fieldName) {
			continue
		}

		aliasName, err := mapper.Alias(fieldName)
		if err != nil {
			// Silently ignore serviceerror.InvalidArgument because it indicates unregistered field.
			// INFO: Chasm search attributes must be registered with the CHASM Registry using the WithSearchAttributes() option.
			if _, ok := errors.AsType[*serviceerror.InvalidArgument](err); ok {
				continue
			}
			return nil, err
		}

		result.IndexedFields[aliasName] = saPayload
	}

	return result, nil
}

// statusToState is best effort translation of execution status to execution state
// since there is no 1-1 mapping between them.
func statusToState(status enumspb.WorkflowExecutionStatus) enumsspb.WorkflowExecutionState {
	switch status {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED:
		return enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW,
		enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
		return enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
	default:
		return enumsspb.WORKFLOW_EXECUTION_STATE_UNSPECIFIED
	}
}
