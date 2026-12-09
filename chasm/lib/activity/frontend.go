package activity

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	apiactivitypb "go.temporal.io/api/activity/v1" //nolint:importas
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/headers"
	commonlinks "go.temporal.io/server/common/links"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/searchattribute"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type FrontendHandler interface {
	StartActivityExecution(ctx context.Context, req *workflowservice.StartActivityExecutionRequest) (*workflowservice.StartActivityExecutionResponse, error)
	DescribeActivityExecution(ctx context.Context, req *workflowservice.DescribeActivityExecutionRequest) (*workflowservice.DescribeActivityExecutionResponse, error)
	PollActivityExecution(ctx context.Context, req *workflowservice.PollActivityExecutionRequest) (*workflowservice.PollActivityExecutionResponse, error)
	CountActivityExecutions(context.Context, *workflowservice.CountActivityExecutionsRequest) (*workflowservice.CountActivityExecutionsResponse, error)
	DeleteActivityExecution(context.Context, *workflowservice.DeleteActivityExecutionRequest) (*workflowservice.DeleteActivityExecutionResponse, error)
	ListActivityExecutions(context.Context, *workflowservice.ListActivityExecutionsRequest) (*workflowservice.ListActivityExecutionsResponse, error)
	RequestCancelActivityExecution(context.Context, *workflowservice.RequestCancelActivityExecutionRequest) (*workflowservice.RequestCancelActivityExecutionResponse, error)
	TerminateActivityExecution(context.Context, *workflowservice.TerminateActivityExecutionRequest) (*workflowservice.TerminateActivityExecutionResponse, error)
	PauseActivityExecution(context.Context, *workflowservice.PauseActivityExecutionRequest) (*workflowservice.PauseActivityExecutionResponse, error)
	UnpauseActivityExecution(context.Context, *workflowservice.UnpauseActivityExecutionRequest) (*workflowservice.UnpauseActivityExecutionResponse, error)
	ResetActivityExecution(context.Context, *workflowservice.ResetActivityExecutionRequest) (*workflowservice.ResetActivityExecutionResponse, error)
	UpdateActivityExecutionOptions(context.Context, *workflowservice.UpdateActivityExecutionOptionsRequest) (*workflowservice.UpdateActivityExecutionOptionsResponse, error)
	IsStandaloneActivityEnabled(namespaceName string) bool
}

var ErrStandaloneActivityDisabled = serviceerror.NewUnimplemented("Standalone activity is disabled")

var ErrStandaloneActivityOperatorCommandsDisabled = serviceerror.NewUnimplemented("Standalone activity operator commands are disabled")

type frontendHandler struct {
	FrontendHandler
	callbackValidator callbacks.Validator
	linkValidator     commonlinks.Validator
	client            activitypb.ActivityServiceClient
	batchClient       activitypb.ActivityBatchHistoryServiceClient
	serverBatcher     *serverBatchBuffer
	timeSource        clock.TimeSource
	config            *Config
	logger            log.Logger
	metricsHandler    metrics.Handler
	namespaceRegistry namespace.Registry
	saMapperProvider  searchattribute.MapperProvider
	saValidator       *searchattribute.Validator
}

// NewFrontendHandler creates a new FrontendHandler instance for processing activity frontend requests.
func NewFrontendHandler(
	callbackValidator callbacks.Validator,
	linkValidator commonlinks.Validator,
	client activitypb.ActivityServiceClient,
	batchClient activitypb.ActivityBatchHistoryServiceClient,
	timeSource clock.TimeSource,
	config *Config,
	logger log.Logger,
	metricsHandler metrics.Handler,
	namespaceRegistry namespace.Registry,
	saMapperProvider searchattribute.MapperProvider,
	saValidator *searchattribute.Validator,
) FrontendHandler {
	handler := &frontendHandler{
		callbackValidator: callbackValidator,
		linkValidator:     linkValidator,
		client:            client,
		batchClient:       batchClient,
		timeSource:        timeSource,
		config:            config,
		logger:            logger,
		metricsHandler:    metricsHandler,
		namespaceRegistry: namespaceRegistry,
		saMapperProvider:  saMapperProvider,
		saValidator:       saValidator,
	}
	handler.serverBatcher = newServerBatchBuffer(timeSource, handler.flushServerBatch)
	return handler
}

// IsStandaloneActivityEnabled checks if standalone activities are enabled for the given namespace
func (h *frontendHandler) IsStandaloneActivityEnabled(namespaceName string) bool {
	return h.config.Enabled(namespaceName)
}

// StartActivityExecution initiates a standalone activity execution in the specified namespace.
// It validates the request, resolves the namespace ID, applies default configurations,
// and forwards the request to the activity service handler.
//
// The method performs the following steps:
// 1. Resolves the namespace name to its internal ID
// 2. Validates and populates request fields (timeouts, retry policies, search attributes). The request is cloned
// before mutation to preserve the original for retries.
// 3. Sends the request to the history activity service.
func (h *frontendHandler) StartActivityExecution(ctx context.Context, req *workflowservice.StartActivityExecutionRequest) (*workflowservice.StartActivityExecutionResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	modifiedReq, err := h.validateAndPopulateStartRequest(ctx, req, namespaceID)
	if err != nil {
		return nil, err
	}

	if h.usesServerBatching(req.GetNamespace(), modifiedReq.GetActivityId()) {
		return h.startServerBatchedActivity(ctx, namespaceID.String(), modifiedReq)
	}

	resp, err := h.client.StartActivityExecution(ctx, &activitypb.StartActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: modifiedReq,
	})

	return resp.GetFrontendResponse(), err
}

// DescribeActivityExecution queries current activity state, optionally as a long-poll that waits
// for any state change.
func (h *frontendHandler) DescribeActivityExecution(
	ctx context.Context,
	req *workflowservice.DescribeActivityExecutionRequest,
) (*workflowservice.DescribeActivityExecutionResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	err := validateAndNormalizeDescribeActivityExecutionRequest(
		req,
		h.config.MaxIDLengthLimit(),
	)
	if err != nil {
		return nil, err
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := h.client.DescribeActivityExecution(ctx, &activitypb.DescribeActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	return resp.GetFrontendResponse(), err
}

// PollActivityExecution long-polls for activity outcome.
func (h *frontendHandler) PollActivityExecution(
	ctx context.Context,
	req *workflowservice.PollActivityExecutionRequest,
) (*workflowservice.PollActivityExecutionResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	err := validateAndNormalizePollActivityExecutionRequest(
		req,
		h.config.MaxIDLengthLimit(),
	)
	if err != nil {
		return nil, err
	}
	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}
	if h.usesServerBatching(req.GetNamespace(), req.GetActivityId()) {
		return h.pollServerBatchedActivity(ctx, namespaceID.String(), req)
	}

	resp, err := h.client.PollActivityExecution(ctx, &activitypb.PollActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	return resp.GetFrontendResponse(), err
}

// ListActivityExecutions lists activity executions matching the query in the request.
func (h *frontendHandler) ListActivityExecutions(
	ctx context.Context,
	req *workflowservice.ListActivityExecutionsRequest,
) (*workflowservice.ListActivityExecutionsResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	pageSize := req.GetPageSize()
	if maxPageSize := int32(h.config.VisibilityMaxPageSize(req.GetNamespace())); pageSize <= 0 || pageSize > maxPageSize {
		pageSize = maxPageSize
	}

	resp, err := chasm.ListExecutions[*Activity, *emptypb.Empty](ctx, &chasm.ListExecutionsRequest{
		NamespaceName: req.GetNamespace(),
		PageSize:      int(pageSize),
		NextPageToken: req.GetNextPageToken(),
		Query:         req.GetQuery(),
	})
	if err != nil {
		return nil, err
	}

	executions := make([]*apiactivitypb.ActivityExecutionListInfo, 0, len(resp.Executions))
	for _, exec := range resp.Executions {
		activityType, _ := chasm.SearchAttributeValue(exec.ChasmSearchAttributes, TypeSearchAttribute)
		taskQueue, _ := chasm.SearchAttributeValue(exec.ChasmSearchAttributes, chasm.SearchAttributeTaskQueue)
		statusStr, _ := chasm.SearchAttributeValue(exec.ChasmSearchAttributes, StatusSearchAttribute)
		status, _ := enumspb.ActivityExecutionStatusFromString(statusStr)

		info := &apiactivitypb.ActivityExecutionListInfo{
			ActivityId:           exec.BusinessID,
			RunId:                exec.RunID,
			ScheduleTime:         timestamppb.New(exec.StartTime),
			StateTransitionCount: exec.StateTransitionCount,
			StateSizeBytes:       exec.HistorySizeBytes,
			SearchAttributes:     &commonpb.SearchAttributes{IndexedFields: exec.CustomSearchAttributes},
			ActivityType:         &commonpb.ActivityType{Name: activityType},
			TaskQueue:            taskQueue,
			Status:               status,
		}
		if !exec.CloseTime.IsZero() {
			info.CloseTime = timestamppb.New(exec.CloseTime)
			if !exec.StartTime.IsZero() {
				info.ExecutionDuration = durationpb.New(exec.CloseTime.Sub(exec.StartTime))
			}
		}
		if executionTime, ok := chasm.SearchAttributeValue(exec.ChasmSearchAttributes, chasm.SearchAttributeExecutionTime); ok {
			info.ExecutionTime = timestamppb.New(executionTime)
		}
		executions = append(executions, info)
	}

	return &workflowservice.ListActivityExecutionsResponse{
		Executions:    executions,
		NextPageToken: resp.NextPageToken,
	}, nil
}

// CountActivityExecutions counts activity executions matching the query in the request.
func (h *frontendHandler) CountActivityExecutions(
	ctx context.Context,
	req *workflowservice.CountActivityExecutionsRequest,
) (*workflowservice.CountActivityExecutionsResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	resp, err := chasm.CountExecutions[*Activity](ctx, &chasm.CountExecutionsRequest{
		NamespaceName: req.GetNamespace(),
		Query:         req.GetQuery(),
	})
	if err != nil {
		return nil, err
	}

	groups := make([]*workflowservice.CountActivityExecutionsResponse_AggregationGroup, 0, len(resp.Groups))
	for _, g := range resp.Groups {
		groups = append(groups, &workflowservice.CountActivityExecutionsResponse_AggregationGroup{
			GroupValues: g.Values,
			Count:       g.Count,
		})
	}

	return &workflowservice.CountActivityExecutionsResponse{
		Count:  resp.Count,
		Groups: groups,
	}, nil
}

// DeleteActivityExecution terminates and schedules a standalone activity execution for deletion.
func (h *frontendHandler) DeleteActivityExecution(
	ctx context.Context,
	req *workflowservice.DeleteActivityExecutionRequest,
) (*workflowservice.DeleteActivityExecutionResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	if err := validateAndNormalizeDeleteActivityExecutionRequest(req, h.config.MaxIDLengthLimit()); err != nil {
		return nil, err
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	_, err = h.client.DeleteActivityExecution(ctx, &activitypb.DeleteActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}

	return &workflowservice.DeleteActivityExecutionResponse{}, nil
}

// TerminateActivityExecution terminates a standalone activity execution
func (h *frontendHandler) TerminateActivityExecution(
	ctx context.Context,
	req *workflowservice.TerminateActivityExecutionRequest,
) (*workflowservice.TerminateActivityExecutionResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	namespaceName := req.GetNamespace()
	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(namespaceName))
	if err != nil {
		return nil, err
	}

	if err := validateAndNormalizeTerminateActivityExecutionRequest(
		req,
		h.config.MaxIDLengthLimit(),
		h.config.BlobSizeLimitError,
		h.config.BlobSizeLimitWarn,
		h.logger); err != nil {
		return nil, err
	}

	_, err = h.client.TerminateActivityExecution(ctx, &activitypb.TerminateActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}

	return &workflowservice.TerminateActivityExecutionResponse{}, nil
}

func (h *frontendHandler) RequestCancelActivityExecution(
	ctx context.Context,
	req *workflowservice.RequestCancelActivityExecutionRequest,
) (*workflowservice.RequestCancelActivityExecutionResponse, error) {
	if !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	if err := validateAndNormalizeRequestCancelActivityExecutionRequest(
		req,
		h.config.MaxIDLengthLimit(),
		h.config.BlobSizeLimitError,
		h.config.BlobSizeLimitWarn,
		h.logger); err != nil {
		return nil, err
	}

	_, err = h.client.RequestCancelActivityExecution(ctx, &activitypb.RequestCancelActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}

	return &workflowservice.RequestCancelActivityExecutionResponse{}, nil
}

func (h *frontendHandler) validateAndPopulateStartRequest(
	ctx context.Context,
	req *workflowservice.StartActivityExecutionRequest,
	namespaceID namespace.ID,
) (*workflowservice.StartActivityExecutionRequest, error) {
	// Since validation mutates the request, clone it first so that retries use the original
	// request. However if the client did not set a request ID then set that before cloning so that
	// retries use the same request ID.
	if req.GetRequestId() == "" {
		req.RequestId = uuid.NewString()
	}
	req = common.CloneProto(req)
	activityType := req.ActivityType.GetName()
	maxIDLengthLimit := h.config.MaxIDLengthLimit()
	nexusSerializationContext := req.GetPropagatedNexusSerializationContext()
	if err := validatePropagatedNexusSerializationContext(nexusSerializationContext, maxIDLengthLimit); err != nil {
		return nil, err
	}

	if req.RetryPolicy == nil {
		req.RetryPolicy = &commonpb.RetryPolicy{}
	}

	if err := validateStartDelay(req.GetStartDelay()); err != nil {
		return nil, err
	}
	if req.GetStartDelay().AsDuration() > 0 && !h.config.StartDelayEnabled(req.GetNamespace()) {
		return nil, serviceerror.NewInvalidArgument("start_delay is not enabled for this namespace")
	}
	if req.GetRequestEagerExecution() &&
		(!h.config.EnableEagerStart(req.GetNamespace()) || req.GetStartDelay().AsDuration() > 0) {
		req.RequestEagerExecution = false
	}

	opts := activityOptionsFromStartRequest(req)
	err := ValidateAndNormalizeStandaloneActivity(
		req.ActivityId,
		activityType,
		h.config.DefaultActivityRetryPolicy,
		maxIDLengthLimit,
		namespace.Name(req.GetNamespace()),
		opts,
		req.Priority,
	)
	if err != nil {
		return nil, err
	}
	applyActivityOptionsToStartRequest(opts, req)

	err = validateAndNormalizeStartRequest(
		req,
		h.config,
		h.logger,
		h.saMapperProvider,
		h.saValidator,
	)
	if err != nil {
		return nil, err
	}

	if cbs := req.GetCompletionCallbacks(); len(cbs) > 0 {
		if !h.config.EnableCallbacks(req.GetNamespace()) {
			return nil, serviceerror.NewInvalidArgument("completion callbacks are not enabled for this namespace")
		}
		opts := callbacks.ValidatorOptions{
			EnabledKinds: h.config.EnabledCallbackKinds(req.GetNamespace()),
		}
		if err := h.callbackValidator.Validate(ctx, req.GetNamespace(), cbs, opts); err != nil {
			return nil, err
		}
	}

	if err := h.linkValidator.Validate(req.GetNamespace(), req.GetLinks(), req.GetCompletionCallbacks()); err != nil {
		return nil, err
	}

	if err := validateOnConflictOptions(req); err != nil {
		return nil, err
	}

	return req, nil
}

// activityOptionsFromStartRequest builds an ActivityOptions from the inlined fields
// of a StartActivityExecutionRequest for use with shared validation logic.
func activityOptionsFromStartRequest(req *workflowservice.StartActivityExecutionRequest) *apiactivitypb.ActivityOptions {
	return &apiactivitypb.ActivityOptions{
		TaskQueue:              req.TaskQueue,
		ScheduleToCloseTimeout: req.ScheduleToCloseTimeout,
		ScheduleToStartTimeout: req.ScheduleToStartTimeout,
		StartToCloseTimeout:    req.StartToCloseTimeout,
		HeartbeatTimeout:       req.HeartbeatTimeout,
		RetryPolicy:            req.RetryPolicy,
	}
}

func (h *frontendHandler) PauseActivityExecution(
	ctx context.Context,
	req *workflowservice.PauseActivityExecutionRequest,
) (*workflowservice.PauseActivityExecutionResponse, error) {
	if req.GetWorkflowId() == "" && !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}
	if req.GetWorkflowId() == "" && !h.config.EnableStandaloneActivityOperatorCommands(req.GetNamespace()) {
		return nil, ErrStandaloneActivityOperatorCommandsDisabled
	}

	if err := validateAndNormalizePauseActivityExecutionRequest(
		req,
		h.config.MaxIDLengthLimit(),
		h.config.BlobSizeLimitError,
		h.config.BlobSizeLimitWarn,
		h.logger); err != nil {
		return nil, err
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	_, err = h.client.PauseActivityExecution(ctx, &activitypb.PauseActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}
	return &workflowservice.PauseActivityExecutionResponse{}, nil
}

func (h *frontendHandler) UnpauseActivityExecution(
	ctx context.Context,
	req *workflowservice.UnpauseActivityExecutionRequest,
) (*workflowservice.UnpauseActivityExecutionResponse, error) {
	if req.GetWorkflowId() == "" && !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}
	if req.GetWorkflowId() == "" && !h.config.EnableStandaloneActivityOperatorCommands(req.GetNamespace()) {
		return nil, ErrStandaloneActivityOperatorCommandsDisabled
	}

	if err := validateAndNormalizeUnpauseActivityExecutionRequest(req, h.config.MaxIDLengthLimit()); err != nil {
		return nil, err
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	_, err = h.client.UnpauseActivityExecution(ctx, &activitypb.UnpauseActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}
	return &workflowservice.UnpauseActivityExecutionResponse{}, nil
}

func (h *frontendHandler) ResetActivityExecution(
	ctx context.Context,
	req *workflowservice.ResetActivityExecutionRequest,
) (*workflowservice.ResetActivityExecutionResponse, error) {
	if req.GetWorkflowId() == "" && !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}
	if req.GetWorkflowId() == "" && !h.config.EnableStandaloneActivityOperatorCommands(req.GetNamespace()) {
		return nil, ErrStandaloneActivityOperatorCommandsDisabled
	}

	if err := validateAndNormalizeResetActivityExecutionRequest(req, h.config.MaxIDLengthLimit()); err != nil {
		return nil, err
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	_, err = h.client.ResetActivityExecution(ctx, &activitypb.ResetActivityExecutionRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}
	return &workflowservice.ResetActivityExecutionResponse{}, nil
}

func (h *frontendHandler) UpdateActivityExecutionOptions(
	ctx context.Context,
	req *workflowservice.UpdateActivityExecutionOptionsRequest,
) (*workflowservice.UpdateActivityExecutionOptionsResponse, error) {
	if req.GetWorkflowId() == "" && !h.config.Enabled(req.GetNamespace()) {
		return nil, ErrStandaloneActivityDisabled
	}
	if req.GetWorkflowId() == "" && !h.config.EnableStandaloneActivityOperatorCommands(req.GetNamespace()) {
		return nil, ErrStandaloneActivityOperatorCommandsDisabled
	}

	if err := validateAndNormalizeUpdateActivityExecutionOptionsRequest(
		req,
		h.config.DefaultActivityRetryPolicy,
		h.config.MaxIDLengthLimit(),
	); err != nil {
		return nil, err
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := h.client.UpdateActivityExecutionOptions(ctx, &activitypb.UpdateActivityExecutionOptionsRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}
	return &workflowservice.UpdateActivityExecutionOptionsResponse{
		ActivityOptions: resp.GetFrontendResponse().GetActivityOptions(),
	}, nil
}

// applyActivityOptionsToStartRequest copies normalized values from ActivityOptions back to the StartActivityExecutionRequest.
func applyActivityOptionsToStartRequest(opts *apiactivitypb.ActivityOptions, req *workflowservice.StartActivityExecutionRequest) {
	req.TaskQueue = opts.TaskQueue
	req.ScheduleToCloseTimeout = opts.ScheduleToCloseTimeout
	req.ScheduleToStartTimeout = opts.ScheduleToStartTimeout
	req.StartToCloseTimeout = opts.StartToCloseTimeout
	req.HeartbeatTimeout = opts.HeartbeatTimeout
	req.RetryPolicy = opts.RetryPolicy
}

const (
	serverBatchMaxPendingItems = 2048
	serverBatchMaxPendingBytes = 16 * 1024 * 1024
	serverBatchMaxSize         = 16
	serverBatchMaxWait         = time.Second
	serverBatchCommitTimeout   = 10 * time.Second
)

type serverBatchKey struct {
	namespaceID   string
	taskQueue     string
	activityType  string
	principalType string
	principalName string
}

type serverBatchResult struct {
	response *workflowservice.StartActivityExecutionResponse
	err      error
}

type serverBatchEntry struct {
	ctx      context.Context
	request  *workflowservice.StartActivityExecutionRequest
	queuedAt time.Time
	result   chan serverBatchResult
}

type serverBatchGroup struct {
	entries  []*serverBatchEntry
	bytes    int
	maxSize  int
	deadline time.Time
	timer    clock.Timer
}

type serverBatchBuffer struct {
	mu           sync.Mutex
	clock        clock.TimeSource
	flush        func(serverBatchKey, []*serverBatchEntry)
	groups       map[serverBatchKey]*serverBatchGroup
	pendingItems int
	pendingBytes int
}

func newServerBatchBuffer(
	timeSource clock.TimeSource,
	flush func(serverBatchKey, []*serverBatchEntry),
) *serverBatchBuffer {
	return &serverBatchBuffer{
		clock:  timeSource,
		flush:  flush,
		groups: make(map[serverBatchKey]*serverBatchGroup),
	}
}

func (b *serverBatchBuffer) enqueue(
	ctx context.Context,
	key serverBatchKey,
	request *workflowservice.StartActivityExecutionRequest,
	maxSize int,
	wait time.Duration,
) (*serverBatchEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	size := request.Size()
	if size > maxCollectionRequestBytes {
		return nil, serviceerror.NewInvalidArgument("standalone activity start is too large to batch")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.pendingItems >= serverBatchMaxPendingItems || b.pendingBytes+size > serverBatchMaxPendingBytes {
		return nil, serviceerror.NewUnavailable("standalone activity batch buffer is full")
	}

	now := b.clock.Now()
	group := b.groups[key]
	if group != nil && (!now.Before(group.deadline) || group.bytes+size > maxCollectionRequestBytes) {
		b.flushLocked(key, group)
		group = nil
	}
	if group == nil {
		group = &serverBatchGroup{maxSize: maxSize, deadline: now.Add(wait)}
		b.groups[key] = group
		if maxSize > 1 && wait > 0 {
			group.timer = b.clock.AfterFunc(wait, func() {
				// A synchronous clock may hold its own lock while calling this function.
				go b.flushExpired(key, group)
			})
		}
	}

	entry := &serverBatchEntry{
		ctx:      ctx,
		request:  request,
		queuedAt: now,
		result:   make(chan serverBatchResult, 1),
	}
	group.entries = append(group.entries, entry)
	group.bytes += size
	b.pendingItems++
	b.pendingBytes += size

	if len(group.entries) == group.maxSize || group.timer == nil {
		b.flushLocked(key, group)
	}
	return entry, nil
}

func (b *serverBatchBuffer) flushLocked(key serverBatchKey, group *serverBatchGroup) {
	delete(b.groups, key)
	if group.timer != nil {
		group.timer.Stop()
	}
	go b.flushGroup(key, group)
}

func (b *serverBatchBuffer) flushExpired(key serverBatchKey, group *serverBatchGroup) {
	b.mu.Lock()
	if b.groups[key] != group {
		b.mu.Unlock()
		return
	}
	delete(b.groups, key)
	b.mu.Unlock()
	b.flushGroup(key, group)
}

func (b *serverBatchBuffer) flushGroup(key serverBatchKey, group *serverBatchGroup) {
	defer func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.pendingItems -= len(group.entries)
		b.pendingBytes -= group.bytes
	}()
	b.flush(key, group.entries)
}

func (h *frontendHandler) usesServerBatching(namespaceName string, activityID string) bool {
	if h.config.ServerBatchActivityIDPrefix == nil {
		return false
	}
	prefix := h.config.ServerBatchActivityIDPrefix(namespaceName)
	return prefix != "" && strings.HasPrefix(activityID, prefix)
}

func (h *frontendHandler) startServerBatchedActivity(
	ctx context.Context,
	namespaceID string,
	req *workflowservice.StartActivityExecutionRequest,
) (*workflowservice.StartActivityExecutionResponse, error) {
	if !h.config.EnableServerBatching(req.GetNamespace()) {
		location, err := h.getBatchLocation(ctx, namespaceID, req.GetActivityId(), false)
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, serviceerror.NewFailedPrecondition("standalone activity server batching is disabled")
		}
		if err != nil {
			return nil, err
		}
		return h.resumeBatchedActivity(ctx, req, namespaceID, location)
	}

	lifetime := req.GetScheduleToCloseTimeout().AsDuration()
	if lifetime <= 0 || lifetime > serverBatchMaxLifetime || req.GetRequestEagerExecution() ||
		len(req.GetSearchAttributes().GetIndexedFields()) != 0 ||
		len(req.GetCompletionCallbacks()) != 0 || len(req.GetLinks()) != 0 || req.GetOnConflictOptions() != nil {
		return nil, serviceerror.NewInvalidArgument("server-batched activities require a schedule-to-close timeout of at most five minutes and no eager execution, search attributes, callbacks, links, or conflict options")
	}

	principal := headers.GetPrincipal(ctx)
	key := serverBatchKey{
		namespaceID:   namespaceID,
		taskQueue:     req.GetTaskQueue().GetName(),
		activityType:  req.GetActivityType().GetName(),
		principalType: principal.GetType(),
		principalName: principal.GetName(),
	}
	size := max(1, min(serverBatchMaxSize, h.config.ServerBatchMaxSize(req.GetNamespace())))
	wait := max(0, min(serverBatchMaxWait, h.config.ServerBatchMaxWait(req.GetNamespace())))
	entry, err := h.serverBatcher.enqueue(ctx, key, req, size, wait)
	if err != nil {
		return nil, err
	}
	select {
	case result := <-entry.result:
		return result.response, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (h *frontendHandler) flushServerBatch(key serverBatchKey, entries []*serverBatchEntry) {
	first := entries[0]
	namespaceID := key.namespaceID
	md := h.metricsHandler.WithTags(metrics.NamespaceTag(first.request.GetNamespace()))

	// Admission already ran for each request. Use a server deadline and the common principal
	// so one caller timing out cannot abort commits for other callers.
	ctx := headers.SetCallerInfo(context.Background(), headers.GetCallerInfo(first.ctx))
	ctx = headers.SetPrincipal(ctx, &commonpb.Principal{Type: key.principalType, Name: key.principalName})
	ctx, cancel := context.WithTimeout(ctx, serverBatchCommitTimeout)
	defer cancel()

	now := h.timeSource.Now()
	requests := make([]*workflowservice.StartActivityExecutionRequest, 0, len(entries))
	seen := make(map[string]*workflowservice.StartActivityExecutionRequest, len(entries))
	for _, entry := range entries {
		serverBatchWaitMetric.With(md).Record(now.Sub(entry.queuedAt))
		if err := entry.ctx.Err(); err != nil {
			entry.result <- serverBatchResult{err: err}
			continue
		}
		id := entry.request.GetActivityId()
		if _, ok := seen[id]; !ok {
			seen[id] = entry.request
			requests = append(requests, entry.request)
		}
	}
	if len(requests) == 0 {
		return
	}
	serverBatchBufferSizeMetric.With(md).Record(1, metrics.StringTag("batch_size", strconv.Itoa(len(requests))))

	outcomes := h.commitBufferedStarts(ctx, namespaceID, requests)
	for _, entry := range entries {
		if entry.ctx.Err() != nil {
			continue
		}
		outcome := outcomes[entry.request.GetActivityId()]
		if outcome.err != nil {
			entry.result <- serverBatchResult{err: outcome.err}
			continue
		}
		created := outcome.created && seen[entry.request.GetActivityId()] == entry.request
		response, err := batchedActivityStartResponse(entry.request, outcome.location, outcome.runID, created)
		entry.result <- serverBatchResult{response: response, err: err}
	}
}

type serverBatchOutcome struct {
	location *activitypb.ActivityBatchLocation
	runID    string
	created  bool
	err      error
}

func (h *frontendHandler) commitBufferedStarts(
	ctx context.Context,
	namespaceID string,
	requests []*workflowservice.StartActivityExecutionRequest,
) map[string]serverBatchOutcome {
	outcomes := make(map[string]serverBatchOutcome, len(requests))
	for len(requests) > 0 {
		leader := requests[0]
		leaderID := leader.GetActivityId()
		proposal := &activitypb.ActivityBatchLocation{
			CollectionId:  primitives.NewUUID().String(),
			LeaderId:      leaderID,
			RequestId:     leader.GetRequestId(),
			ProposedItems: requests,
		}
		winner, err := h.reserveBatchItem(ctx, namespaceID, leaderID, proposal)
		if err != nil {
			for _, req := range requests {
				outcomes[req.GetActivityId()] = serverBatchOutcome{err: err}
			}
			break
		}
		if winner.GetCollectionId() != proposal.GetCollectionId() {
			outcomes[leaderID] = h.resolveBatchedStart(ctx, namespaceID, leader, winner)
			requests = requests[1:]
			continue
		}

		locations, committed, err := h.commitReservedBatch(ctx, namespaceID, winner, requests)
		for index, req := range requests {
			if err != nil {
				outcomes[req.GetActivityId()] = serverBatchOutcome{err: err}
				continue
			}
			location := locations[index]
			if location.GetCollectionId() == winner.GetCollectionId() {
				outcomes[req.GetActivityId()] = serverBatchOutcome{
					location: location,
					runID:    committed.GetRunId(),
					created:  committed.GetCreated(),
				}
				continue
			}
			outcomes[req.GetActivityId()] = h.resolveBatchedStart(ctx, namespaceID, req, location)
		}
		break
	}
	return outcomes
}

func (h *frontendHandler) commitReservedBatch(
	ctx context.Context,
	namespaceID string,
	leader *activitypb.ActivityBatchLocation,
	requests []*workflowservice.StartActivityExecutionRequest,
) ([]*activitypb.ActivityBatchLocation, *activitypb.CommitActivityBatchResponse, error) {
	locations := make([]*activitypb.ActivityBatchLocation, len(requests))
	locations[0] = leader
	group, reserveCtx := errgroup.WithContext(ctx)
	for i, request := range requests[1:] {
		group.Go(func() error {
			location, err := h.reserveBatchItem(reserveCtx, namespaceID, request.GetActivityId(), &activitypb.ActivityBatchLocation{
				CollectionId: leader.GetCollectionId(),
				LeaderId:     leader.GetLeaderId(),
				ReservedAt:   leader.GetReservedAt(),
				RequestId:    request.GetRequestId(),
			})
			locations[i+1] = location
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, nil, err
	}

	winners := make([]*workflowservice.StartActivityExecutionRequest, 0, len(requests))
	locatorRunIDs := make([]string, 0, len(requests))
	for i, request := range requests {
		if locations[i].GetCollectionId() == leader.GetCollectionId() {
			winners = append(winners, request)
			locatorRunIDs = append(locatorRunIDs, locations[i].GetLocatorRunId())
		}
	}
	start := h.timeSource.Now()
	response, err := h.batchClient.CommitActivityBatch(ctx, &activitypb.CommitActivityBatchRequest{
		NamespaceId:   namespaceID,
		CollectionId:  leader.GetCollectionId(),
		ReservedAt:    leader.GetReservedAt(),
		Items:         winners,
		LocatorRunIds: locatorRunIDs,
	})
	md := h.metricsHandler.WithTags(metrics.NamespaceTag(requests[0].GetNamespace()))
	serverBatchCommitMetric.With(md).Record(h.timeSource.Since(start))
	if err == nil && response.GetCreated() {
		serverBatchSizeMetric.With(md).Record(1, metrics.StringTag("batch_size", strconv.Itoa(len(winners))))
	}
	return locations, response, err
}

func (h *frontendHandler) resumeBatchedActivity(
	ctx context.Context,
	req *workflowservice.StartActivityExecutionRequest,
	namespaceID string,
	location *activitypb.ActivityBatchLocation,
) (*workflowservice.StartActivityExecutionResponse, error) {
	outcome := h.resolveBatchedStart(ctx, namespaceID, req, location)
	if outcome.err != nil {
		return nil, outcome.err
	}
	return batchedActivityStartResponse(req, location, outcome.runID, outcome.created)
}

func (h *frontendHandler) resolveBatchedStart(
	ctx context.Context,
	namespaceID string,
	req *workflowservice.StartActivityExecutionRequest,
	location *activitypb.ActivityBatchLocation,
) serverBatchOutcome {
	running, err := h.batchClient.PollActivityBatchItem(ctx, &activitypb.PollActivityBatchItemRequest{
		NamespaceId:  namespaceID,
		Namespace:    req.GetNamespace(),
		CollectionId: location.GetCollectionId(),
		ActivityId:   req.GetActivityId(),
	})
	var notFound *serviceerror.NotFound
	if !errors.As(err, &notFound) {
		return serverBatchOutcome{location: location, runID: running.GetRunId(), err: err}
	}

	leader, err := h.getBatchLocation(ctx, namespaceID, location.GetLeaderId(), true)
	if err != nil {
		return serverBatchOutcome{err: err}
	}
	if leader.GetCollectionId() != location.GetCollectionId() || len(leader.GetProposedItems()) == 0 {
		return serverBatchOutcome{err: serviceerror.NewNotFound("standalone activity batch proposal is no longer available")}
	}
	if h.timeSource.Since(leader.GetReservedAt().AsTime()) > serverBatchRecoveryWindow {
		return serverBatchOutcome{err: serviceerror.NewNotFound("standalone activity batch is no longer available")}
	}
	_, committed, err := h.commitReservedBatch(ctx, namespaceID, leader, leader.GetProposedItems())
	return serverBatchOutcome{
		location: location,
		runID:    committed.GetRunId(),
		created:  committed.GetCreated(),
		err:      err,
	}
}

func (h *frontendHandler) getBatchLocation(
	ctx context.Context,
	namespaceID string,
	id string,
	includeProposal bool,
) (*activitypb.ActivityBatchLocation, error) {
	return h.batchClient.GetActivityBatchLocation(ctx, &activitypb.GetActivityBatchLocationRequest{
		NamespaceId:     namespaceID,
		ActivityId:      id,
		IncludeProposal: includeProposal,
	})
}

func (h *frontendHandler) reserveBatchItem(
	ctx context.Context,
	namespaceID string,
	id string,
	location *activitypb.ActivityBatchLocation,
) (*activitypb.ActivityBatchLocation, error) {
	return h.batchClient.ReserveActivityBatch(ctx, &activitypb.ReserveActivityBatchRequest{
		NamespaceId: namespaceID,
		ActivityId:  id,
		Location:    location,
	})
}

func batchedActivityStartResponse(
	req *workflowservice.StartActivityExecutionRequest,
	location *activitypb.ActivityBatchLocation,
	runID string,
	created bool,
) (*workflowservice.StartActivityExecutionResponse, error) {
	sameRequest := req.GetRequestId() == location.GetRequestId()
	if !sameRequest && req.GetIdConflictPolicy() != enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING {
		return nil, serviceerror.NewActivityExecutionAlreadyStarted("activity execution already started", location.GetRequestId(), runID)
	}
	return &workflowservice.StartActivityExecutionResponse{
		RunId:   runID,
		Started: created && sameRequest,
		Link: &commonpb.Link{Variant: &commonpb.Link_Activity_{Activity: &commonpb.Link_Activity{
			Namespace:  req.GetNamespace(),
			ActivityId: req.GetActivityId(),
			RunId:      runID,
		}}},
	}, nil
}

func (h *frontendHandler) pollServerBatchedActivity(
	ctx context.Context,
	namespaceID string,
	req *workflowservice.PollActivityExecutionRequest,
) (*workflowservice.PollActivityExecutionResponse, error) {
	poll := func(collectionID string) (*workflowservice.PollActivityExecutionResponse, error) {
		response, err := h.batchClient.PollActivityBatchItem(ctx, &activitypb.PollActivityBatchItemRequest{
			NamespaceId:  namespaceID,
			Namespace:    req.GetNamespace(),
			CollectionId: collectionID,
			ActivityId:   req.GetActivityId(),
			RunId:        req.GetRunId(),
			Wait:         true,
		})
		if err != nil {
			return nil, err
		}
		if response.GetFrontendResponse() == nil {
			return &workflowservice.PollActivityExecutionResponse{}, nil
		}
		return response.GetFrontendResponse(), nil
	}

	// New server-batched collections use the same UUID for their business ID and run ID.
	// Fall back to the locator for older collections and requests with only an Activity ID.
	if runID := req.GetRunId(); runID != "" {
		response, err := poll(runID)
		if _, notFound := errors.AsType[*serviceerror.NotFound](err); !notFound {
			return response, err
		}
	}

	location, err := h.getBatchLocation(ctx, namespaceID, req.GetActivityId(), false)
	if err != nil {
		return nil, err
	}
	return poll(location.GetCollectionId())
}
