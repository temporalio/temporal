package activity

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/nexus-rpc/sdk-go/nexus"
	apiactivitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/protobuf/proto"
)

// InternalNexusService references the operations of the activity library's internal ActivityService on the
// __temporal_system Nexus endpoint. The service has the name of the library's internal gRPC ActivityService, but its
// operations take Nexus-specific inputs. Each input carries only what the operation acts on. The handler takes
// transport data from the Nexus request: the namespace, request ID, completion callback and links. Its operations are
// registered with chasm.WithInternalCallersOnly: only server components, such as the scheduler, can call them.
//
// StartActivityExecution completes with the activity's outcome: on success, its result is the activity's first result
// payload, delivered as-is, so its output is typed as an opaque payload.
var InternalNexusService = struct {
	ServiceName                string
	StartActivityExecution     nexus.OperationReference[*activitypb.StartActivityRequest, *commonpb.Payload]
	TerminateActivityExecution nexus.OperationReference[*activitypb.TerminateActivityRequest, *activitypb.TerminateActivityResponse]
}{
	ServiceName:                activitypb.ActivityService_ServiceDesc.ServiceName,
	StartActivityExecution:     nexus.NewOperationReference[*activitypb.StartActivityRequest, *commonpb.Payload]("StartActivityExecution"),
	TerminateActivityExecution: nexus.NewOperationReference[*activitypb.TerminateActivityRequest, *activitypb.TerminateActivityResponse]("TerminateActivityExecution"),
}

var ErrInternalNexusOperationsDisabled = serviceerror.NewUnimplemented("internal ActivityService Nexus operations are disabled")

// cancelRequestIDSuffix is appended to the start's request ID to form the request ID of the activity cancellation that
// canceling the start operation requests. It is stable across retries of the cancellation, so the activity
// deduplicates them, and it is derived from the start, so the caller can recognize the request.
const cancelRequestIDSuffix = "-cancel"

// internalOperationTokenVersion is the version of the operation token envelope that this server writes.
const internalOperationTokenVersion = 1

// internalOperationTokenEnvelope is the operation token of the start operation, in the same form as the server's Nexus
// callback tokens: a versioned JSON envelope around a base64-encoded activitypb.InternalOperationToken. Proto encoding
// doesn't escape strings, so the token's length is bounded by the lengths of the activity ID and request ID.
type internalOperationTokenEnvelope struct {
	Version int    `json:"v"`
	Data    string `json:"d"`
}

func encodeInternalOperationToken(t *activitypb.InternalOperationToken) (string, error) {
	b, err := proto.Marshal(t)
	if err != nil {
		return "", fmt.Errorf("failed to encode operation token: %w", err)
	}
	b, err = json.Marshal(internalOperationTokenEnvelope{
		Version: internalOperationTokenVersion,
		Data:    base64.URLEncoding.EncodeToString(b),
	})
	if err != nil {
		return "", fmt.Errorf("failed to encode operation token: %w", err)
	}
	return string(b), nil
}

// parseInternalOperationToken decodes a token written by encodeInternalOperationToken, without checking its fields.
func parseInternalOperationToken(token string) (*activitypb.InternalOperationToken, error) {
	var envelope internalOperationTokenEnvelope
	if err := json.Unmarshal([]byte(token), &envelope); err != nil {
		return nil, fmt.Errorf("failed to decode operation token: %w", err)
	}
	if envelope.Version != internalOperationTokenVersion {
		return nil, fmt.Errorf("unsupported operation token version %d", envelope.Version)
	}
	b, err := base64.URLEncoding.DecodeString(envelope.Data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode operation token: %w", err)
	}
	t := &activitypb.InternalOperationToken{}
	if err := proto.Unmarshal(b, t); err != nil {
		return nil, fmt.Errorf("failed to decode operation token: %w", err)
	}
	return t, nil
}

// decodeInternalOperationToken decodes a token and checks that it identifies an activity run and the start request in
// the given namespace. A token for another namespace is reported like a malformed one, so the error doesn't confirm
// that the token is valid elsewhere.
func decodeInternalOperationToken(token string, namespaceID string) (*activitypb.InternalOperationToken, error) {
	t, err := parseInternalOperationToken(token)
	if err != nil {
		return nil, err
	}
	if t.GetNamespaceId() == "" || t.GetActivityId() == "" || t.GetRunId() == "" || t.GetRequestId() == "" {
		return nil, errors.New("operation token is missing the namespace ID, activity ID, run ID or request ID")
	}
	if t.GetNamespaceId() != namespaceID {
		return nil, errors.New("operation token is not valid in this namespace")
	}
	return t, nil
}

// placeholderRunID has the length of every run ID, a UUID string.
const placeholderRunID = "00000000-0000-0000-0000-000000000000"

// internalOperationTokenLength returns the length of the token the start operation returns for a namespace ID,
// activity ID and request ID.
func internalOperationTokenLength(namespaceID, activityID, requestID string) (int, error) {
	token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{
		NamespaceId: namespaceID,
		ActivityId:  activityID,
		RunId:       placeholderRunID,
		RequestId:   requestID,
	})
	return len(token), err
}

// operationNamespace returns the namespace the operation runs in, which the history service puts in the handler's
// context.
func operationNamespace(ctx context.Context) (*namespace.Namespace, error) {
	ns, ok := chasm.NexusOperationNamespace(ctx)
	if !ok {
		return nil, serviceerror.NewInternal("system Nexus operation namespace not set")
	}
	return ns, nil
}

// internalCaller is the CHASM execution that owns an operation.
type internalCaller struct {
	archetypeID chasm.ArchetypeID
	businessID  string
}

// headerValue returns the value of a header key, ignoring case. Callers don't always write header keys in lower case.
func headerValue(header nexus.Header, key string) string {
	for k, v := range header {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

// callerFromCallbackHeader returns the CHASM execution that owns the operation, from the callback token the server
// generated for it. Only server components can call the internal operations, so the token is trusted. ok is false if
// the operation has no CHASM callback token.
func callerFromCallbackHeader(namespaceID string, header nexus.Header) (caller internalCaller, ok bool, err error) {
	encoded := headerValue(header, commonnexus.CallbackTokenHeader)
	if encoded == "" {
		return internalCaller{}, false, nil
	}
	token, err := commonnexus.DecodeCallbackToken(encoded)
	if err != nil {
		return internalCaller{}, false, serviceerror.NewInvalidArgumentf("invalid callback token: %v", err)
	}
	completion, err := commonnexus.NewCallbackTokenGenerator().DecodeCompletion(token)
	if err != nil {
		return internalCaller{}, false, serviceerror.NewInvalidArgumentf("invalid callback token: %v", err)
	}
	if len(completion.GetComponentRef()) == 0 {
		return internalCaller{}, false, nil
	}
	ref := &persistencespb.ChasmComponentRef{}
	if err := ref.Unmarshal(completion.GetComponentRef()); err != nil {
		return internalCaller{}, false, serviceerror.NewInvalidArgumentf("invalid callback token: %v", err)
	}
	if ref.GetNamespaceId() != namespaceID {
		return internalCaller{}, false, serviceerror.NewInvalidArgument("callback token is for another namespace")
	}
	return internalCaller{archetypeID: chasm.ArchetypeID(ref.GetArchetypeId()), businessID: ref.GetBusinessId()}, true, nil
}

// callerIdentity returns the identity recorded for requests the caller makes, or "" if the caller has none. A
// schedule has the identity it uses for the actions it takes through the frontend.
func callerIdentity(ns *namespace.Namespace, caller internalCaller, ok bool) string {
	if ok && caller.archetypeID == chasm.SchedulerArchetypeID {
		return fmt.Sprintf("temporal-scheduler-%s-%s", ns.Name(), caller.businessID)
	}
	return ""
}

// checkSchedulerExtension checks that the scheduler metadata of a start comes from the schedule it names.
func checkSchedulerExtension(ext *activitypb.SchedulerExtension, caller internalCaller, ok bool) error {
	if ext == nil {
		return nil
	}
	if !ok || caller.archetypeID != chasm.SchedulerArchetypeID || caller.businessID != ext.GetScheduleId() {
		return serviceerror.NewInvalidArgument("SchedulerExtension can only be set by the schedule it names")
	}
	return nil
}

// toFrontendStartRequest builds the WorkflowService.StartActivityExecution request for a start operation's input. The
// result has no transport data; the caller adds what applies.
func toFrontendStartRequest(namespaceName string, req *activitypb.StartActivityRequest) *workflowservice.StartActivityExecutionRequest {
	opts := req.GetOptions()
	return &workflowservice.StartActivityExecutionRequest{
		Namespace:              namespaceName,
		ActivityId:             req.GetActivityId(),
		ActivityType:           req.GetActivityType(),
		TaskQueue:              opts.GetTaskQueue(),
		ScheduleToCloseTimeout: opts.GetScheduleToCloseTimeout(),
		ScheduleToStartTimeout: opts.GetScheduleToStartTimeout(),
		StartToCloseTimeout:    opts.GetStartToCloseTimeout(),
		HeartbeatTimeout:       opts.GetHeartbeatTimeout(),
		RetryPolicy:            opts.GetRetryPolicy(),
		Priority:               opts.GetPriority(),
		StartDelay:             opts.GetStartDelay(),
		Input:                  req.GetInput(),
		Header:                 req.GetHeader(),
		SearchAttributes:       req.GetSearchAttributes(),
		UserMetadata:           req.GetUserMetadata(),
		IdReusePolicy:          req.GetIdReusePolicy(),
		IdConflictPolicy:       req.GetIdConflictPolicy(),
	}
}

// applyNormalizedStartRequest copies the fields validation normalizes from a validated frontend request back to the
// operation's input, so the normalized input is the one stored and sent to the handler.
func applyNormalizedStartRequest(validated *workflowservice.StartActivityExecutionRequest, req *activitypb.StartActivityRequest) {
	req.Options = &apiactivitypb.ActivityOptions{
		TaskQueue:              validated.GetTaskQueue(),
		ScheduleToCloseTimeout: validated.GetScheduleToCloseTimeout(),
		ScheduleToStartTimeout: validated.GetScheduleToStartTimeout(),
		StartToCloseTimeout:    validated.GetStartToCloseTimeout(),
		HeartbeatTimeout:       validated.GetHeartbeatTimeout(),
		RetryPolicy:            validated.GetRetryPolicy(),
		Priority:               validated.GetPriority(),
		StartDelay:             validated.GetStartDelay(),
	}
	req.SearchAttributes = validated.GetSearchAttributes()
	req.UserMetadata = validated.GetUserMetadata()
	req.IdReusePolicy = validated.GetIdReusePolicy()
	req.IdConflictPolicy = validated.GetIdConflictPolicy()
}

// startActivityExecutionOperation starts a standalone activity. It runs on the history shard that owns the activity.
// It starts asynchronously once the activity execution is created. The caller's callback is attached to the activity
// as a completion callback, so the operation completes with the activity's outcome. Canceling the operation requests
// cancellation of the activity.
type startActivityExecutionOperation struct {
	nexus.UnimplementedOperation[*activitypb.StartActivityRequest, *commonpb.Payload]

	handler *handler
}

func (o *startActivityExecutionOperation) Name() string {
	return InternalNexusService.StartActivityExecution.Name()
}

func (o *startActivityExecutionOperation) Start(
	ctx context.Context,
	req *activitypb.StartActivityRequest,
	options nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[*commonpb.Payload], error) {
	ns, err := operationNamespace(ctx)
	if err != nil {
		return nil, err
	}
	nsName := ns.Name().String()
	if !o.handler.config.EnableInternalNexusOperations(nsName) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	caller, isCHASMCaller, err := callerFromCallbackHeader(ns.ID().String(), options.CallbackHeader)
	if err != nil {
		return nil, err
	}
	if err := checkSchedulerExtension(req.GetSchedulerExtension(), caller, isCHASMCaller); err != nil {
		return nil, err
	}

	// The processor validated and normalized the input. Add the transport data from the Nexus request. The request ID
	// is the operation's, so a retried start finds the activity it already created.
	frontendReq := toFrontendStartRequest(nsName, proto.CloneOf(req))
	frontendReq.RequestId = options.RequestID
	frontendReq.Identity = callerIdentity(ns, caller, isCHASMCaller)
	frontendReq.Links = commonnexus.ConvertNexusLinksToProtoLinks(options.Links, o.handler.logger)
	// The worker serializes the activity's result for the caller, which decodes it in the context of this operation.
	frontendReq.PropagatedNexusSerializationContext = &nexuspb.PropagatedSerializationContext{
		Endpoint:  commonnexus.SystemEndpoint,
		Service:   InternalNexusService.ServiceName,
		Operation: o.Name(),
	}
	if options.CallbackURL != "" {
		frontendReq.CompletionCallbacks = []*commonpb.Callback{{
			Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{Url: options.CallbackURL, Header: options.CallbackHeader},
			},
		}}
	}
	resp, err := o.handler.StartActivityExecution(ctx, &activitypb.StartActivityExecutionRequest{
		NamespaceId:        ns.ID().String(),
		FrontendRequest:    frontendReq,
		SchedulerExtension: req.GetSchedulerExtension(),
	})
	if err != nil {
		return nil, err
	}
	runID := resp.GetFrontendResponse().GetRunId()
	nexus.AddHandlerLinks(ctx, commonnexus.ConvertLinkActivityToNexusLink(&commonpb.Link_Activity{
		Namespace:  nsName,
		ActivityId: frontendReq.GetActivityId(),
		RunId:      runID,
	}))

	token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{
		NamespaceId: ns.ID().String(),
		ActivityId:  frontendReq.GetActivityId(),
		RunId:       runID,
		RequestId:   options.RequestID,
	})
	if err != nil {
		return nil, serviceerror.NewInternal(err.Error())
	}
	return &nexus.HandlerStartOperationResultAsync{OperationToken: token}, nil
}

// Cancel requests cancellation of the activity run the operation started. The operation completes when the activity
// closes, through the callback attached when it started.
func (o *startActivityExecutionOperation) Cancel(ctx context.Context, token string, _ nexus.CancelOperationOptions) error {
	ns, err := operationNamespace(ctx)
	if err != nil {
		return err
	}
	decoded, err := decodeInternalOperationToken(token, ns.ID().String())
	if err != nil {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation token: %v", err)
	}
	// Not gated by activity.enableInternalNexusOperations, which gates only new starts, so a caller can still cancel the
	// activities it started after the setting is turned off.
	_, err = o.handler.RequestCancelActivityExecution(ctx, &activitypb.RequestCancelActivityExecutionRequest{
		NamespaceId: ns.ID().String(),
		FrontendRequest: &workflowservice.RequestCancelActivityExecutionRequest{
			Namespace:  ns.Name().String(),
			ActivityId: decoded.GetActivityId(),
			// Target the started run, so a delayed cancel can't affect a newer run that reuses the activity ID.
			RunId:     decoded.GetRunId(),
			RequestId: decoded.GetRequestId() + cancelRequestIDSuffix,
			Reason:    "canceled by Nexus operation caller",
		},
	})
	// The run no longer exists, so there is nothing left to cancel.
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return nil
	}
	// Another caller already requested cancellation of the run, so this request's intent is met. The caller learns how
	// the activity closed from the start operation.
	if _, ok := errors.AsType[cancelAlreadyRequestedError](err); ok {
		return nil
	}
	return err
}

// terminateActivityExecutionOperation synchronously terminates a standalone activity run. It runs on the history
// shard that owns the activity. Its success means the termination was accepted; the caller learns that the activity
// closed from the operation that started it.
type terminateActivityExecutionOperation struct {
	nexus.UnimplementedOperation[*activitypb.TerminateActivityRequest, *activitypb.TerminateActivityResponse]

	handler *handler
}

func (o *terminateActivityExecutionOperation) Name() string {
	return InternalNexusService.TerminateActivityExecution.Name()
}

func (o *terminateActivityExecutionOperation) Start(
	ctx context.Context,
	req *activitypb.TerminateActivityRequest,
	options nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[*activitypb.TerminateActivityResponse], error) {
	ns, err := operationNamespace(ctx)
	if err != nil {
		return nil, err
	}
	// activity.enableInternalNexusOperations gates only new starts, so a caller can still clean up the activities it
	// started after the setting is turned off.
	caller, isCHASMCaller, err := callerFromCallbackHeader(ns.ID().String(), options.CallbackHeader)
	if err != nil {
		return nil, err
	}
	_, err = o.handler.TerminateActivityExecution(ctx, &activitypb.TerminateActivityExecutionRequest{
		NamespaceId: ns.ID().String(),
		FrontendRequest: &workflowservice.TerminateActivityExecutionRequest{
			Namespace:  ns.Name().String(),
			ActivityId: req.GetActivityId(),
			RunId:      req.GetRunId(),
			Reason:     req.GetReason(),
			// The request ID is the operation's, so the activity deduplicates retries of the operation.
			RequestId: options.RequestID,
			Identity:  callerIdentity(ns, caller, isCHASMCaller),
		},
	})
	if err != nil {
		return nil, err
	}
	return &nexus.HandlerStartOperationResultSync[*activitypb.TerminateActivityResponse]{
		Value: &activitypb.TerminateActivityResponse{},
	}, nil
}

// checkInternalOperationsEnabled returns an error if standalone activities or their internal Nexus operations are
// disabled for the namespace.
func checkInternalOperationsEnabled(config *Config, namespaceName string) error {
	if !config.Enabled(namespaceName) {
		return ErrStandaloneActivityDisabled
	}
	if !config.EnableInternalNexusOperations(namespaceName) {
		return ErrInternalNexusOperationsDisabled
	}
	return nil
}

// startActivityExecutionProcessor validates and normalizes StartActivityExecution input on the caller's history host,
// with the same validation as WorkflowService.StartActivityExecution, and routes the operation to the shard that owns
// the activity.
type startActivityExecutionProcessor struct {
	validator startRequestValidator
}

func (p startActivityExecutionProcessor) ProcessInput(
	ctx chasm.NexusOperationProcessorContext,
	req *activitypb.StartActivityRequest,
) (*chasm.NexusOperationProcessorResult, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("Request is empty")
	}
	nsID, nsName := ctx.Namespace.ID().String(), ctx.Namespace.Name().String()
	if ctx.ForCancellation {
		// Routing a cancellation of an activity this operation already started: only find its shard. Start admission
		// doesn't apply, and settings it checks may have changed since the start. The cancel handler checks whether
		// the internal operations are enabled.
		if req.GetActivityId() == "" {
			return nil, serviceerror.NewInvalidArgument("ActivityId is required")
		}
		return &chasm.NexusOperationProcessorResult{
			RoutingKey: chasm.NexusOperationRoutingKeyExecution{NamespaceID: nsID, BusinessID: req.GetActivityId()},
		}, nil
	}
	if err := checkInternalOperationsEnabled(p.validator.config, nsName); err != nil {
		return nil, err
	}
	// With USE_EXISTING, a start for an activity ID that's already running returns that activity without attaching the
	// operation's callback, so the operation would never complete. Only a retry of this operation, which carries its
	// request ID, may return an existing run.
	if req.GetIdConflictPolicy() == enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING {
		return nil, serviceerror.NewInvalidArgument("IdConflictPolicy USE_EXISTING is not supported")
	}
	if err := p.validateSchedulerExtension(nsName, req.GetActivityId(), req.GetSchedulerExtension()); err != nil {
		return nil, err
	}

	// Validate the start as the handler will make it, with the transport data validation applies to. The handler adds
	// the completion callback, which the frontend validates against the namespace's allowed callback addresses; the
	// operation's own callback isn't subject to them.
	frontendReq := toFrontendStartRequest(nsName, req)
	frontendReq.RequestId = ctx.RequestID
	frontendReq.Links = commonnexus.ConvertNexusLinksToProtoLinks(ctx.Links, p.validator.logger)
	// No callbacks are validated here, so validation doesn't need a request context.
	validated, err := p.validator.validateAndPopulate(context.Background(), frontendReq)
	if err != nil {
		return nil, err
	}
	// The normalized input is the one re-serialized, stored by the caller and sent to the handler.
	applyNormalizedStartRequest(validated, req)

	// The caller fails a start whose token exceeds its limit only after the activity was created, so check first.
	// A configured limit of zero is enforced: the caller then rejects every token.
	if limit := ctx.MaxOperationTokenLength; limit != nil {
		tokenLength, err := internalOperationTokenLength(nsID, req.GetActivityId(), ctx.RequestID)
		if err != nil {
			return nil, serviceerror.NewInternal(err.Error())
		}
		if tokenLength > *limit {
			return nil, serviceerror.NewInvalidArgumentf(
				"ActivityId is too long: the operation token would exceed the caller's limit (%d/%d)", tokenLength, *limit)
		}
	}

	return &chasm.NexusOperationProcessorResult{
		RoutingKey: chasm.NexusOperationRoutingKeyExecution{NamespaceID: nsID, BusinessID: req.GetActivityId()},
	}, nil
}

// validateSchedulerExtension checks the scheduler metadata's form. The handler checks that it comes from the schedule
// it names.
func (p startActivityExecutionProcessor) validateSchedulerExtension(
	namespaceName string,
	activityID string,
	ext *activitypb.SchedulerExtension,
) error {
	if ext == nil {
		return nil
	}
	config := p.validator.config
	if ext.GetScheduleId() == "" {
		return serviceerror.NewInvalidArgument("SchedulerExtension.ScheduleId is required")
	}
	if len(ext.GetScheduleId()) > config.MaxIDLengthLimit() {
		return serviceerror.NewInvalidArgument("SchedulerExtension.ScheduleId exceeds length limit")
	}
	if err := validateBlobSize(
		activityID,
		"StartActivityExecution",
		config.BlobSizeLimitError,
		config.BlobSizeLimitWarn,
		proto.Size(ext),
		p.validator.logger,
		namespaceName,
	); err != nil {
		return serviceerror.NewInvalidArgument("SchedulerExtension exceeds size limit")
	}
	return nil
}

// terminateActivityExecutionProcessor validates TerminateActivityExecution input, with the same validation as
// WorkflowService.TerminateActivityExecution, and routes the operation to the shard that owns the activity.
type terminateActivityExecutionProcessor struct {
	validator startRequestValidator
}

func (p terminateActivityExecutionProcessor) ProcessInput(
	ctx chasm.NexusOperationProcessorContext,
	req *activitypb.TerminateActivityRequest,
) (*chasm.NexusOperationProcessorResult, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("Request is empty")
	}
	config := p.validator.config
	nsName := ctx.Namespace.Name().String()
	// Not gated by activity.enableInternalNexusOperations, which gates only new starts. See the handler.
	if !config.Enabled(nsName) {
		return nil, ErrStandaloneActivityDisabled
	}
	// Target a specific run, so a delayed request can't terminate a newer run that reuses the activity ID.
	if req.GetRunId() == "" {
		return nil, serviceerror.NewInvalidArgument("RunId is required")
	}
	// Validate the termination as the handler will make it.
	if err := validateAndNormalizeTerminateActivityExecutionRequest(
		&workflowservice.TerminateActivityExecutionRequest{
			Namespace:  nsName,
			ActivityId: req.GetActivityId(),
			RunId:      req.GetRunId(),
			Reason:     req.GetReason(),
			RequestId:  ctx.RequestID,
		},
		config.MaxIDLengthLimit(),
		config.BlobSizeLimitError,
		config.BlobSizeLimitWarn,
		p.validator.logger,
	); err != nil {
		return nil, err
	}
	return &chasm.NexusOperationProcessorResult{
		RoutingKey: chasm.NexusOperationRoutingKeyExecution{
			NamespaceID: ctx.Namespace.ID().String(),
			BusinessID:  req.GetActivityId(),
		},
	}, nil
}

func newInternalNexusService(h *handler) *nexus.Service {
	svc := nexus.NewService(InternalNexusService.ServiceName)
	svc.MustRegister(
		&startActivityExecutionOperation{handler: h},
		&terminateActivityExecutionOperation{handler: h},
	)
	return svc
}

func newInternalNexusServiceProcessor(validator startRequestValidator) *chasm.NexusServiceProcessor {
	sp := chasm.NewNexusServiceProcessor(InternalNexusService.ServiceName)
	sp.MustRegisterOperation(
		InternalNexusService.StartActivityExecution.Name(),
		chasm.NewRegisterableNexusOperationProcessor(
			startActivityExecutionProcessor{validator: validator},
			chasm.WithInternalCallersOnly(),
		),
	)
	sp.MustRegisterOperation(
		InternalNexusService.TerminateActivityExecution.Name(),
		chasm.NewRegisterableNexusOperationProcessor(
			terminateActivityExecutionProcessor{validator: validator},
			chasm.WithInternalCallersOnly(),
		),
	)
	return sp
}
