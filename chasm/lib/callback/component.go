package callback

import (
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	callbackpb "go.temporal.io/api/callback/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	callbackspb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/log/tag"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/softassert"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// CompletionSource is the interface different kinds of executions implement so that their result can be
// delivered to waiting callback handlers.
type CompletionSource interface {
	// GetNexusCompletion returns the execution's result. Links on the returned CompleteOperationOptions
	// are the "backlinks", so a Nexus handler receiving the completion can link to its source.
	GetNexusCompletion(ctx chasm.Context, requestID string) (nexusrpc.CompleteOperationOptions, error)
}

var _ chasm.Component = (*Callback)(nil)
var _ chasm.StateMachine[callbackspb.CallbackStatus] = (*Callback)(nil)

// Callback represents a callback component in CHASM.
type Callback struct {
	chasm.UnimplementedComponent

	// Persisted internal state
	*callbackspb.CallbackState

	// Interface to retrieve Nexus operation completion data
	CompletionSource chasm.ParentPtr[CompletionSource]
}

func NewCallback(
	requestID string,
	registrationTime *timestamppb.Timestamp,
	cb *callbackspb.Callback,
) *Callback {
	return &Callback{
		CallbackState: &callbackspb.CallbackState{
			RequestId:        requestID,
			RegistrationTime: registrationTime,
			Callback:         cb,
			Status:           callbackspb.CALLBACK_STATUS_STANDBY,
		},
	}
}

func (c *Callback) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	switch c.Status {
	case callbackspb.CALLBACK_STATUS_SUCCEEDED:
		return chasm.LifecycleStateCompleted
	case callbackspb.CALLBACK_STATUS_FAILED:
		return chasm.LifecycleStateFailed
	default:
		return chasm.LifecycleStateRunning
	}
}

func (c *Callback) StateMachineState() callbackspb.CallbackStatus {
	return c.Status
}

func (c *Callback) SetStateMachineState(status callbackspb.CallbackStatus) {
	c.Status = status
}

func (c *Callback) recordAttempt(ts time.Time) {
	c.Attempt++
	c.LastAttemptCompleteTime = timestamppb.New(ts)
}

//nolint:revive // context.Context is an input parameter for chasm.ReadComponent, not a function parameter
func (c *Callback) loadInvocationArgs(
	ctx chasm.Context,
	_ chasm.NoValue,
) (invocable, error) {
	// Reject unknown/unsupported callback variants.
	switch c.GetCallback().GetVariant().(type) {
	case *callbackspb.Callback_Nexus_, *callbackspb.Callback_NexusHandler_:
		// OK
	default:
		return nil, queueserrors.NewUnprocessableTaskError(
			fmt.Sprintf("unprocessable callback variant: %T", c.GetCallback().GetVariant()),
		)
	}

	// Get the parent CHASM object's Nexus result to be delivered.
	target := c.CompletionSource.Get(ctx)
	completion, err := target.GetNexusCompletion(ctx, c.RequestId)
	if err != nil {
		return nil, err
	}

	// NexusHandler callbacks, deliver the result by invoking a Nexus handler.
	if nexusHandler := c.GetCallback().GetNexusHandler(); nexusHandler != nil {
		parentComponent, ok := target.(chasm.Component)
		if !ok {
			return nil, errors.New("target CompletionSource is not a CHASM component")
		}

		// Create a link pointing to *this* CHASM Callback. NexusHandler-variant callbacks do not invoke the
		// targeted Nexus handler using the links carried on the CompletionSource, because that would point to the
		// source execution. Instead, we use the Callback-variant Link to identify a particular completion callback
		// *attached to* the source execution. (e.g. Workflow Callback[2] is what spawned a given resource, and not
		// the Workflow itself.)
		var sourceCbLinks []*nexuspb.Link
		selfLink, err := buildCallbackLink(ctx, parentComponent, c.GetRequestId())
		if err != nil {
			softassert.Fail(
				ctx.Logger(),
				"failed to build the callback self link",
				tag.Error(err),
				tag.NexusCompletionSource(c.CompletionSource.Fqn()),
			)
		} else {
			sourceCbLinks = commonnexus.ConvertLinksToProto([]nexus.Link{selfLink})
		}

		var sourceContext *nexuspb.PropagatedSerializationContext
		if nexusHandler.GetSourceContextEncoding() == commonpb.SourceContextEncoding_SOURCE_CONTEXT_ENCODING_CALLBACK_TARGET {
			source, ok := target.(interface {
				NexusSerializationContext() *nexuspb.PropagatedSerializationContext
			})
			if !ok {
				return nil, errors.New("callback source does not provide a Nexus serialization context")
			}
			sourceContext = source.NexusSerializationContext()
		}
		return invocableNexusHandler{
			sourceContext:       sourceContext,
			callback:            nexusHandler,
			completion:          completion,
			sourceLinks:         sourceCbLinks,
			completionSourceTag: c.CompletionSource.Fqn(),
			businessID:          ctx.ExecutionKey().BusinessID,
			runID:               ctx.ExecutionKey().RunID,
			requestID:           c.RequestId,
			attempt:             c.Attempt,
		}, nil
	}

	// Nexus callbacks deliver results by also invoking a Nexus handler, but using HTTP.
	callback := c.GetCallback().GetNexus()
	if callback.GetUrl() == chasm.NexusCompletionHandlerURL {
		return invocableInternal{
			callback:   callback,
			attempt:    c.Attempt,
			completion: completion,
			requestID:  c.RequestId,
		}, nil
	}
	return invocableOutbound{
		callback:            callback,
		completion:          completion,
		completionSourceTag: c.CompletionSource.Fqn(),
		businessID:          ctx.ExecutionKey().BusinessID,
		runID:               ctx.ExecutionKey().RunID,
		requestID:           c.RequestId,
		attempt:             c.Attempt,
	}, nil
}

// recordHandlerLinks stores the links the callback's target returned when it accepted the delivery.
//
// For a NexusHandler callback these are the handler links the worker attached to its StartOperation
// response, e.g. a workflow_event link to the workflow it started to process the completion.
//
// The links have already been converted and sanitized by the invocation task handler, which dropped any
// that were unconvertible or invalid rather than failing the delivered callback.
func (c *Callback) recordHandlerLinks(ctx chasm.MutableContext, links []*commonpb.Link) error {
	if len(links) == 0 {
		return nil
	}
	// The callback has already been delivered at this point, so returning an error would fail the
	// transition and leave the delivered callback retrying forever. Swallow any errors instead.
	if err := ctx.SetRequestLinks(c, c.RequestId, links); err != nil {
		softassert.Fail(ctx.Logger(), "failed to record NexusHandler callback links", tag.Error(err))
	}
	return nil
}

type saveResultInput struct {
	result      invocationResult
	retryPolicy backoff.RetryPolicy
}

func (c *Callback) saveResult(
	ctx chasm.MutableContext,
	input saveResultInput,
) (chasm.NoValue, error) {
	switch r := input.result.(type) {
	case invocationResultOK:
		// Persist any links returned from the callback's invocation.
		if err := c.recordHandlerLinks(ctx, r.links); err != nil {
			return nil, err
		}
		err := TransitionSucceeded.Apply(c, ctx, EventSucceeded{Time: ctx.Now(c)})
		return nil, err
	case invocationResultRetry:
		err := TransitionAttemptFailed.Apply(c, ctx, EventAttemptFailed{
			Time:        ctx.Now(c),
			Err:         r.err,
			RetryPolicy: input.retryPolicy,
		})
		return nil, err
	case invocationResultFail:
		err := TransitionFailed.Apply(c, ctx, EventFailed{
			Time: ctx.Now(c),
			Err:  r.err,
		})
		return nil, err
	default:
		return nil, queueserrors.NewUnprocessableTaskError(
			fmt.Sprintf("unrecognized callback result %v", input.result),
		)
	}
}

// ToAPICallback converts a CHASM callback to API callback proto.
func (c *Callback) ToAPICallback() (*commonpb.Callback, error) {
	chasmCB := c.GetCallback()
	res := &commonpb.Callback{
		// NOTE: We intentionally do not include links that were added at runtime,
		// e.g. when the callback was invoked. Those are included in ToAPICallbackInfo.
		Links: common.CloneProtoSlice(chasmCB.GetLinks()),
	}

	switch variant := chasmCB.GetVariant().(type) {
	case *callbackspb.Callback_Nexus_:
		res.Variant = &commonpb.Callback_Nexus_{
			Nexus: &commonpb.Callback_Nexus{
				Url:    variant.Nexus.GetUrl(),
				Header: maps.Clone(variant.Nexus.GetHeader()),
			},
		}
		return res, nil
	case *callbackspb.Callback_NexusHandler_:
		res.Variant = &commonpb.Callback_NexusHandler_{
			NexusHandler: &commonpb.Callback_NexusHandler{
				TaskQueueName:         variant.NexusHandler.GetTaskQueueName(),
				Service:               variant.NexusHandler.GetService(),
				Operation:             variant.NexusHandler.GetOperation(),
				SourceContext:         common.CloneProto(variant.NexusHandler.GetSourceContext()),
				SourceContextEncoding: variant.NexusHandler.GetSourceContextEncoding(),
			},
		}
		return res, nil
	default:
		return nil, serviceerror.NewInternalf("unsupported CHASM callback type: %T", variant)
	}
}

// APIState converts the CHASM callback status to the API CallbackState enum along with the relevant
// circuit breaker's blocking status.
func (c *Callback) APIState(ctx chasm.Context) (enumspb.CallbackState, string, error) {
	state, err := c.apiStatus()
	if err != nil {
		return enumspb.CALLBACK_STATE_UNSPECIFIED, "", err
	}

	// The circuit breaker is only relevant for scheduled callbacks.
	if state != enumspb.CALLBACK_STATE_SCHEDULED {
		return state, "", nil
	}

	cbCtx := callbackContextFromChasm(ctx)
	destination, err := callbackDestination(c.GetCallback())
	if err != nil {
		return enumspb.CALLBACK_STATE_UNSPECIFIED, "", err
	}
	if !cbCtx.destinationBlocked(ctx.ExecutionKey().NamespaceID, destination) {
		return state, "", nil
	}
	return enumspb.CALLBACK_STATE_BLOCKED, "The circuit breaker is open.", nil
}

func (c *Callback) apiStatus() (enumspb.CallbackState, error) {
	switch c.Status {
	case callbackspb.CALLBACK_STATUS_STANDBY:
		return enumspb.CALLBACK_STATE_STANDBY, nil
	case callbackspb.CALLBACK_STATUS_SCHEDULED:
		return enumspb.CALLBACK_STATE_SCHEDULED, nil
	case callbackspb.CALLBACK_STATUS_BACKING_OFF:
		return enumspb.CALLBACK_STATE_BACKING_OFF, nil
	case callbackspb.CALLBACK_STATUS_FAILED:
		return enumspb.CALLBACK_STATE_FAILED, nil
	case callbackspb.CALLBACK_STATUS_SUCCEEDED:
		return enumspb.CALLBACK_STATE_SUCCEEDED, nil
	case callbackspb.CALLBACK_STATUS_UNSPECIFIED:
		return enumspb.CALLBACK_STATE_UNSPECIFIED, serviceerror.NewInternal("callback with UNSPECIFIED state")
	default:
		return enumspb.CALLBACK_STATE_UNSPECIFIED, serviceerror.NewInternalf("unknown callback state: %v", c.Status)
	}
}

// ToAPICallbackInfo returns the API CallbackInfo based on the current state of the CHASM component.
func (c *Callback) ToAPICallbackInfo(ctx chasm.Context) (*callbackpb.CallbackInfo, error) {
	apiCb, err := c.ToAPICallback()
	if err != nil {
		return nil, err
	}
	// Merge the static links that were part of the callback's creation (apiCb.Links) with
	// any new links picked up as part of the callback's execution.
	newLinks := ctx.Links(c)
	apiCb.Links = common.CloneProtoSlice(append(apiCb.Links, newLinks...))
	apiState, blockedReason, err := c.APIState(ctx)
	if err != nil {
		return nil, err
	}

	info := &callbackpb.CallbackInfo{
		Callback:                apiCb,
		RegistrationTime:        common.CloneProto(c.RegistrationTime),
		State:                   apiState,
		BlockedReason:           blockedReason,
		RequestId:               c.RequestId,
		Attempt:                 c.Attempt,
		LastAttemptCompleteTime: common.CloneProto(c.LastAttemptCompleteTime),
		LastAttemptFailure:      common.CloneProto(c.LastAttemptFailure),
		NextAttemptScheduleTime: common.CloneProto(c.NextAttemptScheduleTime),
	}
	return info, nil
}

// FromAPICallback converts an API callback into a CHASM callback proto.
func FromAPICallback(cb *commonpb.Callback) (*callbackspb.Callback, error) {
	res := &callbackspb.Callback{
		Links: common.CloneProtoSlice(cb.GetLinks()),
	}

	switch variant := cb.GetVariant().(type) {
	case *commonpb.Callback_Nexus_:
		res.Variant = &callbackspb.Callback_Nexus_{
			Nexus: &callbackspb.Callback_Nexus{
				Url:    variant.Nexus.GetUrl(),
				Header: maps.Clone(variant.Nexus.GetHeader()),
			},
		}
		return res, nil
	case *commonpb.Callback_NexusHandler_:
		res.Variant = &callbackspb.Callback_NexusHandler_{
			NexusHandler: &callbackspb.Callback_NexusHandler{
				TaskQueueName:         variant.NexusHandler.GetTaskQueueName(),
				Service:               variant.NexusHandler.GetService(),
				Operation:             variant.NexusHandler.GetOperation(),
				SourceContext:         common.CloneProto(variant.NexusHandler.GetSourceContext()),
				SourceContextEncoding: variant.NexusHandler.GetSourceContextEncoding(),
			},
		}
		return res, nil
	default:
		return nil, serviceerror.NewInvalidArgumentf("unsupported callback variant: %T", variant)
	}
}

// buildCallbackLink returns a commonpb.Link_Callback encoded as a nexus.Link, referring to
// the given CHASM component.
func buildCallbackLink(ctx chasm.Context, parentComponent chasm.Component, cbRequestID string) (nexus.Link, error) {
	chasmExInfo := ctx.ExecutionInfo()
	chasmExKey := ctx.ExecutionKey()

	execution := &commonpb.Execution{
		Type:       chasmExInfo.ExecutionType,
		BusinessId: chasmExKey.BusinessID,
		RunId:      chasmExKey.RunID,
	}

	link, err := commonnexus.ConvertLinkCallbackToNexusLink(&commonpb.Link_Callback{
		Namespace:     ctx.NamespaceEntry().Name().String(),
		Execution:     execution,
		ComponentPath: ctx.Path(parentComponent),
		RequestId:     cbRequestID,
	})
	if err != nil {
		return nexus.Link{}, fmt.Errorf("converting to nexus.Link: %w", err)
	}
	return link, nil
}
