package tests

import (
	"time"

	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/nexusoperation"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"go.temporal.io/server/chasm/lib/tests/gen/testspb/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const nexusCallerComponentName = "nexusCaller"

var _ nexusoperation.OperationStore = (*NexusCaller)(nil)

// NexusCaller is a test component that owns Nexus Operations on the __temporal_system endpoint, the way a server
// component such as the scheduler would. It exists so functional tests can call system Nexus operations that
// workflows are not allowed to call (see chasm.WithInternalCallersOnly), and assert on what the caller observes.
//
// Operations are keyed by a caller-chosen key and kept after they close, so their recorded outcome stays
// available to Describe.
type NexusCaller struct {
	chasm.UnimplementedComponent

	State *testspb.TestNexusCaller

	Operations chasm.Map[string, *nexusoperation.Operation]
}

func newNexusCaller() *NexusCaller {
	return &NexusCaller{
		State: &testspb.TestNexusCaller{
			Operations: make(map[string]*testspb.TestNexusCallerOperation),
		},
	}
}

func (c *NexusCaller) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	if c.State.GetClosed() {
		return chasm.LifecycleStateCompleted
	}
	return chasm.LifecycleStateRunning
}

func (c *NexusCaller) ContextMetadata(_ chasm.Context) map[string]string {
	return nil
}

func (c *NexusCaller) Terminate(
	_ chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	c.State.Closed = true
	return chasm.TerminateComponentResponse{}, nil
}

// ScheduleOperation creates an Operation on the __temporal_system endpoint under the given key. The Operation's
// invocation task performs the call.
func (c *NexusCaller) ScheduleOperation(
	ctx chasm.MutableContext,
	req ScheduleNexusCallerOperationRequest,
) (*testspb.TestNexusCaller, error) {
	if _, ok := c.Operations[req.Key]; ok {
		return nil, serviceerror.NewAlreadyExistsf("operation %q already exists", req.Key)
	}
	// The key in the parent data maps the Operation back to its record.
	parentData, err := anypb.New(wrapperspb.String(req.Key))
	if err != nil {
		return nil, serviceerror.NewInternalf("failed to encode operation key: %v", err)
	}
	op := nexusoperation.NewOperation(&nexusoperationpb.OperationState{
		Endpoint:      commonnexus.SystemEndpoint,
		Service:       req.Service,
		Operation:     req.Operation,
		ScheduledTime: timestamppb.New(ctx.Now(c)),
		RequestId:     req.RequestID,
		ParentData:    parentData,
	})
	if req.ScheduleToCloseTimeout > 0 {
		op.ScheduleToCloseTimeout = durationpb.New(req.ScheduleToCloseTimeout)
	}
	if err := nexusoperation.TransitionScheduled.Apply(op, ctx, nexusoperation.EventScheduled{}); err != nil {
		return nil, err
	}
	if c.Operations == nil {
		c.Operations = make(chasm.Map[string, *nexusoperation.Operation])
	}
	c.Operations[req.Key] = chasm.NewComponentField(ctx, op)
	// An empty map field deserializes as nil.
	if c.State.Operations == nil {
		c.State.Operations = make(map[string]*testspb.TestNexusCallerOperation)
	}
	c.State.Operations[req.Key] = &testspb.TestNexusCallerOperation{
		Input:  req.Input,
		Status: testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SCHEDULED,
	}
	return proto.CloneOf(c.State), nil
}

// RequestCancelOperation requests Nexus cancellation of the Operation under the given key.
func (c *NexusCaller) RequestCancelOperation(
	ctx chasm.MutableContext,
	req RequestCancelNexusCallerOperationRequest,
) (*testspb.TestNexusCaller, error) {
	field, ok := c.Operations[req.Key]
	if !ok {
		return nil, serviceerror.NewNotFoundf("operation %q not found", req.Key)
	}
	if err := field.Get(ctx).RequestCancel(ctx, &nexusoperationpb.CancellationState{
		RequestedTime: timestamppb.New(ctx.Now(c)),
		RequestId:     req.RequestID,
	}); err != nil {
		return nil, err
	}
	c.State.Operations[req.Key].CancellationStatus = testspb.TEST_NEXUS_CALLER_CANCELLATION_STATUS_REQUESTED
	return proto.CloneOf(c.State), nil
}

func (c *NexusCaller) Describe(_ chasm.Context, _ DescribeNexusCallerRequest) (*testspb.TestNexusCaller, error) {
	return proto.CloneOf(c.State), nil
}

// record returns the recorded state of op, which is created with the Operation.
func (c *NexusCaller) record(op *nexusoperation.Operation) (*testspb.TestNexusCallerOperation, error) {
	key := &wrapperspb.StringValue{}
	if err := op.GetParentData().UnmarshalTo(key); err != nil {
		return nil, serviceerror.NewInternalf("failed to decode operation key: %v", err)
	}
	record, ok := c.State.Operations[key.GetValue()]
	if !ok {
		return nil, serviceerror.NewInternalf("no record for operation %q", key.GetValue())
	}
	return record, nil
}

// NexusOperationInvocationData returns the input the operation was scheduled with.
func (c *NexusCaller) NexusOperationInvocationData(
	_ chasm.Context,
	op *nexusoperation.Operation,
) (nexusoperation.InvocationData, error) {
	record, err := c.record(op)
	if err != nil {
		return nexusoperation.InvocationData{}, err
	}
	return nexusoperation.InvocationData{Input: record.GetInput()}, nil
}

func (c *NexusCaller) OnNexusOperationStarted(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	operationToken string,
	startTime *time.Time,
	links []*commonpb.Link,
) error {
	record, err := c.record(op)
	if err != nil {
		return err
	}
	if err := nexusoperation.TransitionStarted.Apply(op, ctx, nexusoperation.EventStarted{
		OperationToken: operationToken,
		StartTime:      startTime,
	}); err != nil {
		return err
	}
	record.Status = testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED
	record.OperationToken = operationToken
	record.Links = append(record.Links, links...)
	return nil
}

func (c *NexusCaller) OnNexusOperationCompleted(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	result *commonpb.Payload,
	links []*commonpb.Link,
) error {
	record, err := c.record(op)
	if err != nil {
		return err
	}
	if err := nexusoperation.TransitionSucceeded.Apply(op, ctx, nexusoperation.EventSucceeded{Result: result}); err != nil {
		return err
	}
	record.Status = testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED
	record.Result = result
	record.Links = append(record.Links, links...)
	return nil
}

func (c *NexusCaller) OnNexusOperationFailed(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	cause *failurepb.Failure,
) error {
	record, err := c.record(op)
	if err != nil {
		return err
	}
	if err := nexusoperation.TransitionFailed.Apply(op, ctx, nexusoperation.EventFailed{Failure: cause}); err != nil {
		return err
	}
	record.Status = testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED
	record.Failure = cause
	return nil
}

func (c *NexusCaller) OnNexusOperationCanceled(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	cause *failurepb.Failure,
) error {
	record, err := c.record(op)
	if err != nil {
		return err
	}
	if err := nexusoperation.TransitionCanceled.Apply(op, ctx, nexusoperation.EventCanceled{Failure: cause}); err != nil {
		return err
	}
	record.Status = testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_CANCELED
	record.Failure = cause
	return nil
}

func (c *NexusCaller) OnNexusOperationTimedOut(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	cause *failurepb.Failure,
	fromAttempt bool,
) error {
	record, err := c.record(op)
	if err != nil {
		return err
	}
	if err := nexusoperation.TransitionTimedOut.Apply(op, ctx, nexusoperation.EventTimedOut{
		Failure:     cause,
		FromAttempt: fromAttempt,
	}); err != nil {
		return err
	}
	record.Status = testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_TIMED_OUT
	record.Failure = cause
	return nil
}

func (c *NexusCaller) OnNexusOperationCancellationCompleted(ctx chasm.MutableContext, op *nexusoperation.Operation) error {
	record, err := c.record(op)
	if err != nil {
		return err
	}
	if err := nexusoperation.TransitionCancellationSucceeded.Apply(
		op.Cancellation.Get(ctx), ctx, nexusoperation.EventCancellationSucceeded{},
	); err != nil {
		return err
	}
	record.CancellationStatus = testspb.TEST_NEXUS_CALLER_CANCELLATION_STATUS_SUCCEEDED
	return nil
}

func (c *NexusCaller) OnNexusOperationCancellationFailed(
	ctx chasm.MutableContext,
	op *nexusoperation.Operation,
	cause *failurepb.Failure,
) error {
	record, err := c.record(op)
	if err != nil {
		return err
	}
	if err := nexusoperation.TransitionCancellationFailed.Apply(
		op.Cancellation.Get(ctx), ctx, nexusoperation.EventCancellationFailed{Failure: cause},
	); err != nil {
		return err
	}
	record.CancellationStatus = testspb.TEST_NEXUS_CALLER_CANCELLATION_STATUS_FAILED
	record.CancellationFailure = cause
	return nil
}

func (c *NexusCaller) WorkflowTypeName() string {
	return ""
}
