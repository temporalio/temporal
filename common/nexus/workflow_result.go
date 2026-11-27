package nexus

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"

	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1/workflowservicenexus"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/rpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// maxWorkflowResultFailureDepth is the deepest cause chain, wrapper included, a workflow result failure may have.
// The strictest decoder a failure reaches is an SDK's: the Python SDK 1.37.0 core decodes the worker's poll response
// with prost, whose recursion limit is 100 nested messages, and it decoded a 95-level failure in the target's own
// poll but rejected the equivalent poll of the caller, where the failure also sits under a Nexus operation failure.
// In the caller's poll the failure chain starts under four envelope levels (response, history, event, attributes)
// and the Nexus operation failure, and its deepest level has up to four more levels of nested payload data. That is
// 9 levels of 100, and the optional canceled-typed wrapper is counted in the chain itself. The budget keeps about
// 25 levels of headroom beyond that for other envelopes, such as the lang SDK activation, and for future wrappers.
// Server decoders stop at 10000 levels, so they never bind. Real failures are a handful of levels deep. The budget
// counts known messages only: groups in unknown fields are rejected outright (see hasUnknownGroup).
const maxWorkflowResultFailureDepth = 64

var (
	errFailureTooDeep   = errors.New("workflow failure is nested too deeply")
	errFailureTooLarge  = errors.New("workflow failure exceeds the callback size limit")
	errFailureMalformed = errors.New("malformed workflow failure")
)

// GetWorkflowExecutionResultOperation is the name of the WorkflowService system Nexus operation.
const GetWorkflowExecutionResultOperation = "GetWorkflowExecutionResult"

// IsWorkflowResultOperation reports whether a Nexus call is the workflow result system operation.
func IsWorkflowResultOperation(service, operation string) bool {
	return service == workflowservicenexus.TemporalAPIWorkflowserviceV1WorkflowService.ServiceName &&
		operation == GetWorkflowExecutionResultOperation
}

// IsTrustedWorkflowResultOperation reports whether a persisted Nexus operation is the workflow result system
// operation. Callers pass the endpoint, service and operation they stored when the operation was scheduled, never
// anything a handler or a callback sent, so a match is a decision of the server's own state. The system endpoint is
// reserved, so no user endpoint can match.
func IsTrustedWorkflowResultOperation(endpoint, service, operation string) bool {
	return endpoint == SystemEndpoint && IsWorkflowResultOperation(service, operation)
}

// WorkflowResultFromCloseEvent converts a terminal workflow event into a detached Nexus outcome.
// There are two bounds. The limit is the namespace result cap, applied to the stored payload or failure proto, which
// is what the caller persists. Independently the callback body must fit the fixed ingress ceiling
// (rpc.MaxNexusAPIRequestBodyBytes), whatever the namespace cap is. The body length is known exactly before anything
// is built (serializedPayloadLength for a success, resultFailureBodyLen for a failure), so rejecting oversized
// content costs no copy of it. A failure nested deeper than maxWorkflowResultFailureDepth also settles as a bounded
// failure.
// The fixed diagnostic that replaces oversized content is a constant of about a hundred bytes and is exempt from the
// cap, so a terminal outcome is returned even when the cap is below every possible success.
// An unencodable failure is deterministic, so it also settles as a bounded non-retryable failure instead of an error
// that would be retried forever. Only a non-close event or an incomplete one is an error.
// A workflow that completed without a result yields a binary/null payload, the same value the
// Nexus HTTP completion path decodes for an empty result, so both delivery paths match.
func WorkflowResultFromCloseEvent(event *historypb.HistoryEvent, limit int) (*commonpb.Payload, *nexus.OperationError, error) {
	var cause *failurepb.Failure
	switch event.GetEventType() {
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
		attrs := event.GetWorkflowExecutionCompletedEventAttributes()
		if attrs == nil || attrs.GetNewExecutionRunId() != "" {
			break
		}
		values := attrs.GetResult().GetPayloads()
		switch len(values) {
		case 0:
			absent := &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("binary/null")}}
			if proto.Size(absent) > limit {
				cause = sizeLimitFailure()
				break
			}
			return absent, nil, nil
		case 1:
			if proto.Size(values[0]) > limit || serializedPayloadLength(values[0]) > rpc.MaxNexusAPIRequestBodyBytes {
				cause = sizeLimitFailure()
				break
			}
			return common.CloneProto(values[0]), nil, nil
		default:
			cause = failure.NewServerFailure("workflow result contains multiple payloads", true)
		}
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
		attrs := event.GetWorkflowExecutionFailedEventAttributes()
		if attrs.GetNewExecutionRunId() == "" {
			cause = attrs.GetFailure()
		}
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
		attrs := event.GetWorkflowExecutionCanceledEventAttributes()
		if attrs != nil {
			cause = &failurepb.Failure{
				Message: "workflow canceled",
				FailureInfo: &failurepb.Failure_CanceledFailureInfo{
					CanceledFailureInfo: &failurepb.CanceledFailureInfo{Details: attrs.GetDetails()},
				},
			}
		}
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
		if attrs := event.GetWorkflowExecutionTerminatedEventAttributes(); attrs != nil {
			cause = terminatedWorkflowResultFailure(attrs)
		}
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
		if attrs := event.GetWorkflowExecutionTimedOutEventAttributes(); attrs != nil && attrs.GetNewExecutionRunId() == "" {
			cause = failure.NewTimeoutFailure("workflow timeout", enumspb.TIMEOUT_TYPE_START_TO_CLOSE)
		}
	default:
		return nil, nil, serviceerror.NewInternalf("expected a workflow close event, got %v", event.GetEventType())
	}
	if cause == nil {
		return nil, nil, serviceerror.NewInternalf("incomplete or unresolved workflow close event %v", event.GetEventType())
	}
	opErr, err := workflowResultFailure(event.GetEventType(), cause, limit)
	return nil, opErr, err
}

// workflowResultFailure builds the terminal operation error, falling back to a fixed size-limit failure when the
// cause or its encoded form is over the limit.
func workflowResultFailure(eventType enumspb.EventType, cause *failurepb.Failure, limit int) (*nexus.OperationError, error) {
	// The operation state follows the close event, never the failure type: a FAILED close may carry a
	// top-level CanceledFailureInfo, which callers would otherwise read as a cancellation.
	state := nexus.OperationStateFailed
	if eventType == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED {
		state = nexus.OperationStateCanceled
	} else if cause.GetCanceledFailureInfo() != nil {
		// History's wire response and the CHASM completion path convey cancellation by the top-level
		// failure type, so keep the original failure intact one level down under a non-canceled wrapper.
		cause = &failurepb.Failure{
			Message: "workflow failed",
			FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "WorkflowFailedWithCanceledFailure", NonRetryable: true},
			},
			Cause: cause,
		}
	}

	fallback := sizeLimitFailure()
	nexusFailure, err := encodeResultFailure(cause, limit)
	switch {
	case err == nil:
		return workflowResultOperationError(state, nexusFailure)
	case errors.Is(err, errFailureTooLarge):
	case errors.Is(err, errFailureTooDeep):
		fallback = failure.NewServerFailure("workflow failure is nested too deeply", true)
	default:
		fallback = failure.NewServerFailure("workflow failure cannot be encoded", true)
	}
	nexusFailure, err = encodeResultFailure(fallback, math.MaxInt)
	if err != nil {
		return nil, err
	}
	return workflowResultOperationError(nexus.OperationStateFailed, nexusFailure)
}

func sizeLimitFailure() *failurepb.Failure {
	return failure.NewServerFailure("workflow result exceeds the size limit", true)
}

func workflowResultOperationError(state nexus.OperationState, nexusFailure nexus.Failure) (*nexus.OperationError, error) {
	opErr := &nexus.OperationError{State: state, Cause: &nexus.FailureError{Failure: nexusFailure}}
	if err := nexusrpc.MarkAsWrapperError(nexusrpc.DefaultFailureConverter(), opErr); err != nil {
		return nil, err
	}
	return opErr, nil
}

// WorkflowResultFailureToNexusFailure encodes a workflow result failure for callers that re-encode a failure
// History returned, so the baseline encoding never repeats the nested subtree or drops fields. It applies the same
// bounds as WorkflowResultFromCloseEvent and returns errFailureTooDeep or errFailureTooLarge past them.
func WorkflowResultFailureToNexusFailure(f *failurepb.Failure) (nexus.Failure, error) {
	return encodeResultFailure(f, math.MaxInt)
}

// WorkflowResultFailureType is the metadata type of a Nexus failure that carries a whole Temporal failure, causes
// included, as a JSON string of the base64 of its binary protobuf in the details. It is how a workflow result failure
// travels between servers: one copy of the failure whose exact size is known without building it, with unknown
// fields kept. NexusFailureToTemporalFailure decodes it.
const WorkflowResultFailureType = "temporal.api.failure.v1.Failure+proto"

// failureBodyFixedLen is the length of the callback body of an empty failure: the Nexus failure with the type
// metadata and a details string without its content.
var failureBodyFixedLen = func() int {
	b, _ := json.Marshal(nexus.Failure{
		Metadata: map[string]string{"type": WorkflowResultFailureType},
		Details:  json.RawMessage(`""`),
	}) // Marshaling cannot fail.
	return len(b)
}()

// maxResultFailureProtoSize is the largest failure proto whose callback body fits the fixed ingress ceiling: base64
// takes 4 bytes per 3, so the body of the next byte would not fit. The sender and the decoder share it.
func maxResultFailureProtoSize() int {
	return 3 * ((rpc.MaxNexusAPIRequestBodyBytes - failureBodyFixedLen) / 4)
}

// resultFailureNestedMessages is the room the parser's recursion limit leaves, on top of the depth budget, for the
// messages nested in one failure: its info, payloads, a payload and its external payload details.
const resultFailureNestedMessages = 8

// encodeResultFailure encodes the whole cause chain as one binary protobuf (see WorkflowResultFailureType). Every bound
// is checked before anything is allocated, so oversized content is rejected without a copy of it: first the depth,
// by walking the chain, then one proto.Size against both the namespace cap, which applies to what the caller
// persists, and the ingress ceiling, which applies to the body. The chosen encoding costs a third more bytes than the
// proto, so a failure fits the 2 MiB ceiling up to maxResultFailureProtoSize, about 1.5 MiB.
func encodeResultFailure(f *failurepb.Failure, namespaceCap int) (nexus.Failure, error) {
	depth := 0
	for l := f; l != nil; l = l.GetCause() {
		if depth++; depth > maxWorkflowResultFailureDepth {
			return nexus.Failure{}, errFailureTooDeep
		}
	}
	size := proto.Size(f)
	if size > namespaceCap || size > maxResultFailureProtoSize() {
		return nexus.Failure{}, errFailureTooLarge
	}
	if hasUnknownGroup(f.ProtoReflect()) {
		return nexus.Failure{}, errFailureMalformed
	}
	data, err := proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(make([]byte, 0, size), f)
	if err != nil {
		return nexus.Failure{}, err
	}
	details := make([]byte, 0, base64.StdEncoding.EncodedLen(size)+2)
	details = append(details, '"')
	details = base64.StdEncoding.AppendEncode(details, data)
	details = append(details, '"')
	return nexus.Failure{
		Metadata: map[string]string{"type": WorkflowResultFailureType},
		Details:  details,
	}, nil
}

// WorkflowResultFailureFromNexus converts a Nexus failure to a Temporal failure for a workflow result operation. It
// decodes the result encoding (see WorkflowResultFailureType) and leaves every other failure to the baseline
// conversion.
//
// Only call it when server state, not the message, says the operation is the workflow result operation: the persisted
// endpoint, service and operation (IsTrustedWorkflowResultOperation), or a failure this process encoded itself. The
// type is plain metadata that any handler or callback can send, so NexusFailureToTemporalFailure never decodes it.
// The call sites are the History handler of the result operation, the HSM operation completion
// (handleOperationError, which serves both the synchronous failure and the callback) and the CHASM synchronous
// failure (newInvocationResult).
//
// The CHASM completion callback is not one of them yet. The frontend converts the callback's failure before the
// operation is loaded, so it cannot know the identity, and today it takes the baseline conversion. E1 owns that
// integration and it must land before the result operation is registered: it needs the raw Nexus failure carried to
// the loaded operation, which verifies IsTrustedWorkflowResultOperation and then calls this function.
//
// The decoder accepts exactly what the sender produces and nothing else: a quoted padded base64 string no longer
// than the sender's allowance, a failure no deeper than maxWorkflowResultFailureDepth, and no parse deeper than that
// plus the nested messages. Anything else is errFailureTooLarge, errFailureTooDeep or errFailureMalformed, so no
// failure the SDKs cannot read is ever stored. The length is checked before anything is allocated.
func WorkflowResultFailureFromNexus(f nexus.Failure) (*failurepb.Failure, error) {
	if f.Metadata["type"] != WorkflowResultFailureType {
		return NexusFailureToTemporalFailure(f)
	}
	details := f.Details
	if len(details) < 2 || details[0] != '"' || details[len(details)-1] != '"' {
		return nil, errFailureMalformed
	}
	encoded := details[1 : len(details)-1]
	if len(encoded) > base64.StdEncoding.EncodedLen(maxResultFailureProtoSize()) {
		return nil, errFailureTooLarge
	}
	if len(encoded)%4 != 0 {
		return nil, errFailureMalformed
	}
	data := make([]byte, base64.StdEncoding.DecodedLen(len(encoded)))
	n, err := base64.StdEncoding.Strict().Decode(data, encoded)
	// Decode skips line breaks, which the sender never writes: the length tells.
	padding := 0
	for padding < 2 && padding < len(encoded) && encoded[len(encoded)-1-padding] == '=' {
		padding++
	}
	if err != nil || n != len(encoded)/4*3-padding {
		return nil, errFailureMalformed
	}
	decoded := &failurepb.Failure{}
	if err := (proto.UnmarshalOptions{RecursionLimit: maxWorkflowResultFailureDepth + resultFailureNestedMessages}).Unmarshal(data[:n], decoded); err != nil {
		return nil, errFailureMalformed
	}
	depth := 0
	for l := decoded; l != nil; l = l.GetCause() {
		if depth++; depth > maxWorkflowResultFailureDepth {
			return nil, errFailureTooDeep
		}
	}
	// Parsing can normalize bytes into a larger failure, such as a map entry without its value, so the cap holds for
	// what is returned, not only for what was received: the sender checks the same size.
	if proto.Size(decoded) > maxResultFailureProtoSize() {
		return nil, errFailureTooLarge
	}
	if hasUnknownGroup(decoded.ProtoReflect()) {
		return nil, errFailureMalformed
	}
	return decoded, nil
}

// hasUnknownGroup reports whether any message of the failure carries an unknown field that is a group, or an unknown
// field that does not parse. The failure's schema declares no groups, so a group can only be a peer's or a forged
// field, and the Go parser skips it without counting its nesting against the recursion limit, whereas prost counts it:
// a single failure with groups nested a hundred deep is then readable by this server and by the target's own poll,
// and unreadable by an SDK once the caller's history wraps it in more levels. Rejecting every unknown group costs a
// peer's forward compatibility nothing that matters, as unknown scalar and length-delimited fields are kept. Bytes
// inside a length-delimited field are opaque and never scanned. The walk visits every known message of the failure,
// causes and payloads included, and runs only after the size checks.
func hasUnknownGroup(m protoreflect.Message) bool {
	if unknownFieldsHaveGroup(m.GetUnknown()) {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					found = hasUnknownGroup(mv.Message())
					return !found
				})
			}
		case fd.IsList():
			if fd.Message() != nil {
				for i, l := 0, v.List(); i < l.Len() && !found; i++ {
					found = hasUnknownGroup(l.Get(i).Message())
				}
			}
		case fd.Message() != nil:
			found = hasUnknownGroup(v.Message())
		default:
		}
		return !found
	})
	return found
}

func unknownFieldsHaveGroup(b []byte) bool {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || typ == protowire.StartGroupType || typ == protowire.EndGroupType {
			return true
		}
		m := protowire.ConsumeFieldValue(num, typ, b[n:])
		if m < 0 {
			return true
		}
		b = b[n+m:]
	}
	return false
}

// WorkflowResultOperationErrorToTemporalFailure is OperationErrorToTemporalFailure for a workflow result operation:
// it decodes with WorkflowResultFailureFromNexus, so the same rule about when to call it applies.
func WorkflowResultOperationErrorToTemporalFailure(opErr *nexus.OperationError) (*failurepb.Failure, error) {
	var nf nexus.Failure
	if opErr.OriginalFailure != nil {
		nf = *opErr.OriginalFailure
	} else {
		var err error
		nf, err = nexusrpc.DefaultFailureConverter().ErrorToFailure(opErr)
		if err != nil {
			return nil, err
		}
	}
	return WorkflowResultFailureFromNexus(*nexusrpc.UnwrapFailure(&nf))
}

func terminatedWorkflowResultFailure(attrs *historypb.WorkflowExecutionTerminatedEventAttributes) *failurepb.Failure {
	cause := &failurepb.Failure{
		Message: attrs.GetReason(),
		FailureInfo: &failurepb.Failure_TerminatedFailureInfo{
			TerminatedFailureInfo: &failurepb.TerminatedFailureInfo{Identity: attrs.GetIdentity()},
		},
	}
	// TerminatedFailureInfo has no details field. Preserve the original payloads in the cause.
	if details := attrs.GetDetails(); details != nil {
		cause.Cause = &failurepb.Failure{
			FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Details: details},
			},
		}
	}
	return cause
}
