package nexus

import (
	"strings"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/rpc"
	"google.golang.org/protobuf/proto"
)

// sdkRecursionLimit stands for the strictest supported SDK decoder: the Python SDK 1.37.0 core decodes worker polls
// with prost, whose recursion limit is 100. Go counts one level less strictly than prost: a review probe saw prost
// accept a 95-level failure in a worker poll, and Go with limit 100 accepts 96. Limit 99 matches it, which
// TestSDKRecursionLimitMatchesProbe pins.
const sdkRecursionLimit = 99

func sdkDecodes(t *testing.T, resp *workflowservice.PollWorkflowTaskQueueResponse) error {
	t.Helper()
	data, err := proto.Marshal(resp)
	require.NoError(t, err)
	return proto.UnmarshalOptions{RecursionLimit: sdkRecursionLimit}.Unmarshal(data, &workflowservice.PollWorkflowTaskQueueResponse{})
}

func pollWithEvent(attrs func() *historypb.HistoryEvent) *workflowservice.PollWorkflowTaskQueueResponse {
	return &workflowservice.PollWorkflowTaskQueueResponse{History: &historypb.History{Events: []*historypb.HistoryEvent{attrs()}}}
}

func targetPoll(f *failurepb.Failure) *workflowservice.PollWorkflowTaskQueueResponse {
	return pollWithEvent(func() *historypb.HistoryEvent {
		return &historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionFailedEventAttributes{
				WorkflowExecutionFailedEventAttributes: &historypb.WorkflowExecutionFailedEventAttributes{Failure: f},
			},
		}
	})
}

func callerPoll(cause *failurepb.Failure) *workflowservice.PollWorkflowTaskQueueResponse {
	return pollWithEvent(func() *historypb.HistoryEvent {
		return &historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED,
			Attributes: &historypb.HistoryEvent_NexusOperationFailedEventAttributes{
				NexusOperationFailedEventAttributes: &historypb.NexusOperationFailedEventAttributes{Failure: &failurepb.Failure{
					Message: "nexus operation completed unsuccessfully",
					FailureInfo: &failurepb.Failure_NexusOperationExecutionFailureInfo{
						NexusOperationExecutionFailureInfo: &failurepb.NexusOperationFailureInfo{},
					},
					Cause: cause,
				}},
			},
		}
	})
}

func TestSDKRecursionLimitMatchesProbe(t *testing.T) {
	t.Parallel()

	// The review probe: the 95-level failure in the target's own poll decodes, the equivalent caller poll does not.
	probe := chain(95, &failurepb.Failure{Message: "leaf"})
	require.NoError(t, sdkDecodes(t, targetPoll(probe)))
	require.Error(t, sdkDecodes(t, callerPoll(probe)))
	require.Error(t, sdkDecodes(t, targetPoll(chain(96, &failurepb.Failure{Message: "leaf"}))))
}

func TestWorkflowResultFailureDepthForSupportedSDKs(t *testing.T) {
	t.Parallel()

	// The deepest level carries the deepest nested data a failure can: payloads with external payload details.
	deepest := &failurepb.Failure{
		Message: "leaf",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{
				Data:             []byte("d"),
				ExternalPayloads: []*commonpb.Payload_ExternalPayloadDetails{{SizeBytes: 1}},
			}}},
		}},
	}
	canceledTop := func(cause *failurepb.Failure) *failurepb.Failure {
		return &failurepb.Failure{
			Message:     "canceled",
			FailureInfo: &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}},
			Cause:       cause,
		}
	}
	budget := maxWorkflowResultFailureDepth
	for _, tc := range []struct {
		name     string
		recorded *failurepb.Failure // its depth counts the top level
		tooDeep  bool
	}{
		{name: "ordinary at the budget", recorded: chain(budget, deepest)},
		{name: "ordinary over the budget", recorded: chain(budget+1, deepest), tooDeep: true},
		{name: "the review probe", recorded: chain(95, deepest), tooDeep: true},
		// The wrapper added for a canceled-typed failure counts against the same budget.
		{name: "canceled-typed at the budget", recorded: canceledTop(chain(budget-2, deepest))},
		{name: "canceled-typed over the budget", recorded: canceledTop(chain(budget-1, deepest)), tooDeep: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(tc.recorded), 3*1024*1024)
			require.NoError(t, err)
			require.Nil(t, got)
			require.Equal(t, nexus.OperationStateFailed, opErr.State)
			failure, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
			require.NoError(t, err)
			require.Nil(t, failure.GetCanceledFailureInfo())
			if tc.tooDeep {
				require.Contains(t, failure.GetMessage(), "nested too deeply")
				require.True(t, failure.GetServerFailureInfo().GetNonRetryable())
			} else {
				original := failure
				if tc.recorded.GetCanceledFailureInfo() != nil {
					original = failure.GetCause()
				}
				require.True(t, proto.Equal(tc.recorded, original))
			}
			require.NoError(t, (&callbackIngress{t: t, nsCap: 3 * 1024 * 1024}).deliver(opErr, nil))
			// The caller's history reaches the worker in a poll response, which the strictest SDK must decode.
			require.NoError(t, sdkDecodes(t, callerPoll(failure)))
		})
	}
}

// Not parallel: these read process-wide allocation counters.
func TestWorkflowResultRejectsWholeChainWithoutBuildingTheBody(t *testing.T) {
	const budget = 256 * 1024 // far below any of the oversized bodies
	manyEmptyPayloads := func(n int) *failurepb.Failure {
		return &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Details: &commonpb.Payloads{Payloads: make([]*commonpb.Payload, n)},
		}}}
	}
	emptyEntries := manyEmptyPayloads(900_000) // about 1.8 MiB of two-byte entries
	for i := range emptyEntries.GetApplicationFailureInfo().Details.Payloads {
		emptyEntries.GetApplicationFailureInfo().Details.Payloads[i] = &commonpb.Payload{}
	}
	for name, recorded := range map[string]*failurepb.Failure{
		"many empty repeated entries": emptyEntries,
		"escaped source":              {Message: "m", Source: strings.Repeat("\x01", 1_700_000)},
		"escaped application type": {FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: strings.Repeat("\"", 1_700_000)},
		}},
		"two levels that each fit": {
			Message: strings.Repeat("a", 900_000),
			Cause:   &failurepb.Failure{Message: strings.Repeat("b", 900_000)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			event := failedCloseEvent(recorded)
			var opErr *nexus.OperationError
			allocated := allocatedBy(func() {
				_, opErr, _ = WorkflowResultFromCloseEvent(event, 3*1024*1024)
			})
			require.NotNil(t, opErr)
			failure, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
			require.NoError(t, err)
			require.Contains(t, failure.GetMessage(), "size limit")
			require.Less(t, allocated, uint64(budget))
		})
	}
}

func TestWorkflowResultSuccessSizingBuildsNoHeader(t *testing.T) {
	// A header copies the metadata. Sizing must not, even when the body is one byte over the ceiling.
	p := &commonpb.Payload{
		Metadata: map[string][]byte{
			"encoding": []byte("unknown/nexus-content"),
			"big":      make([]byte, 1<<20),
		},
		Data: make([]byte, rpc.MaxNexusAPIRequestBodyBytes+1),
	}
	event := completedCloseEvent(p)
	var opErr *nexus.OperationError
	allocated := allocatedBy(func() {
		_, opErr, _ = WorkflowResultFromCloseEvent(event, 8*1024*1024)
	})
	require.NotNil(t, opErr)
	require.Less(t, allocated, uint64(256*1024))
}

func TestWorkflowResultFailureEncoderKeepsEverything(t *testing.T) {
	t.Parallel()

	require.NotPanics(t, func() {
		nf, err := WorkflowResultFailureToNexusFailure(nil)
		require.NoError(t, err)
		got, err := WorkflowResultFailureFromNexus(nf)
		require.NoError(t, err)
		require.True(t, proto.Equal(&failurepb.Failure{}, got))
	})

	withUnknown := &failurepb.Failure{Message: "m", Cause: &failurepb.Failure{Message: "inner"}}
	withUnknown.ProtoReflect().SetUnknown([]byte{0xf8, 0x0f, 0x01}) // an unknown varint field
	_, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(withUnknown), 1<<20)
	require.NoError(t, err)
	got, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
	require.NoError(t, err)
	require.True(t, proto.Equal(withUnknown, got), "unknown fields must survive")
}

func BenchmarkWorkflowResultRejectManyEmptyEntries(b *testing.B) {
	f := &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
		Details: &commonpb.Payloads{Payloads: make([]*commonpb.Payload, 900_000)},
	}}}
	for i := range f.GetApplicationFailureInfo().Details.Payloads {
		f.GetApplicationFailureInfo().Details.Payloads[i] = &commonpb.Payload{}
	}
	event := failedCloseEvent(f)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _ = WorkflowResultFromCloseEvent(event, 3*1024*1024)
	}
}

func BenchmarkWorkflowResultRejectUnknownContentSuccess(b *testing.B) {
	event := completedCloseEvent(&commonpb.Payload{
		Metadata: map[string][]byte{"encoding": []byte("unknown/nexus-content"), "big": make([]byte, 1<<20)},
		Data:     make([]byte, rpc.MaxNexusAPIRequestBodyBytes+1),
	})
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _ = WorkflowResultFromCloseEvent(event, 8*1024*1024)
	}
}

func TestWorkflowResultFailureSurvivesHSMCompletionConversion(t *testing.T) {
	t.Parallel()

	// The HSM completion path sends the failure from the frontend to History as a Nexus failure proto.
	original := &failurepb.Failure{Message: "outer", Source: "GoSDK", Cause: &failurepb.Failure{Message: "inner", Source: "JavaSDK"}}
	_, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(original), 1<<20)
	require.NoError(t, err)
	wire := NexusFailureToProtoFailure(*opErr.OriginalFailure.Cause)
	back, err := WorkflowResultFailureFromNexus(ProtoFailureToNexusFailure(wire))
	require.NoError(t, err)
	require.True(t, proto.Equal(original, back))
}
