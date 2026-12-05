package nexus

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/rpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const namespaceCapAboveCeiling = 3 * 1024 * 1024

// callbackIngress is the real completion client against a server that enforces the same limits as the frontend
// completion handler: the fixed body ceiling, and the namespace result cap on a success payload.
type callbackIngress struct {
	t        *testing.T
	nsCap    int
	gotErr   *nexus.OperationError
	gotValue *commonpb.Payload
}

func (c *callbackIngress) CompleteOperation(ctx context.Context, r *nexusrpc.CompletionRequest) error {
	if r.State == nexus.OperationStateSucceeded {
		var result *commonpb.Payload
		if err := r.Result.Consume(&result); err != nil {
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid result content")
		}
		if result.Size() > c.nsCap {
			return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "result exceeds size limit")
		}
		c.gotValue = result
		return nil
	}
	c.gotErr = r.Error
	return nil
}

func (c *callbackIngress) deliver(opErr *nexus.OperationError, result *commonpb.Payload) error {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, rpc.MaxNexusAPIRequestBodyBytes)
		nexusrpc.NewCompletionHTTPHandler(nexusrpc.CompletionHandlerOptions{
			Handler:    c,
			Serializer: PayloadSerializer,
		}).ServeHTTP(w, r)
	}))
	c.t.Cleanup(srv.Close)
	client := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{Serializer: PayloadSerializer})
	options := nexusrpc.CompleteOperationOptions{Error: opErr}
	if opErr == nil {
		options.Result = result
	}
	return client.CompleteOperation(c.t.Context(), srv.URL, options)
}

func completedCloseEvent(values ...*commonpb.Payload) *historypb.HistoryEvent {
	return &historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
			WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
				Result: &commonpb.Payloads{Payloads: values},
			},
		},
	}
}

func encryptedOfSize(size int) *commonpb.Payload {
	p := &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("binary/encrypted")}}
	// The data field adds a tag and a length varint of up to 3 bytes.
	for n := size - proto.Size(p) - 4; ; n++ {
		p.Data = make([]byte, n)
		if proto.Size(p) >= size {
			break
		}
	}
	if proto.Size(p) != size {
		panic("unreachable size")
	}
	return p
}

func failureWithDetails(n int) *failurepb.Failure {
	return &failurepb.Failure{
		Message: "boom",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: make([]byte, n)}}},
		}},
	}
}

func TestWorkflowResultSuccessBoundsAtCallbackIngress(t *testing.T) {
	t.Parallel()

	ceiling := rpc.MaxNexusAPIRequestBodyBytes
	for _, tc := range []struct {
		name         string
		payload      *commonpb.Payload
		nsCap        int
		wantOversize bool
	}{
		{name: "at the ceiling with a larger namespace cap", payload: encryptedOfSize(ceiling), nsCap: namespaceCapAboveCeiling},
		{name: "over the ceiling with a larger namespace cap", payload: encryptedOfSize(ceiling + 1), nsCap: namespaceCapAboveCeiling, wantOversize: true},
		{name: "at the namespace cap below the ceiling", payload: encryptedOfSize(1000), nsCap: 1000},
		{name: "over the namespace cap below the ceiling", payload: encryptedOfSize(1001), nsCap: 1000, wantOversize: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, opErr, err := WorkflowResultFromCloseEvent(completedCloseEvent(tc.payload), tc.nsCap)
			require.NoError(t, err)
			ingress := &callbackIngress{t: t, nsCap: tc.nsCap}
			if tc.wantOversize {
				require.Nil(t, got)
				require.NoError(t, ingress.deliver(opErr, nil))
				failure, err := WorkflowResultFailureFromNexus(ingress.gotErr.Cause.(*nexus.FailureError).Failure)
				require.NoError(t, err)
				require.Contains(t, failure.GetMessage(), "size limit")
				return
			}
			require.Nil(t, opErr)
			require.NoError(t, ingress.deliver(nil, got))
			// proto.Equal: a go-cmp diff of megabytes takes minutes under the race detector.
			require.True(t, proto.Equal(tc.payload, ingress.gotValue))
		})
	}
}

func TestWorkflowResultFailureBoundsAtCallbackIngress(t *testing.T) {
	t.Parallel()

	// The largest failure proto whose callback body still fits the ceiling, and one byte more.
	largest := maxResultFailureProtoSize()
	for _, tc := range []struct {
		name         string
		original     *failurepb.Failure
		wantOversize bool
	}{
		{name: "largest failure that fits the ceiling", original: failureOfProtoSize(largest)},
		{name: "one byte over", original: failureOfProtoSize(largest + 1), wantOversize: true},
		{name: "well over with a larger namespace cap", original: failureWithDetails(rpc.MaxNexusAPIRequestBodyBytes), wantOversize: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(tc.original), namespaceCapAboveCeiling)
			require.NoError(t, err)
			ingress := &callbackIngress{t: t, nsCap: namespaceCapAboveCeiling}
			require.NoError(t, ingress.deliver(opErr, nil), "the callback must settle")
			if !tc.wantOversize {
				// The body is exactly as long as the ceiling allows, to the byte.
				require.LessOrEqual(t, callbackBodySize(t, opErr), rpc.MaxNexusAPIRequestBodyBytes)
				require.Greater(t, callbackBodySize(t, opErr)+4, rpc.MaxNexusAPIRequestBodyBytes)
			}
			failure, err := WorkflowResultFailureFromNexus(ingress.gotErr.Cause.(*nexus.FailureError).Failure)
			require.NoError(t, err)
			if tc.wantOversize {
				require.Contains(t, failure.GetMessage(), "size limit")
				return
			}
			require.True(t, proto.Equal(tc.original, failure))
		})
	}

	t.Run("fallback fits whatever the namespace cap", func(t *testing.T) {
		t.Parallel()
		_, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(failureWithDetails(100)), 0)
		require.NoError(t, err)
		require.NoError(t, (&callbackIngress{t: t}).deliver(opErr, nil))
	})
}

func callbackBodySize(t *testing.T, opErr *nexus.OperationError) int {
	t.Helper()
	size := 0
	client := nexusrpc.NewCompletionHTTPClient(nexusrpc.CompletionHTTPClientOptions{
		Serializer: PayloadSerializer,
		HTTPCaller: func(r *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			n, err := rec.Body.ReadFrom(r.Body)
			require.NoError(t, err)
			size = int(n)
			return rec.Result(), nil
		},
	})
	require.NoError(t, client.CompleteOperation(t.Context(), "http://localhost", nexusrpc.CompleteOperationOptions{Error: opErr}))
	return size
}

func TestWorkflowResultUnencodableFailureSettles(t *testing.T) {
	t.Parallel()

	// A string that is not UTF-8 cannot be marshaled, on every retry. Settling it keeps the callback from retrying.
	for name, f := range map[string]*failurepb.Failure{
		"plain":                {Message: "wrapper", Cause: &failurepb.Failure{Source: "\xff"}},
		"failed with canceled": {FailureInfo: &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}}, Cause: &failurepb.Failure{Source: "\xff"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(f), 1<<20)
			require.NoError(t, err)
			require.Nil(t, got)
			require.Equal(t, nexus.OperationStateFailed, opErr.State)
			failure, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
			require.NoError(t, err)
			require.Contains(t, failure.GetMessage(), "cannot be encoded")
			require.True(t, failure.GetServerFailureInfo().GetNonRetryable())
		})
	}

	// A Duration with mixed signs survives proto storage and the binary encoding unchanged.
	malformed := &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
		NextRetryDelay: &durationpb.Duration{Seconds: 1, Nanos: -1},
	}}}
	_, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(malformed), 1<<20)
	require.NoError(t, err)
	failure, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
	require.NoError(t, err)
	require.True(t, proto.Equal(malformed, failure))
}
