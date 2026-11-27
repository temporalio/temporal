package nexus

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/rpc"
	"google.golang.org/protobuf/proto"
)

// successBodyLength is the body length of a success callback built by the real completion client.
func successBodyLength(t testing.TB, payload *commonpb.Payload) int {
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
	require.NoError(t, client.CompleteOperation(t.Context(), "http://localhost", nexusrpc.CompleteOperationOptions{Result: payload}))
	return size
}

func TestSerializedPayloadLengthMatchesCompletionCodec(t *testing.T) {
	t.Parallel()

	meta := func(kv ...string) map[string][]byte {
		m := map[string][]byte{}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = []byte(kv[i+1])
		}
		return m
	}
	data := []byte("some data \x00\xff")
	for name, p := range map[string]*commonpb.Payload{
		"nil":                {},
		"no metadata":        {Data: data},
		"binary/null":        {Metadata: meta("encoding", "binary/null")},
		"binary/plain":       {Metadata: meta("encoding", "binary/plain"), Data: data},
		"json/plain":         {Metadata: meta("encoding", "json/plain"), Data: data},
		"json/plain extra":   {Metadata: meta("encoding", "json/plain", "codec", "x"), Data: data},
		"binary/protobuf":    {Metadata: meta("encoding", "binary/protobuf", "messageType", "a.B"), Data: data},
		"protobuf no type":   {Metadata: meta("encoding", "binary/protobuf"), Data: data},
		"json/protobuf":      {Metadata: meta("encoding", "json/protobuf", "messageType", "a.B"), Data: data},
		"encrypted":          {Metadata: meta("encoding", "binary/encrypted"), Data: data},
		"unknown content":    {Metadata: meta("encoding", "unknown/nexus-content", "type", "text/plain"), Data: data},
		"unknown no encoded": {Metadata: meta("custom", "v"), Data: data},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, successBodyLength(t, p), serializedPayloadLength(p))
		})
	}
}

func TestWorkflowResultFailureBodySizeMatchesCompletionCodec(t *testing.T) {
	t.Parallel()

	nested := &failurepb.Failure{
		Message:    "outer <&> \"quoted\"\n\u2028 \x01",
		StackTrace: strings.Repeat("frame\tat <init>()\n", 50),
		Source:     "GoSDK",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type:    "T<&>",
			Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Metadata: map[string][]byte{"k": []byte("v<&>")}, Data: []byte("<&>\u2028 data")}}},
		}},
		Cause: &failurepb.Failure{Message: "middle", Cause: &failurepb.Failure{StackTrace: "leaf"}},
	}
	for name, f := range map[string]*failurepb.Failure{
		"escaping nested": nested,
		"empty":           {},
		"message only":    {Message: "m"},
		"large":           {Message: strings.Repeat("m", 100_001)}, // base64 padding of every remainder is covered by sizes
		"large plus one":  {Message: strings.Repeat("m", 100_002)},
		"large plus two":  {Message: strings.Repeat("m", 100_003)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			nf, err := encodeResultFailure(f, 1<<30)
			require.NoError(t, err)
			opErr, err := workflowResultOperationError(nexus.OperationStateFailed, nf)
			require.NoError(t, err)
			require.Equal(t, callbackBodySize(t, opErr), failureBodyFixedLen+base64.StdEncoding.EncodedLen(proto.Size(f)))
		})
	}
}

func chain(depth int, leaf *failurepb.Failure) *failurepb.Failure {
	f := leaf
	for range depth - 1 {
		f = &failurepb.Failure{Message: "x", Cause: f}
	}
	return f
}

func allocatedBy(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// oversizedSuccess is one byte over the fixed ceiling, with a namespace cap that would allow it.
func oversizedSuccess() *historypb.HistoryEvent {
	return completedCloseEvent(encryptedOfSize(rpc.MaxNexusAPIRequestBodyBytes + 1))
}

// escapingFailure has a stack trace that is under the ceiling raw but about six times larger once JSON escaped.
func escapingFailure() *historypb.HistoryEvent {
	return failedCloseEvent(&failurepb.Failure{
		Message:    "m",
		StackTrace: strings.Repeat("\x01", rpc.MaxNexusAPIRequestBodyBytes-1024),
	})
}

// Not parallel: it reads process-wide allocation counters.
func TestWorkflowResultRejectsOversizedContentWithoutBuildingTheBody(t *testing.T) {
	const budget = 256 * 1024 // far below the 2 MiB of the oversized body
	for name, event := range map[string]*historypb.HistoryEvent{
		"success over the ceiling":      oversizedSuccess(),
		"failure that escapes beyond":   escapingFailure(),
		"details over the ceiling":      failedCloseEvent(failureWithDetails(rpc.MaxNexusAPIRequestBodyBytes)),
		"base64 details beyond ceiling": failedCloseEvent(failureWithDetails(rpc.MaxNexusAPIRequestBodyBytes * 3 / 4)),
	} {
		t.Run(name, func(t *testing.T) {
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

func BenchmarkWorkflowResultRejectOversizedSuccess(b *testing.B) {
	event := oversizedSuccess()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _ = WorkflowResultFromCloseEvent(event, 3*1024*1024)
	}
}

func BenchmarkWorkflowResultRejectEscapingFailure(b *testing.B) {
	event := escapingFailure()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _, _ = WorkflowResultFromCloseEvent(event, 3*1024*1024)
	}
}
