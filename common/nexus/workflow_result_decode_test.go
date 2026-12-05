package nexus

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/server/common/rpc"
	"google.golang.org/protobuf/proto"
)

func resultFailureNexus(details string) nexus.Failure {
	return nexus.Failure{Metadata: map[string]string{"type": WorkflowResultFailureType}, Details: []byte(details)}
}

// canonicalDetails is what the sender produces for a marshaled failure.
func canonicalDetails(data []byte) string {
	return `"` + base64.StdEncoding.EncodeToString(data) + `"`
}

// failureOfProtoSize is a failure whose proto size is exactly size.
func failureOfProtoSize(size int) *failurepb.Failure {
	f := &failurepb.Failure{}
	for n := size - 5; ; n++ { // a message field has a tag and a length of up to 4 bytes
		f.Message = strings.Repeat("a", n)
		if proto.Size(f) >= size {
			break
		}
	}
	if proto.Size(f) != size {
		panic("unreachable size")
	}
	return f
}

func TestIsTrustedWorkflowResultOperation(t *testing.T) {
	t.Parallel()

	const service = "temporal.api.workflowservice.v1.WorkflowService"
	require.True(t, IsTrustedWorkflowResultOperation(SystemEndpoint, service, GetWorkflowExecutionResultOperation))
	require.False(t, IsTrustedWorkflowResultOperation("endpoint", service, GetWorkflowExecutionResultOperation))
	require.False(t, IsTrustedWorkflowResultOperation(SystemEndpoint, "service", GetWorkflowExecutionResultOperation))
	require.False(t, IsTrustedWorkflowResultOperation(SystemEndpoint, service, "SignalWithStartWorkflowExecution"))
}

func TestWorkflowResultFailureFromNexusKeepsOtherFailuresOnTheBaseline(t *testing.T) {
	t.Parallel()

	got, err := WorkflowResultFailureFromNexus(nexus.Failure{Message: "plain"})
	require.NoError(t, err)
	want, err := NexusFailureToTemporalFailure(nexus.Failure{Message: "plain"})
	require.NoError(t, err)
	require.True(t, proto.Equal(want, got))
}

func TestWorkflowResultDecoderMatchesEncoderLimits(t *testing.T) {
	t.Parallel()

	maxProto := maxResultFailureProtoSize()
	marshal := func(f *failurepb.Failure) []byte {
		data, err := proto.Marshal(f)
		require.NoError(t, err)
		return data
	}
	nested := &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
		Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("d"), ExternalPayloads: []*commonpb.Payload_ExternalPayloadDetails{{SizeBytes: 1}}}}},
	}}}

	for name, tc := range map[string]struct {
		details string
		want    error // nil: accepted
	}{
		"largest fitting proto":      {details: canonicalDetails(marshal(failureOfProtoSize(maxProto)))},
		"one byte over":              {details: canonicalDetails(marshal(failureOfProtoSize(maxProto + 1))), want: errFailureTooLarge},
		"proto of 1600004 bytes":     {details: canonicalDetails(marshal(failureOfProtoSize(1_600_004))), want: errFailureTooLarge},
		"budget depth":               {details: canonicalDetails(marshal(chain(maxWorkflowResultFailureDepth, nested)))},
		"over the budget depth":      {details: canonicalDetails(marshal(chain(maxWorkflowResultFailureDepth+1, nested))), want: errFailureTooDeep},
		"97 levels":                  {details: canonicalDetails(marshal(chain(97, &failurepb.Failure{}))), want: errFailureMalformed},
		"parse depth far beyond":     {details: canonicalDetails(marshal(chain(20_000, &failurepb.Failure{}))), want: errFailureMalformed},
		"empty":                      {details: canonicalDetails(nil)},
		"escaped base64":             {details: `"AAAA"`, want: errFailureMalformed},
		"missing quotes":             {details: `AAAA`, want: errFailureMalformed},
		"padding stripped":           {details: `"AA"`, want: errFailureMalformed},
		"white space":                {details: ` "AAAA"`, want: errFailureMalformed},
		"url alphabet":               {details: `"_-__"`, want: errFailureMalformed},
		"not a protobuf":             {details: canonicalDetails([]byte{0xff}), want: errFailureMalformed},
		"an object":                  {details: `{"a":1}`, want: errFailureMalformed},
		"just a quote":               {details: `"`, want: errFailureMalformed},
		"empty details":              {details: ``, want: errFailureMalformed},
		"details over the allowance": {details: `"` + strings.Repeat("A", 4*(maxProto/3)+4) + `"`, want: errFailureTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := WorkflowResultFailureFromNexus(resultFailureNexus(tc.details))
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, got)
		})
	}
}

func TestWorkflowResultDecoderAllocatesNothingForOversizedDetails(t *testing.T) {
	// Not parallel: it reads process-wide allocation counters.
	oversized := resultFailureNexus(`"` + strings.Repeat("A", 3*rpc.MaxNexusAPIRequestBodyBytes) + `"`)
	var err error
	allocated := allocatedBy(func() { _, err = WorkflowResultFailureFromNexus(oversized) })
	require.ErrorIs(t, err, errFailureTooLarge)
	require.Less(t, allocated, uint64(16*1024))
}
