package nexus

import (
	"strings"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// unknownGroups is the wire form of a field no schema declares, a group nested depth levels deep.
func unknownGroups(depth int) []byte {
	var b []byte
	for range depth {
		b = protowire.AppendTag(b, 1000, protowire.StartGroupType)
	}
	for range depth {
		b = protowire.AppendTag(b, 1000, protowire.EndGroupType)
	}
	return b
}

// prostDepth is how deep prost, which counts the groups that Go skips without counting, finds the message.
func prostDepth(m protoreflect.Message) int {
	deepest := 0
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		child := func(c protoreflect.Value) {
			deepest = max(deepest, prostDepth(c.Message()))
		}
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool { child(mv); return true })
			}
		case fd.IsList():
			if fd.Message() != nil {
				for i, l := 0, v.List(); i < l.Len(); i++ {
					child(l.Get(i))
				}
			}
		case fd.Message() != nil:
			child(v)
		default:
		}
		return true
	})
	return 1 + max(deepest, unknownGroupDepth(m.GetUnknown()))
}

// unknownGroupDepth is the deepest nesting of groups in unknown fields. Length-delimited values are opaque.
func unknownGroupDepth(b []byte) int {
	deepest, depth := 0, 0
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return deepest
		}
		b = b[n:]
		switch typ {
		case protowire.StartGroupType:
			depth++
			deepest = max(deepest, depth)
		case protowire.EndGroupType:
			depth--
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return deepest
			}
			b = b[m:]
		}
	}
	return deepest
}

func failureWithUnknown(where string, unknown []byte) *failurepb.Failure {
	details := &commonpb.Payloads{Payloads: []*commonpb.Payload{{
		Data:             []byte("d"),
		ExternalPayloads: []*commonpb.Payload_ExternalPayloadDetails{{SizeBytes: 1}},
	}}}
	f := &failurepb.Failure{
		Message:           "outer",
		EncodedAttributes: &commonpb.Payload{Data: []byte("e")},
		FailureInfo:       &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Details: details}},
		Cause:             &failurepb.Failure{Message: "inner", Cause: &failurepb.Failure{Message: "leaf"}},
	}
	switch where {
	case "root":
		f.ProtoReflect().SetUnknown(unknown)
	case "cause":
		f.Cause.Cause.ProtoReflect().SetUnknown(unknown)
	case "info":
		f.GetApplicationFailureInfo().ProtoReflect().SetUnknown(unknown)
	case "payload":
		details.Payloads[0].ProtoReflect().SetUnknown(unknown)
	case "external payload details":
		details.Payloads[0].ExternalPayloads[0].ProtoReflect().SetUnknown(unknown)
	case "encoded attributes":
		f.EncodedAttributes.ProtoReflect().SetUnknown(unknown)
	default:
	}
	return f
}

var unknownGroupPlaces = []string{"root", "cause", "info", "payload", "external payload details", "encoded attributes"}

func TestWorkflowResultRejectsUnknownGroups(t *testing.T) {
	t.Parallel()

	for _, where := range unknownGroupPlaces {
		for name, depth := range map[string]int{"shallow": 1, "past the SDK limit": 120} {
			t.Run(where+" "+name, func(t *testing.T) {
				t.Parallel()
				recorded := failureWithUnknown(where, unknownGroups(depth))
				for shape, close := range map[string]*failurepb.Failure{
					"ordinary":      recorded,
					"canceled-type": {FailureInfo: &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}}, Cause: recorded},
				} {
					got, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(close), 3*1024*1024)
					require.NoError(t, err, shape)
					require.Nil(t, got)
					require.Equal(t, nexus.OperationStateFailed, opErr.State, shape)
					failure, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
					require.NoError(t, err, shape)
					require.Contains(t, failure.GetMessage(), "cannot be encoded", shape)
					require.True(t, failure.GetServerFailureInfo().GetNonRetryable(), shape)
					// The caller's poll, with the bounded failure, stays readable for the strictest SDK.
					poll := callerPoll(failure)
					require.NoError(t, sdkDecodes(t, poll), shape)
					require.LessOrEqual(t, prostDepth(poll.ProtoReflect()), sdkRecursionLimit, shape)
				}
			})
		}
	}

	t.Run("the probe is readable by Go and not by prost", func(t *testing.T) {
		t.Parallel()
		// A single failure with a group 120 levels deep: the target's poll decodes in Go whatever the depth.
		recorded := failureWithUnknown("root", unknownGroups(120))
		require.NoError(t, sdkDecodes(t, targetPoll(recorded)))
		require.Greater(t, prostDepth(targetPoll(recorded).ProtoReflect()), sdkRecursionLimit)
	})
}

func TestWorkflowResultDecoderRejectsUnknownGroups(t *testing.T) {
	t.Parallel()

	for _, where := range unknownGroupPlaces {
		t.Run(where, func(t *testing.T) {
			t.Parallel()
			data, err := proto.Marshal(failureWithUnknown(where, unknownGroups(1)))
			require.NoError(t, err)
			got, err := WorkflowResultFailureFromNexus(resultFailureNexus(canonicalDetails(data)))
			require.ErrorIs(t, err, errFailureMalformed)
			require.Nil(t, got)
		})
	}
}

func TestWorkflowResultKeepsOrdinaryUnknownFields(t *testing.T) {
	t.Parallel()

	// A varint, a fixed-width value, and a length-delimited field whose bytes only look like group tags.
	var unknown []byte
	unknown = protowire.AppendTag(unknown, 1000, protowire.VarintType)
	unknown = protowire.AppendVarint(unknown, 7)
	unknown = protowire.AppendTag(unknown, 1001, protowire.Fixed32Type)
	unknown = protowire.AppendFixed32(unknown, 9)
	unknown = protowire.AppendTag(unknown, 1002, protowire.BytesType)
	unknown = protowire.AppendBytes(unknown, unknownGroups(150))
	for _, where := range unknownGroupPlaces {
		t.Run(where, func(t *testing.T) {
			t.Parallel()
			recorded := failureWithUnknown(where, unknown)
			_, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(recorded), 3*1024*1024)
			require.NoError(t, err)
			got, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
			require.NoError(t, err)
			require.True(t, proto.Equal(recorded, got), "unknown fields must survive")
		})
	}
}

func TestWorkflowResultSizeIsCheckedBeforeScanningForGroups(t *testing.T) {
	t.Parallel()

	recorded := failureWithUnknown("root", unknownGroups(1))
	recorded.Message = strings.Repeat("a", 2*1024*1024)
	_, opErr, err := WorkflowResultFromCloseEvent(failedCloseEvent(recorded), 3*1024*1024)
	require.NoError(t, err)
	failure, err := WorkflowResultOperationErrorToTemporalFailure(opErr)
	require.NoError(t, err)
	require.Contains(t, failure.GetMessage(), "size limit")
}

// paddedBoundaryFailure is a legal failure at exactly the cap in the bytes a peer may send, which grows by two bytes
// once parsed: a map entry without its value is serialized with an empty one.
func paddedBoundaryFailure(t *testing.T, size int) []byte {
	t.Helper()
	failureFields := (&failurepb.Failure{}).ProtoReflect().Descriptor().Fields()
	metadata := (&commonpb.Payload{}).ProtoReflect().Descriptor().Fields().ByName("metadata").Number()
	var entry []byte // a map entry with only its key, field 1
	entry = protowire.AppendTag(entry, 1, protowire.BytesType)
	entry = protowire.AppendString(entry, "k")
	var payload []byte
	payload = protowire.AppendTag(payload, metadata, protowire.BytesType)
	payload = protowire.AppendBytes(payload, entry)
	var raw []byte
	raw = protowire.AppendTag(raw, failureFields.ByName("encoded_attributes").Number(), protowire.BytesType)
	raw = protowire.AppendBytes(raw, payload)
	prefix := len(raw)
	for n := size - prefix - 5; ; n++ {
		raw = raw[:prefix]
		raw = protowire.AppendTag(raw, failureFields.ByName("message").Number(), protowire.BytesType)
		raw = protowire.AppendString(raw, strings.Repeat("a", n))
		if len(raw) >= size {
			break
		}
	}
	require.Len(t, raw, size)
	return raw
}

func TestWorkflowResultDecoderCapIsSymmetricWhenParsingGrowsTheFailure(t *testing.T) {
	t.Parallel()

	maxProto := maxResultFailureProtoSize()
	for name, tc := range map[string]struct {
		rawSize int
		want    error
	}{
		// 2 bytes of growth: the raw bytes at the cap parse into a failure the sender would not have sent.
		"raw at the cap, parsed over it":     {rawSize: maxProto, want: errFailureTooLarge},
		"raw 1 under the cap, parsed 1 over": {rawSize: maxProto - 1, want: errFailureTooLarge},
		"raw 2 under the cap, parsed at it":  {rawSize: maxProto - 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw := paddedBoundaryFailure(t, tc.rawSize)
			parsed := &failurepb.Failure{}
			require.NoError(t, proto.Unmarshal(raw, parsed))
			require.Equal(t, tc.rawSize+2, proto.Size(parsed), "the parsed failure is two bytes larger")
			got, err := WorkflowResultFailureFromNexus(resultFailureNexus(canonicalDetails(raw)))
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, maxProto, proto.Size(got))
		})
	}
}
