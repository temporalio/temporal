package draft

import (
	"reflect"
	"strings"
	"testing"
	"unicode"

	"github.com/stretchr/testify/require"
	_ "go.temporal.io/api/common/v1"
	_ "go.temporal.io/api/errordetails/v1"
	_ "go.temporal.io/api/failure/v1"
	_ "go.temporal.io/api/nexus/v1"
	_ "go.temporal.io/api/operatorservice/v1"
	protometapb "go.temporal.io/api/protometa/v1"
	_ "go.temporal.io/api/workflowservice/v1"
	_ "go.temporal.io/server/common/draft/testfixture"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

type excludedChannel struct {
	target string
	reason string
}

// excludedDraftPackagePrefixes lists protobuf package prefixes (with trailing
// dot) whose messages cross excluded channels where runtime draft omission does
// not run. Keep aligned with api and api-go.
var excludedDraftPackagePrefixes = []excludedChannel{
	{
		target: "temporal.api.errordetails.v1.",
		reason: "travels through gRPC status details, which are excluded from unary payload draft omission",
	},
	{
		target: "temporal.api.nexus.v1.",
		reason: "Nexus protocol package whose messages cross direct Nexus HTTP handlers (bypassing the gRPC DraftFieldsInterceptor); banning the package prefix prevents new top-level nexus.v1 messages from silently leaking over HTTP",
	},
}

// excludedDraftMessageRoots lists exact protobuf message full names that cross
// excluded channels directly (along with any message lexically nested inside
// them). Draft fields/messages must not be reachable from any of these roots.
// Keep aligned with api and api-go.
var excludedDraftMessageRoots = []excludedChannel{
	{
		target: "temporal.api.common.v1.Link",
		reason: "converted directly to/from HTTP Link headers across inbound and outbound Nexus HTTP boundaries (start, cancel, completion, and outbound callbacks)",
	},
	{
		target: "temporal.api.common.v1.Payload",
		reason: "serialized/deserialized directly via commonnexus.PayloadSerializer on Nexus HTTP boundaries (also transitively reachable from errordetails.v1, listed explicitly so the Nexus boundary contract is self-documenting)",
	},
	{
		target: "temporal.api.failure.v1.Failure",
		reason: "serialized/deserialized directly via protojson inside Nexus HTTP failure details (also transitively reachable from errordetails.v1, listed explicitly so the Nexus boundary contract is self-documenting)",
	},
}

func excludedChannelReason(name protoreflect.FullName) (string, bool) {
	fullName := string(name)
	for _, entry := range excludedDraftPackagePrefixes {
		if strings.HasPrefix(fullName, entry.target) {
			return entry.reason, true
		}
	}
	for _, entry := range excludedDraftMessageRoots {
		if fullName == entry.target || strings.HasPrefix(fullName, entry.target+".") {
			return entry.reason, true
		}
	}
	return "", false
}

func TestExcludedChannelReason(t *testing.T) {
	for _, tc := range []struct {
		name           protoreflect.FullName
		wantExcluded   bool
		wantReasonPart string
	}{
		{
			name:           "temporal.api.errordetails.v1.NotFoundFailure",
			wantExcluded:   true,
			wantReasonPart: "gRPC status details",
		},
		{
			name:           "temporal.api.nexus.v1.Request",
			wantExcluded:   true,
			wantReasonPart: "direct Nexus HTTP handlers",
		},
		{
			name:           "temporal.api.nexus.v1.Request.Nested",
			wantExcluded:   true,
			wantReasonPart: "direct Nexus HTTP handlers",
		},
		{
			name:           "temporal.api.common.v1.Link",
			wantExcluded:   true,
			wantReasonPart: "HTTP Link headers",
		},
		{
			name:           "temporal.api.common.v1.Link.WorkflowEvent",
			wantExcluded:   true,
			wantReasonPart: "HTTP Link headers",
		},
		{
			name:         "temporal.api.common.v1.LinkExtra",
			wantExcluded: false,
		},
		{
			name:           "temporal.api.common.v1.Payload",
			wantExcluded:   true,
			wantReasonPart: "commonnexus.PayloadSerializer",
		},
		{
			name:           "temporal.api.failure.v1.Failure",
			wantExcluded:   true,
			wantReasonPart: "protojson",
		},
		{
			name:         "temporal.api.nexusoperation.v1.Operation",
			wantExcluded: false,
		},
		{
			name:         "temporal.api.common.v1.Payloads",
			wantExcluded: false,
		},
		{
			name:         "temporal.api.common.v1.Memo",
			wantExcluded: false,
		},
		{
			name:         "temporal.api.failure.v1.ApplicationFailureInfo",
			wantExcluded: false,
		},
		{
			name:         "temporal.api.workflowservice.v1.StartWorkflowExecutionRequest",
			wantExcluded: false,
		},
		{
			name:         "temporal.api.drafttest.v1.Message",
			wantExcluded: false,
		},
	} {
		t.Run(string(tc.name), func(t *testing.T) {
			reason, excluded := excludedChannelReason(tc.name)
			require.Equal(t, tc.wantExcluded, excluded)
			if tc.wantExcluded {
				require.Contains(t, reason, tc.wantReasonPart)
			} else {
				require.Empty(t, reason)
			}
		})
	}
}

// Inspect the descriptors actually linked by the server, independently of the generator planner.
func TestCoverage(t *testing.T) {
	messages := map[protoreflect.FullName]protoreflect.MessageDescriptor{}
	affected := map[protoreflect.FullName]bool{}
	visitedPrefixes := map[string]bool{}
	var collect func(protoreflect.MessageDescriptors)
	collect = func(descriptors protoreflect.MessageDescriptors) {
		for i := 0; i < descriptors.Len(); i++ {
			message := descriptors.Get(i)
			if message.IsMapEntry() {
				continue
			}
			messages[message.FullName()] = message
			for _, entry := range excludedDraftPackagePrefixes {
				if strings.HasPrefix(string(message.FullName()), entry.target) {
					visitedPrefixes[entry.target] = true
				}
			}
			if draftType(message) {
				affected[message.FullName()] = true
			}
			collect(message.Messages())
			fields := message.Fields()
			for j := 0; j < fields.Len(); j++ {
				feature, _ := proto.GetExtension(fields.Get(j).Options(), protometapb.E_Draft).(string)
				if feature != "" || draftFieldType(fields.Get(j)) {
					affected[message.FullName()] = true
				}
			}
		}
	}
	draftMethods := Methods()
	expectedDraftMethods := map[string]string{}
	visitedCoveredServices := map[protoreflect.FullName]bool{}
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		if !strings.HasPrefix(string(file.Package()), "temporal.api.") {
			return true
		}
		collect(file.Messages())
		services := file.Services()
		for i := 0; i < services.Len(); i++ {
			service := services.Get(i)
			if coveredMethodServices[service.FullName()] {
				visitedCoveredServices[service.FullName()] = true
			}
			serviceMethods := service.Methods()
			for j := 0; j < serviceMethods.Len(); j++ {
				method := serviceMethods.Get(j)
				inputFeatures := draftTypeFeatures(method.Input())
				outputFeatures := draftTypeFeatures(method.Output())
				if !proto.HasExtension(method.Options(), protometapb.E_DraftMethod) {
					require.Empty(t, inputFeatures, "stable RPC %s must not reference draft_message input %s", method.FullName(), method.Input().FullName())
					require.Empty(t, outputFeatures, "stable RPC %s must not reference draft_message output %s", method.FullName(), method.Output().FullName())
					continue
				}
				feature, _ := proto.GetExtension(method.Options(), protometapb.E_DraftMethod).(string)
				require.NotEmpty(t, feature, "draft_method %s must specify a non-empty feature name", method.FullName())
				require.False(t, strings.ContainsFunc(feature, unicode.IsSpace), "draft_method %s feature %q must not contain whitespace", method.FullName(), feature)
				require.False(t, method.IsStreamingClient() || method.IsStreamingServer(), "draft_method %s must be unary", method.FullName())
				require.True(t, coveredMethodServices[service.FullName()], "draft_method %s belongs to uncovered service %s", method.FullName(), service.FullName())
				for _, f := range inputFeatures {
					require.Equal(t, feature, f, "draft_method %s feature %q must match draft_message input %s feature %q", method.FullName(), feature, method.Input().FullName(), f)
				}
				for _, f := range outputFeatures {
					require.Equal(t, feature, f, "draft_method %s feature %q must match draft_message output %s feature %q", method.FullName(), feature, method.Output().FullName(), f)
				}
				fullMethod := "/" + string(service.FullName()) + "/" + string(method.Name())
				expectedDraftMethods[fullMethod] = feature
				require.Equal(t, feature, draftMethods[fullMethod], "draft_method %s must be present in draft.Methods()", method.FullName())
			}
		}
		return true
	})
	require.Equal(t, expectedDraftMethods, draftMethods, "draft.Methods() must match exactly the discovered draft_method RPCs")
	for serviceName := range coveredMethodServices {
		require.True(t, visitedCoveredServices[serviceName], "covered service %s must be linked and checked", serviceName)
	}
	for _, entry := range excludedDraftPackagePrefixes {
		require.True(t, visitedPrefixes[entry.target], "excluded package prefix %q must be linked and checked", entry.target)
	}
	for _, entry := range excludedDraftMessageRoots {
		desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(entry.target))
		require.NoError(t, err, "excluded message root %q must exist in protoregistry.GlobalFiles", entry.target)
		_, ok := desc.(protoreflect.MessageDescriptor)
		require.True(t, ok, "excluded root %q must resolve to a message descriptor", entry.target)
		require.Contains(t, messages, protoreflect.FullName(entry.target), "excluded message root %q must be collected", entry.target)
	}
	require.Contains(t, messages, protoreflect.FullName("temporal.api.drafttest.v1.Message"))
	require.True(t, affected["temporal.api.drafttest.v1.EmptyDraft"], "empty draft messages still require omission")
	for changed := true; changed; {
		changed = false
		for name, message := range messages {
			if affected[name] {
				continue
			}
			fields := message.Fields()
			for i := 0; i < fields.Len(); i++ {
				field := fields.Get(i)
				if field.IsMap() {
					field = field.MapValue()
				}
				if child := field.Message(); child != nil && affected[child.FullName()] {
					affected[name] = true
					changed = true
					break
				}
			}
		}
	}
	omitter := reflect.TypeFor[draftOmitter]()
	for name, message := range messages {
		if reason, excluded := excludedChannelReason(name); excluded {
			require.False(t, affected[name], "excluded message %s must not reach draft fields/messages (%s)", name, reason)
		}
		messageType, err := protoregistry.GlobalTypes.FindMessageByName(name)
		require.NoError(t, err, "linked Go type missing for %s", message.FullName())
		implements := reflect.TypeOf(messageType.Zero().Interface()).Implements(omitter)
		require.Equal(t, affected[name], implements, "%s: generated omission method missing or stale", name)
	}
}

func draftType(d protoreflect.Descriptor) bool {
	return len(draftTypeFeatures(d)) > 0
}

func draftTypeFeatures(d protoreflect.Descriptor) []string {
	var features []string
	for ; d != nil; d = d.Parent() {
		if message, ok := d.(protoreflect.MessageDescriptor); ok {
			feature, _ := proto.GetExtension(message.Options(), protometapb.E_DraftMessage).(string)
			if feature != "" {
				features = append(features, feature)
			}
		}
	}
	return features
}

func draftFieldType(field protoreflect.FieldDescriptor) bool {
	if field.IsMap() {
		field = field.MapValue()
	}
	if message := field.Message(); message != nil {
		return draftType(message)
	}
	if enum := field.Enum(); enum != nil {
		return draftType(enum)
	}
	return false
}
