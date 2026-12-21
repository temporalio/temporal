package draft

import (
	"testing"

	"github.com/stretchr/testify/require"
	protometapb "go.temporal.io/api/protometa/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestMethodsFromFiles(t *testing.T) {
	draftSchema := protodesc.ToFileDescriptorProto(protometapb.File_temporal_api_next_protometa_v1_draft_proto)
	descriptorProto := protodesc.ToFileDescriptorProto(descriptorpb.File_google_protobuf_descriptor_proto)

	draftOpts := func(feature string) *descriptorpb.MethodOptions {
		opts := &descriptorpb.MethodOptions{}
		proto.SetExtension(opts, protometapb.E_DraftMethod, feature)
		return opts
	}

	workflowFile := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("temporal/api/workflowservice/v1/test_methods.proto"),
		Package:    proto.String("temporal.api.workflowservice.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{draftSchema.GetName()},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Req")},
			{Name: proto.String("Resp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("WorkflowService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("StableMethod"),
						InputType:  proto.String(".temporal.api.workflowservice.v1.Req"),
						OutputType: proto.String(".temporal.api.workflowservice.v1.Resp"),
					},
					{
						Name:       proto.String("DraftUnary"),
						InputType:  proto.String(".temporal.api.workflowservice.v1.Req"),
						OutputType: proto.String(".temporal.api.workflowservice.v1.Resp"),
						Options:    draftOpts("wf-feature"),
					},
					{
						Name:            proto.String("DraftClientStream"),
						InputType:       proto.String(".temporal.api.workflowservice.v1.Req"),
						OutputType:      proto.String(".temporal.api.workflowservice.v1.Resp"),
						ClientStreaming: proto.Bool(true),
						Options:         draftOpts("stream-feature"),
					},
					{
						Name:            proto.String("DraftServerStream"),
						InputType:       proto.String(".temporal.api.workflowservice.v1.Req"),
						OutputType:      proto.String(".temporal.api.workflowservice.v1.Resp"),
						ServerStreaming: proto.Bool(true),
						Options:         draftOpts("stream-feature"),
					},
					{
						Name:       proto.String("EmptyDraftFeature"),
						InputType:  proto.String(".temporal.api.workflowservice.v1.Req"),
						OutputType: proto.String(".temporal.api.workflowservice.v1.Resp"),
						Options:    draftOpts(""),
					},
					{
						Name:       proto.String("WhitespaceDraftFeature"),
						InputType:  proto.String(".temporal.api.workflowservice.v1.Req"),
						OutputType: proto.String(".temporal.api.workflowservice.v1.Resp"),
						Options:    draftOpts("bad feature"),
					},
				},
			},
		},
	}

	operatorFile := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("temporal/api/operatorservice/v1/test_methods.proto"),
		Package:    proto.String("temporal.api.operatorservice.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{draftSchema.GetName()},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("OpReq")},
			{Name: proto.String("OpResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("OperatorService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("DraftOperator"),
						InputType:  proto.String(".temporal.api.operatorservice.v1.OpReq"),
						OutputType: proto.String(".temporal.api.operatorservice.v1.OpResp"),
						Options:    draftOpts("op-feature"),
					},
				},
			},
		},
	}

	uncoveredFile := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("temporal/api/other/v1/test_methods.proto"),
		Package:    proto.String("temporal.api.other.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{draftSchema.GetName()},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("OtherReq")},
			{Name: proto.String("OtherResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("OtherService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("DraftOther"),
						InputType:  proto.String(".temporal.api.other.v1.OtherReq"),
						OutputType: proto.String(".temporal.api.other.v1.OtherResp"),
						Options:    draftOpts("other-feature"),
					},
				},
			},
		},
	}

	adminFile := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("temporal/server/api/adminservice/v1/test_methods.proto"),
		Package:    proto.String("temporal.server.api.adminservice.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{draftSchema.GetName()},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("AdminReq")},
			{Name: proto.String("AdminResp")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("AdminService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("DraftAdmin"),
						InputType:  proto.String(".temporal.server.api.adminservice.v1.AdminReq"),
						OutputType: proto.String(".temporal.server.api.adminservice.v1.AdminResp"),
						Options:    draftOpts("admin-feature"),
					},
				},
			},
		},
	}

	files, err := protodesc.NewFiles(&descriptorpb.FileDescriptorSet{
		File: []*descriptorpb.FileDescriptorProto{
			descriptorProto,
			draftSchema,
			workflowFile,
			operatorFile,
			uncoveredFile,
			adminFile,
		},
	})
	require.NoError(t, err)

	got := MethodsFromFiles(files)
	require.Equal(t, map[string]string{
		"/temporal.api.workflowservice.v1.WorkflowService/DraftUnary":             "wf-feature",
		"/temporal.api.workflowservice.v1.WorkflowService/EmptyDraftFeature":      "",
		"/temporal.api.workflowservice.v1.WorkflowService/WhitespaceDraftFeature": "bad feature",
		"/temporal.api.operatorservice.v1.OperatorService/DraftOperator":          "op-feature",
	}, got)

	// Malformed draft_method annotations stay recorded and fail closed in IsEnabled.
	permissive := NewSelection(func() []string { return []string{"", "bad feature"} })
	for _, fullMethod := range []string{
		"/temporal.api.workflowservice.v1.WorkflowService/EmptyDraftFeature",
		"/temporal.api.workflowservice.v1.WorkflowService/WhitespaceDraftFeature",
	} {
		enabled, err := IsEnabled(permissive, got[fullMethod])
		require.NoError(t, err)
		require.False(t, enabled)
	}

	require.Empty(t, MethodsFromFiles(nil))
}

func TestIsEnabled(t *testing.T) {
	t.Run("nil selection", func(t *testing.T) {
		enabled, err := IsEnabled(nil, "feature-a")
		require.NoError(t, err)
		require.False(t, enabled)
	})

	t.Run("rejects empty and whitespace features without loading selection", func(t *testing.T) {
		s := NewSelection(func() []string {
			t.Fatal("unexpected config lookup for malformed feature token")
			return nil
		})
		for _, feature := range []string{"", " ", "feature a", " feature", "feature\tname", "feature\u00a0name"} {
			enabled, err := IsEnabled(s, feature)
			require.NoError(t, err)
			require.False(t, enabled)
		}
	})

	t.Run("enabled and disabled", func(t *testing.T) {
		reads := 0
		s := NewSelection(func() []string {
			reads++
			return []string{"feature-a"}
		})
		enabled, err := IsEnabled(s, "feature-a")
		require.NoError(t, err)
		require.True(t, enabled)

		enabled, err = IsEnabled(s, "feature-b")
		require.NoError(t, err)
		require.False(t, enabled)
		require.Equal(t, 1, reads)
	})

	t.Run("panic recovery", func(t *testing.T) {
		s := NewSelection(func() []string {
			panic("sensitive dynamic config")
		})
		enabled, err := IsEnabled(s, "feature-a")
		require.False(t, enabled)
		require.EqualError(t, err, "draft feature check failed")
	})
}
