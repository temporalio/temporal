package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestRenderService_UnsupportedStreamingFails(t *testing.T) {
	const reqName = "temporal.server.api.adminservice.v1.DescribeClusterRequest"
	req, err := protoregistry.GlobalFiles.FindDescriptorByName(reqName)
	require.NoError(t, err)

	for name, streams := range map[string][2]bool{
		"client only": {true, false},
		"server only": {false, true},
	} {
		t.Run(name, func(t *testing.T) {
			fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
				Name:       new("test_stream.proto"),
				Package:    new("test.stream"),
				Syntax:     new("proto3"),
				Dependency: []string{req.ParentFile().Path()},
				Service: []*descriptorpb.ServiceDescriptorProto{{
					Name: new("Svc"),
					Method: []*descriptorpb.MethodDescriptorProto{{
						Name:            new("Stream"),
						InputType:       proto.String("." + reqName),
						OutputType:      proto.String("." + reqName),
						ClientStreaming: new(streams[0]),
						ServerStreaming: new(streams[1]),
					}},
				}},
			}, protoregistry.GlobalFiles)
			require.NoError(t, err)

			var methods = fd.Services().Get(0).Methods()
			_, err = renderService(methods)
			require.ErrorContains(t, err, "test.stream.Svc.Stream is client-only or server-only streaming")
		})
	}
}
