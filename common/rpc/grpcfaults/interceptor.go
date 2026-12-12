package grpcfaults

import (
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"google.golang.org/grpc"
)

// Call is the wrapper of a unary gRPC handler: see failpointgrpc.Call.
var Call = failpointgrpc.Call

type Result = failpointgrpc.Result

// UnaryServerInterceptor checks for failpoints before and after the handler.
// The optional resolver looks up names for requests without a namespace ID.
func UnaryServerInterceptor(
	registry *failpoint.Registry,
	resolveNamespaceID func(namespace.Name) namespace.ID,
) grpc.UnaryServerInterceptor {
	return failpointgrpc.UnaryServerInterceptor(registry, requestScope(resolveNamespaceID))
}

// StreamServerInterceptor stamps each received request's scope on the stream context.
func StreamServerInterceptor(
	registry *failpoint.Registry,
	resolveNamespaceID func(namespace.Name) namespace.ID,
) grpc.StreamServerInterceptor {
	return failpointgrpc.StreamServerInterceptor(registry, requestScope(resolveNamespaceID))
}

func requestScope(resolveNamespaceID func(namespace.Name) namespace.ID) func(string, any) failpoint.Scope {
	return func(method string, req any) failpoint.Scope {
		var id namespace.ID
		// TODO: requests that carry the namespace ID in another field, such as DescribeNamespaceRequest
		// and adminservice.GetNamespaceRequest, have no namespace in their scope.
		if request, ok := req.(interceptor.NamespaceIDGetter); ok {
			id = namespace.ID(request.GetNamespaceId())
		}
		if id == "" && resolveNamespaceID != nil {
			if request, ok := req.(interceptor.NamespaceNameGetter); ok {
				if name := namespace.Name(request.GetNamespace()); name != "" {
					id = resolveNamespaceID(name)
				}
			}
		}
		return append(failpointscope.NamespaceScope(id), failpointscope.Endpoint.Is(method))
	}
}
