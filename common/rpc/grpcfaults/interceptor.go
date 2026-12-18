package grpcfaults

import (
	"context"
	"strings"

	"go.temporal.io/server/common/api"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"google.golang.org/grpc"
)

// UnaryCall is the wrapper of a unary gRPC handler: see failpointgrpc.UnaryCall.
var UnaryCall = failpointgrpc.UnaryCall

type Result = failpointgrpc.Result

// StreamSend and StreamRecv are the wrappers of the messages of a gRPC server stream: see
// failpointgrpc.StreamSend and failpointgrpc.StreamRecv.
var (
	StreamSend = failpointgrpc.StreamSend
	StreamRecv = failpointgrpc.StreamRecv
)

// UnaryServerInterceptor checks for failpoints before and after the handler.
// The optional resolver looks up names for requests without a namespace ID.
func UnaryServerInterceptor(
	registry *failpoint.Registry,
	resolveNamespaceID func(namespace.Name) namespace.ID,
) grpc.UnaryServerInterceptor {
	intercept := failpointgrpc.UnaryServerInterceptor(registry, scopeOf(resolveNamespaceID))
	if intercept == nil {
		return nil
	}
	return func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		// The control service must stay reachable to release holds and clear rules.
		if strings.HasPrefix(info.FullMethod, api.FailpointServicePrefix) {
			return handler(ctx, request)
		}
		return intercept(ctx, request, info, handler)
	}
}

// StreamServerInterceptor checks for failpoints before and after each message that a handler sends or
// receives on a server stream. The scope of a message is its method and, when the message carries one,
// its namespace, as for a unary request. The registry can be configured after the stream opens.
func StreamServerInterceptor(
	registry *failpoint.Registry,
	resolveNamespaceID func(namespace.Name) namespace.ID,
) grpc.StreamServerInterceptor {
	return failpointgrpc.StreamServerInterceptor(registry, scopeOf(resolveNamespaceID))
}

func scopeOf(resolveNamespaceID func(namespace.Name) namespace.ID) func(method string, message any) failpoint.Scope {
	return func(method string, message any) failpoint.Scope {
		var id namespace.ID
		// TODO: requests that carry the namespace ID in another field, such as DescribeNamespaceRequest
		// and adminservice.GetNamespaceRequest, have no namespace in their scope.
		if request, ok := message.(interceptor.NamespaceIDGetter); ok {
			id = namespace.ID(request.GetNamespaceId())
		}
		if id == "" && resolveNamespaceID != nil {
			if request, ok := message.(interceptor.NamespaceNameGetter); ok {
				if name := namespace.Name(request.GetNamespace()); name != "" {
					id = resolveNamespaceID(name)
				}
			}
		}
		return append(failpointscope.NamespaceScope(id), failpointscope.Endpoint.Is(method))
	}
}
