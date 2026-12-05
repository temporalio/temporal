package grpcfaults

import (
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"google.golang.org/grpc"
)

// Request and Response are fault keys scoped by namespace ID and full gRPC method.
var (
	Request  = failpointgrpc.Request
	Response = failpointgrpc.Response
)

// Result is the argument supplied to callbacks on Response.
type Result = failpointgrpc.Result

// UnaryServerInterceptor returns a unary server interceptor that checks for
// failpoints before and after the handler. A nil registry needs no interceptor.
// An optional resolveNamespaceID resolves names for requests without a namespace ID.
func UnaryServerInterceptor(
	registry *failpoint.Registry,
	resolveNamespaceID func(namespace.Name) namespace.ID,
) grpc.UnaryServerInterceptor {
	return failpointgrpc.UnaryServerInterceptor(registry, func(method string, req any) failpoint.Scope {
		var id namespace.ID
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
		return append(failpointscope.NamespaceScope(id), failpointscope.RPCMethod.Is(method))
	})
}
