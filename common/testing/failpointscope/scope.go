package failpointscope

import (
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/testx/failpoint"
)

// The names of the dimensions in the scope of a rule.
const (
	NamespaceIDName   = "namespaceID"
	RPCMethodName     = "rpcMethod"
	RemoteClusterName = "remoteCluster"
)

// NamespaceID is the ID of the namespace a call site reports for an execution.
var NamespaceID = failpoint.NewDimension(NamespaceIDName)

// RPCMethod is the full gRPC method name or the HTTP method and original escaped path,
// such as "POST /a%2Fb/c".
var RPCMethod = failpoint.NewDimension(RPCMethodName)

var RemoteCluster = failpoint.NewDimension(RemoteClusterName)

// RuleDimensions are the dimensions a failpoint rule's scope can name.
// Use scope: {namespaceID: <id>} to limit a rule to that namespace.
var RuleDimensions = map[string]failpoint.Dimension{
	NamespaceIDName:   NamespaceID,
	RPCMethodName:     RPCMethod,
	RemoteClusterName: RemoteCluster,
}

// NamespaceScope reports the namespace ID of an execution. An empty ID yields an empty scope.
func NamespaceScope(id namespace.ID) failpoint.Scope {
	if id == "" {
		return nil
	}
	return failpoint.Scope{NamespaceID.Is(id)}
}
