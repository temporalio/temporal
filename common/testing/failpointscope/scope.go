package failpointscope

import (
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/testx/failpoint"
)

// The names of the dimensions in the scope of a rule.
const (
	NamespaceIDName   = "namespaceID"
	ShardIDName       = "shardID"
	EndpointName      = "endpoint"
	RemoteClusterName = "remoteCluster"
)

// NamespaceID is the ID of the namespace a call site reports for an execution.
var NamespaceID = failpoint.NewDimension(NamespaceIDName)

// ShardID is the ID of the history shard a call site reports for an execution.
var ShardID = failpoint.NewDimension(ShardIDName)

// Endpoint identifies a call by its full gRPC method, or by its HTTP method and escaped path. It is not a Nexus endpoint.
var Endpoint = failpoint.NewDimension(EndpointName)

// RemoteCluster identifies the remote cluster by name.
var RemoteCluster = failpoint.NewDimension(RemoteClusterName)

// RuleDimensions are the dimensions a failpoint rule's scope can name.
// Use scope: {namespaceID: <id>} to limit a rule to that namespace.
var RuleDimensions = map[string]failpoint.Dimension{
	NamespaceIDName:   NamespaceID,
	ShardIDName:       ShardID,
	EndpointName:      Endpoint,
	RemoteClusterName: RemoteCluster,
}

// NamespaceScope reports the namespace ID of an execution. An empty ID yields an empty scope.
func NamespaceScope(id namespace.ID) failpoint.Scope {
	if id == "" {
		return nil
	}
	return failpoint.Scope{NamespaceID.Is(id)}
}
