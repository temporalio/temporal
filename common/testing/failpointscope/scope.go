// Package failpointscope holds what the server adds to the generic failpoint package: the
// dimensions along which its failpoints are scoped.
package failpointscope

import (
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/testx/failpoint"
)

// The namespace of an execution, which a failpoint can match by ID or by name.
var (
	NamespaceID = failpoint.NewDimension("namespaceID")
	Namespace   = failpoint.NewDimension("namespace")
)

// RuleDimensions are the dimensions that the scope of a failpoint rule can name. "namespace" limits
// a rule to the executions in the namespace with that name, which the call sites report by name
// or, if they know only the ID, through the namespace cache.
var RuleDimensions = map[string]failpoint.Dimension{"namespace": Namespace}

// Scope returns the scope of an execution in a namespace. A call site that doesn't know the ID or
// the name passes it empty, and the scope leaves it out.
func Scope(id namespace.ID, name namespace.Name) failpoint.Scope {
	scope := make(failpoint.Scope, 0, 2)
	if id != "" {
		scope = append(scope, NamespaceID.Is(id))
	}
	if name != "" {
		scope = append(scope, Namespace.Is(name))
	}
	return scope
}
