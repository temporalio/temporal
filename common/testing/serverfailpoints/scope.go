// Package serverfailpoints holds what the server adds to the generic failpoint package: the
// dimensions along which its failpoints are scoped.
package serverfailpoints

import (
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/testx/failpoint"
)

// The namespace of an execution, which a failpoint can match by ID or by name.
var (
	NamespaceID = failpoint.NewDimension("namespaceID")
	Namespace   = failpoint.NewDimension("namespace")
)

// Scope returns the scope of an execution in a namespace. A call site that doesn't know the ID or
// the name passes it empty, and the scope leaves it out.
func Scope(id namespace.ID, name namespace.Name) failpoint.Scope {
	scope := make(failpoint.Scope, 0, 2)
	if id != "" {
		scope = append(scope, NamespaceID.Is(id.String()))
	}
	if name != "" {
		scope = append(scope, Namespace.Is(name.String()))
	}
	return scope
}
