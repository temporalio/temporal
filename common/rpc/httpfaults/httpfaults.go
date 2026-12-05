// Package httpfaults injects faults into HTTP client calls.
package httpfaults

import (
	"net/http"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointhttp"
)

// Request and Response are fault keys scoped by namespace ID, HTTP method, and original escaped path.
var (
	Request  = failpointhttp.Request
	Response = failpointhttp.Response
)

// Result is the argument supplied to callbacks on Response.
type Result = failpointhttp.Result

// Wrapper applies failpoints to outbound HTTP calls.
type Wrapper struct {
	registry *failpoint.Registry
}

func NewWrapper(registry *failpoint.Registry) Wrapper {
	return Wrapper{registry: registry}
}

// Wrap applies faults before and after an HTTP call. A wrapper without a registry returns inner as is.
func (w Wrapper) Wrap(
	namespaceID namespace.ID,
	inner func(*http.Request) (*http.Response, error),
) func(*http.Request) (*http.Response, error) {
	return failpointhttp.NewWrapper(w.registry, func(req *http.Request) failpoint.Scope {
		return append(failpointscope.NamespaceScope(namespaceID), failpointscope.RPCMethod.Is(req.Method+" "+req.URL.EscapedPath()))
	}).Wrap(inner)
}
