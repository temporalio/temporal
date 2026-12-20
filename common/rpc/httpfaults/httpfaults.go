// Package httpfaults injects faults into HTTP client calls.
package httpfaults

import (
	"net/http"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointhttp"
)

// Call is the wrapper of an outbound HTTP call: see failpointhttp.Call.
var Call = failpointhttp.Call

type Result = failpointhttp.Result

// SetStatus sets the status code of a response and its status text: see failpointhttp.SetStatus.
var SetStatus = failpointhttp.SetStatus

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
	scope := func(req *http.Request) failpoint.Scope {
		endpoint := failpointscope.Endpoint.Is(req.Method + " " + req.URL.EscapedPath())
		return append(failpointscope.NamespaceScope(namespaceID), endpoint)
	}
	return failpointhttp.NewWrapper(w.registry, scope).Wrap(inner)
}
