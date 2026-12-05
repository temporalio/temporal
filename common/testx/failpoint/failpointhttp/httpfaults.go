// Package failpointhttp injects faults into HTTP client calls.
package failpointhttp

import (
	"errors"
	"net/http"

	"go.temporal.io/testx/failpoint"
)

var (
	Request = failpoint.NewFaultKey("http.request",
		"Returns a transport error before an outbound HTTP call, skipping the call.")
	Response = failpoint.NewFaultKey("http.response",
		"Returns a transport error in place of an outbound HTTP call's result after it ran.")
)

// Result is the argument supplied to callbacks on Response.
type Result struct {
	Request  *http.Request
	Response *http.Response
	Err      error
}

// Wrapper applies failpoints to outbound HTTP calls.
type Wrapper struct {
	registry *failpoint.Registry
	scope    func(*http.Request) failpoint.Scope
}

func NewWrapper(registry *failpoint.Registry, scope func(*http.Request) failpoint.Scope) Wrapper {
	return Wrapper{registry: registry, scope: scope}
}

// Wrap applies faults before and after an HTTP call. A wrapper without a registry returns inner as is.
func (w Wrapper) Wrap(inner func(*http.Request) (*http.Response, error)) func(*http.Request) (*http.Response, error) {
	if w.registry == nil {
		return inner
	}
	return func(req *http.Request) (*http.Response, error) {
		ctx := req.Context()
		// Routing can rewrite the request. Both keys match the original scope.
		var scope failpoint.Scope
		if w.scope != nil {
			scope = w.scope(req)
		}
		if fault := Request.FailWith(ctx, w.registry, req, scope...); fault != nil {
			return nil, fault
		}

		resp, err := inner(req)

		result := Result{Request: req, Response: resp, Err: err}
		if fault := Response.FailWith(ctx, w.registry, result, scope...); fault != nil {
			// The caller no longer owns the discarded response body.
			if closeErr := closeResponse(resp); closeErr != nil {
				fault = errors.Join(fault, closeErr)
			}
			return nil, fault
		}
		return resp, err
	}
}

func closeResponse(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}
	return resp.Body.Close()
}
