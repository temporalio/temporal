// Package failpointhttp injects faults into HTTP client calls.
package failpointhttp

import (
	"errors"
	"net/http"

	"go.temporal.io/testx/failpoint"
)

// Call is the wrapper of an outbound HTTP call: http.before fires before the call runs and
// http.after fires after it returned.
var Call = failpoint.NewWrapper("http", "an outbound HTTP call")

// Result is the argument supplied to callbacks on the after key. Its request is the *http.Request.
type Result = failpoint.Result[*http.Response]

type Wrapper struct {
	registry *failpoint.Registry
	scope    func(*http.Request) failpoint.Scope
}

func NewWrapper(registry *failpoint.Registry, scope func(*http.Request) failpoint.Scope) Wrapper {
	return Wrapper{registry: registry, scope: scope}
}

func (w Wrapper) Wrap(inner func(*http.Request) (*http.Response, error)) func(*http.Request) (*http.Response, error) {
	if w.registry == nil {
		return inner
	}
	return func(req *http.Request) (*http.Response, error) {
		if !w.registry.Configured() {
			w.registry.Reached(Call)
			return inner(req)
		}
		ctx := req.Context()
		// Routing can rewrite the request. Both keys match the original scope.
		var scope failpoint.Scope
		if w.scope != nil {
			scope = w.scope(req)
		}
		var original *http.Response
		resp, err := Call.Wrap(ctx, w.registry, req, func() (*http.Response, error) {
			var callErr error
			original, callErr = inner(req)
			return original, callErr
		}, scope...)
		if resp != original && original != nil && original.Body != nil {
			// A fault after the call replaced the response, so the original is never read.
			if closeErr := original.Body.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
		return resp, err
	}
}
