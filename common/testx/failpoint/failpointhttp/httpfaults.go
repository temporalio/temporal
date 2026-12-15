// Package failpointhttp injects faults into HTTP client calls.
package failpointhttp

import (
	"errors"
	"fmt"
	"net/http"

	"go.temporal.io/testx/failpoint"
)

// Call is the wrapper of an outbound HTTP call: http.call.before fires before the call runs and
// http.call.after fires after it returned.
var Call = failpoint.NewWrapper("http.call", "an outbound HTTP call")

// Caller makes an outbound HTTP call. It is an alias, so the named function types of the callers
// are assignable to it.
type Caller = func(*http.Request) (*http.Response, error)

// SetStatus sets the status code of resp and the status text that net/http gives that code.
func SetStatus(resp *http.Response, code int) {
	resp.StatusCode = code
	resp.Status = fmt.Sprintf("%d %s", code, http.StatusText(code))
}

// Result is the argument supplied to callbacks on the after key. Its request is the *http.Request.
type Result = failpoint.Result[*http.Response]

type Wrapper struct {
	registry *failpoint.Registry
	scope    func(*http.Request) failpoint.Scope
}

func NewWrapper(registry *failpoint.Registry, scope func(*http.Request) failpoint.Scope) Wrapper {
	return Wrapper{registry: registry, scope: scope}
}

// Wrap applies faults before and after inner. A wrapper without a registry returns inner as is.
func (w Wrapper) Wrap(inner Caller) Caller {
	if w.registry == nil {
		return inner
	}
	return func(req *http.Request) (resp *http.Response, err error) {
		if !w.registry.Configured() {
			return inner(req)
		}
		ctx := req.Context()
		// Routing can rewrite the request. Both keys match the original scope.
		var scope failpoint.Scope
		if w.scope != nil {
			scope = w.scope(req)
		}
		var original *http.Response
		defer func() {
			if original == nil || original.Body == nil || original == resp {
				return
			}
			// A fault after the call discarded the response, so the original is never read.
			if closeErr := original.Body.Close(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}()
		return Call.Wrap(ctx, w.registry, req, func() (*http.Response, error) {
			var callErr error
			original, callErr = inner(req)
			return original, callErr
		}, scope...)
	}
}
