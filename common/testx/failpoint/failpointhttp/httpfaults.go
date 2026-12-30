// Package failpointhttp injects faults into HTTP client calls.
package failpointhttp

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"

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

// NewWrapper creates a wrapper for HTTP client calls. failpoint.FromCtx acts like a nil registry.
// Wrappers need a concrete registry, and failpointlint reports FromCtx.
func NewWrapper(registry *failpoint.Registry, scope func(*http.Request) failpoint.Scope) Wrapper {
	if registry == failpoint.FromCtx {
		return Wrapper{}
	}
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
		var originalBody io.ReadCloser
		called := false
		defer func() {
			if !called {
				// The call never ran, and a RoundTripper closes the request body even when it fails.
				err = closeBody(req.Body, err)
				return
			}
			if originalBody == nil || (resp != nil && sameBody(resp.Body, originalBody)) {
				return
			}
			// A fault after the call discarded the response, or a callback replaced its body. Nothing
			// else reads the original body.
			err = closeBody(originalBody, err)
		}()
		return Call.Wrap(ctx, w.registry, req, func() (*http.Response, error) {
			called = true
			response, callErr := inner(req)
			if response != nil {
				if response.Body != nil && !reflect.ValueOf(response.Body).Comparable() {
					response.Body = &bodyTracker{response.Body}
				}
				originalBody = response.Body
			}
			return response, callErr
		}, scope...)
	}
}

// bodyTracker gives a noncomparable body a stable identity across after callbacks.
type bodyTracker struct{ io.ReadCloser }

// closeBody closes body, if there is one, and joins a failure to err.
func closeBody(body io.Closer, err error) error {
	if body == nil {
		return err
	}
	if closeErr := body.Close(); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return err
}

// sameBody reports whether a and b are the same body. Bodies that cannot be compared are never the same.
func sameBody(a, b io.ReadCloser) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return reflect.ValueOf(a).Comparable() && reflect.ValueOf(b).Comparable() && a == b
}
