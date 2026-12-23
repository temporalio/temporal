package failpointhttp_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointhttp"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

type wrapSuite struct {
	parallelsuite.Suite[*wrapSuite]
}

func TestWrapSuite(t *testing.T) {
	parallelsuite.Run(t, &wrapSuite{})
}

func (s *wrapSuite) request() *http.Request {
	s.T().Helper()
	req, err := http.NewRequestWithContext(s.Context(), http.MethodPost, "http://example.com/cb1", nil)
	s.NoError(err)
	return req
}

type trackingBody struct {
	io.Reader
	closed   bool
	closeErr error
}

func (b *trackingBody) Close() error {
	b.closed = true
	return b.closeErr
}

type noncomparableBody struct {
	*trackingBody
	_ []byte
}

func (s *wrapSuite) TestFromCtxPassesRequestAndResultThrough() {
	registry := failpoint.NewRegistry()
	fault := failpointtest.Inject(s.T(), registry, failpointhttp.Call.Before(), failpointtest.MayNotFire())
	fault.Return(errors.New("injected"))
	req := s.request()
	req = req.WithContext(failpoint.WithRegistry(req.Context(), registry))
	wantResponse := &http.Response{StatusCode: http.StatusOK}
	wantErr := errors.New("transport error")
	marker := failpoint.FromCtx
	wrapper := failpointhttp.NewWrapper(marker, nil)
	s.Nil(wrapper.Wrap(nil))
	var runs int
	wrapped := wrapper.Wrap(func(got *http.Request) (*http.Response, error) {
		runs++
		s.Same(req, got)
		return wantResponse, wantErr
	})

	resp, err := wrapped(req)
	s.Same(wantResponse, resp)
	s.ErrorIs(err, wantErr)
	s.Equal(1, runs)
}

func (s *wrapSuite) TestNilRegistryPassesRequestAndResultThrough() {
	req := s.request()
	wantResponse := &http.Response{StatusCode: http.StatusOK}
	wantErr := errors.New("transport error")
	wrapped := failpointhttp.NewWrapper(nil, nil).Wrap(func(got *http.Request) (*http.Response, error) {
		s.Same(req, got)
		return wantResponse, wantErr
	})

	response, err := wrapped(req)
	s.Same(wantResponse, response)
	s.ErrorIs(err, wantErr)
}

func (s *wrapSuite) TestRequestFaultSkipsCall() {
	registry := failpoint.NewRegistry()
	wrapped := failpointhttp.NewWrapper(registry, nil).Wrap(func(*http.Request) (*http.Response, error) {
		s.FailNow("the HTTP call ran")
		return nil, nil
	})
	injectedErr := errors.New("injected")
	req := s.request()
	failpointtest.Inject(s.T(), registry, failpointhttp.Call.Before()).CallWith(func(ctx context.Context, arg *http.Request) error {
		s.Same(req.Context(), ctx)
		s.Same(req, arg)
		return injectedErr
	})

	resp, err := wrapped(req)
	s.ErrorIs(err, injectedErr)
	s.Nil(resp)
}

func (s *wrapSuite) TestRequestFaultClosesRequestBody() {
	registry := failpoint.NewRegistry()
	closeErr := errors.New("close")
	injectedErr := errors.New("injected")
	body := &trackingBody{closeErr: closeErr}
	req := s.request()
	req.Body = body
	wrapped := failpointhttp.NewWrapper(registry, nil).Wrap(func(*http.Request) (*http.Response, error) {
		s.FailNow("the HTTP call ran")
		return nil, nil
	})
	failpointtest.Inject(s.T(), registry, failpointhttp.Call.Before()).Return(injectedErr)

	resp, err := wrapped(req)
	s.Nil(resp)
	s.ErrorIs(err, injectedErr)
	s.ErrorIs(err, closeErr)
	s.True(body.closed)
}

func (s *wrapSuite) TestResponseBodyReplacedByCallback() {
	for _, tc := range []struct {
		name string
		// after replaces the body of the response and optionally fails.
		after func(*http.Response) error
	}{
		{name: "replaced body is the callers", after: func(r *http.Response) error { r.Body = http.NoBody; return nil }},
		{name: "replaced body with an error", after: func(r *http.Response) error { r.Body = http.NoBody; return errors.New("injected") }},
		{name: "cleared body with an error", after: func(r *http.Response) error { r.Body = nil; return errors.New("injected") }},
	} {
		s.Run(tc.name, func(s *wrapSuite) {
			registry := failpoint.NewRegistry()
			body := &trackingBody{}
			original := &http.Response{StatusCode: http.StatusOK, Body: body}
			wrapped := failpointhttp.NewWrapper(registry, nil).Wrap(func(*http.Request) (*http.Response, error) {
				return original, nil
			})
			failpointtest.Inject(s.T(), registry, failpointhttp.Call.After()).CallWith(func(_ context.Context, result failpointhttp.Result) error {
				return tc.after(result.Response)
			})

			_, _ = wrapped(s.request())
			s.True(body.closed, "the original body leaked")
		})
	}
}

func (s *wrapSuite) TestNoncomparableResponseBody() {
	for _, tc := range []struct {
		name    string
		replace bool
	}{
		{name: "fault configured for another scope"},
		{name: "callback replaces the body", replace: true},
	} {
		s.Run(tc.name, func(s *wrapSuite) {
			registry := failpoint.NewRegistry()
			body := &trackingBody{Reader: strings.NewReader("response")}
			original := &http.Response{Body: noncomparableBody{trackingBody: body}}
			wrapped := failpointhttp.NewWrapper(registry, nil).Wrap(func(*http.Request) (*http.Response, error) {
				return original, nil
			})
			if tc.replace {
				failpointtest.Inject(s.T(), registry, failpointhttp.Call.After()).CallWith(
					func(_ context.Context, result failpointhttp.Result) error {
						result.Response.Body = http.NoBody
						return nil
					})
			} else {
				path := failpoint.NewDimension("path")
				fault := failpoint.New(failpointhttp.Call.After())
				fault.Return(errors.New("injected"))
				registry.Set(fault, path.Matches("/another"))
			}

			resp, err := wrapped(s.request())
			s.NoError(err)
			s.Equal(tc.replace, body.closed)
			if tc.replace {
				s.Equal(http.NoBody, resp.Body)
			} else {
				contents, err := io.ReadAll(resp.Body)
				s.NoError(err)
				s.Equal("response", string(contents))
				s.NoError(resp.Body.Close())
				s.True(body.closed)
			}
		})
	}
}

func (s *wrapSuite) TestResponseFaultClosesBodyAndReplacesResult() {
	registry := failpoint.NewRegistry()
	injectedErr := errors.New("injected")
	closeErr := errors.New("close")
	callErr := errors.New("call")
	body := &trackingBody{closeErr: closeErr}
	original := &http.Response{StatusCode: http.StatusOK, Body: body}
	req := s.request()
	wrapped := failpointhttp.NewWrapper(registry, nil).Wrap(func(*http.Request) (*http.Response, error) {
		return original, callErr
	})
	failpointtest.Inject(s.T(), registry, failpointhttp.Call.After()).CallWith(func(ctx context.Context, result failpointhttp.Result) error {
		s.Same(req.Context(), ctx)
		s.Equal(failpointhttp.Result{Request: req, Response: original, Err: callErr}, result)
		return injectedErr
	})

	resp, err := wrapped(req)
	s.Nil(resp)
	s.ErrorIs(err, injectedErr)
	s.ErrorIs(err, closeErr)
	s.True(body.closed)
}

func (s *wrapSuite) TestResponseBodyOwnership() {
	for _, tc := range []struct {
		name       string
		panicAfter bool
	}{
		{name: "returned response"},
		{name: "after panic", panicAfter: true},
	} {
		s.Run(tc.name, func(s *wrapSuite) {
			registry := failpoint.NewRegistry()
			after := failpointtest.Inject(s.T(), registry, failpointhttp.Call.After())
			body := &trackingBody{}
			original := &http.Response{Body: body}
			wrapped := failpointhttp.NewWrapper(registry, nil).Wrap(func(*http.Request) (*http.Response, error) {
				return original, nil
			})
			if tc.panicAfter {
				after.Panic("after")
				s.PanicsWithValue("after", func() { _, _ = wrapped(s.request()) })
				s.True(body.closed)
				return
			}
			after.Return(nil)
			resp, err := wrapped(s.request())
			s.NoError(err)
			s.Same(original, resp)
			s.Same(body, resp.Body)
			s.False(body.closed)
		})
	}
}

func (s *wrapSuite) TestUnconfiguredRegistrySkipsScopeAndPreservesResult() {
	original := &http.Response{StatusCode: http.StatusOK}
	callErr := errors.New("call")
	scope := func(*http.Request) failpoint.Scope {
		s.FailNow("scope computed for an unconfigured registry")
		return nil
	}
	wrapped := failpointhttp.NewWrapper(failpoint.NewRegistry(), scope).Wrap(func(*http.Request) (*http.Response, error) {
		return original, callErr
	})
	resp, err := wrapped(s.request())
	s.Same(callErr, err)
	s.Same(original, resp)
}

func (s *wrapSuite) TestDeadlineInterruptsFault() {
	for _, key := range []failpoint.FaultKey{failpointhttp.Call.Before(), failpointhttp.Call.After()} {
		s.Run(key.Name(), func(s *wrapSuite) {
			s.Synctest(func(s *wrapSuite) {
				registry := failpoint.NewRegistry()
				failpointtest.Inject(s.T(), registry, key).Pause(time.Minute)
				ctx, cancel := context.WithTimeout(s.Context(), time.Second)
				defer cancel()

				wrapped := failpointhttp.NewWrapper(registry, nil).Wrap(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusOK}, nil
				})
				resp, err := wrapped(s.request().WithContext(ctx))
				s.ErrorIs(err, context.DeadlineExceeded)
				s.Nil(resp)
			})
		})
	}
}

func (s *wrapSuite) TestOriginalScopeUsedForBothStages() {
	registry := failpoint.NewRegistry()
	req := s.request()
	path := failpoint.NewDimension("path")
	scoped := failpointtest.Scoped(path.Matches("/cb1"))
	injectedErr := errors.New("injected")
	failpointtest.Inject(s.T(), registry, failpointhttp.Call.Before(), scoped).Return(nil)
	failpointtest.Inject(s.T(), registry, failpointhttp.Call.After(), scoped).Return(injectedErr)

	calls := 0
	scope := func(arg *http.Request) failpoint.Scope {
		s.Same(req, arg)
		calls++
		return failpoint.Scope{path.Is(arg.URL.Path)}
	}

	wrapped := failpointhttp.NewWrapper(registry, scope).Wrap(func(req *http.Request) (*http.Response, error) {
		req.URL.Path = "/routed"
		return nil, nil
	})
	_, err := wrapped(req)
	s.ErrorIs(err, injectedErr)
	s.Equal(1, calls)
}

func (s *wrapSuite) TestSetStatus() {
	resp := &http.Response{}

	failpointhttp.SetStatus(resp, http.StatusServiceUnavailable)

	s.Equal(http.StatusServiceUnavailable, resp.StatusCode)
	s.Equal("503 Service Unavailable", resp.Status)
}
