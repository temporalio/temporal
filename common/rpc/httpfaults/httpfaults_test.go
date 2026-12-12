package httpfaults_test

import (
	"errors"
	"net/http"
	"strconv"
	"testing"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/httpfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type wrapSuite struct {
	parallelsuite.Suite[*wrapSuite]
}

func TestWrapSuite(t *testing.T) {
	parallelsuite.Run(t, &wrapSuite{})
}

func (s *wrapSuite) request(method, path string) *http.Request {
	s.T().Helper()
	req, err := http.NewRequestWithContext(s.Context(), method, "http://example.com"+path, nil)
	s.NoError(err)
	return req
}

func (s *wrapSuite) TestBroadRuleSamplesAcrossPaths() {
	injectedErr := errors.New("injected")
	rules := failpoint.RuleSet{Seed: 42, Rules: []failpoint.Rule{{
		Key:                   "http.call.before",
		Scope:                 failpointscope.NamespaceID.Matches("target"),
		ActivationProbability: 1,
		FireProbability:       0.5,
		Faults:                []failpoint.Fault{{Errors: []error{injectedErr}}},
	}}}
	wrap := func() func(*http.Request) (*http.Response, error) {
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(rules))
		return httpfaults.NewWrapper(registry).Wrap("target", func(*http.Request) (*http.Response, error) {
			return nil, nil
		})
	}

	samePath, distinctPaths := wrap(), wrap()
	var want, got []error
	for i := range 16 {
		_, err := samePath(s.request(http.MethodPost, "/callback"))
		want = append(want, err)
		_, err = distinctPaths(s.request(http.MethodPost, "/callback/"+strconv.Itoa(i)))
		got = append(got, err)
	}
	s.Contains(want, nil)
	s.Contains(want, injectedErr)
	s.Equal(want, got)
}

func (s *wrapSuite) TestRuleScopedByNamespaceAndMethod() {
	for _, key := range []failpoint.FaultKey{httpfaults.Call.Before(), httpfaults.Call.After()} {
		s.Run(key.Name(), func(s *wrapSuite) {
			registry := failpoint.NewRegistry()
			injectedErr := errors.New("injected")
			s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
				Key:                   failpoint.KeyPattern(key.Name()),
				ActivationProbability: 1,
				Scope:                 failpointscope.NamespaceID.Matches("target").And(failpointscope.Endpoint.Matches("POST /a%2Fb/c")),
				FireProbability:       1,
				Faults:                []failpoint.Fault{{Errors: []error{injectedErr}}},
			}}}))
			original := &http.Response{StatusCode: http.StatusOK}
			next := func(*http.Request) (*http.Response, error) { return original, nil }
			wrapper := httpfaults.NewWrapper(registry)

			for _, tc := range []struct {
				name, namespace, method, path string
				want                          error
			}{
				{name: "matching scope", namespace: "target", method: http.MethodPost, path: "/a%2Fb/c", want: injectedErr},
				{name: "another namespace", namespace: "other", method: http.MethodPost, path: "/a%2Fb/c"},
				{name: "another escaped path", namespace: "target", method: http.MethodPost, path: "/a/b%2Fc"},
				{name: "another method", namespace: "target", method: http.MethodGet, path: "/a%2Fb/c"},
			} {
				s.Run(tc.name, func(s *wrapSuite) {
					resp, err := wrapper.Wrap(namespace.ID(tc.namespace), next)(s.request(tc.method, tc.path))
					s.ErrorIs(err, tc.want)
					if tc.want == nil {
						s.Same(original, resp)
					}
				})
			}
		})
	}
}
