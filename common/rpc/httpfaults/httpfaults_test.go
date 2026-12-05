package httpfaults_test

import (
	"errors"
	"net/http"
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

func (s *wrapSuite) request(path string) *http.Request {
	s.T().Helper()
	req, err := http.NewRequest(http.MethodPost, "http://example.com"+path, nil)
	s.NoError(err)
	return req
}

func (s *wrapSuite) TestRuleScopedByNamespaceAndMethod() {
	for _, key := range []failpoint.FaultKey{httpfaults.Request, httpfaults.Response} {
		s.Run(key.Name(), func(s *wrapSuite) {
			registry := failpoint.NewRegistry()
			injectedErr := errors.New("injected")
			s.NoError(registry.SetRules(failpoint.RuleSet{Rules: []failpoint.Rule{{
				Key:                   failpoint.KeyPattern(key.Name()),
				ActivationProbability: 1,
				Scope:                 failpointscope.NamespaceID.Matches("target").And(failpointscope.RPCMethod.Matches("POST /a%2Fb/c")),
				Errors:                []failpoint.ErrorChoice{{Err: injectedErr, Probability: 1}},
			}}}))
			original := &http.Response{StatusCode: http.StatusOK}
			next := func(*http.Request) (*http.Response, error) { return original, nil }
			wrapper := httpfaults.NewWrapper(registry)

			for _, tc := range []struct {
				name, namespace, path string
				want                  error
			}{
				{name: "matching scope", namespace: "target", path: "/a%2Fb/c", want: injectedErr},
				{name: "another namespace", namespace: "other", path: "/a%2Fb/c"},
				{name: "another escaped path", namespace: "target", path: "/a/b%2Fc"},
			} {
				s.Run(tc.name, func(s *wrapSuite) {
					resp, err := wrapper.Wrap(namespace.ID(tc.namespace), next)(s.request(tc.path))
					s.ErrorIs(err, tc.want)
					if tc.want == nil {
						s.Same(original, resp)
					}
				})
			}
		})
	}
}
