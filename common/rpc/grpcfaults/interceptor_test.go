package grpcfaults_test

import (
	"context"
	"testing"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
)

type interceptorSuite struct {
	parallelsuite.Suite[*interceptorSuite]
}

func TestInterceptorSuite(t *testing.T) {
	parallelsuite.Run(t, &interceptorSuite{})
}

func (s *interceptorSuite) TestRuleScopedByNamespaceIDAndMethod() {
	for _, key := range []failpoint.FaultKey{grpcfaults.Request, grpcfaults.Response} {
		s.Run(key.Name(), func(s *interceptorSuite) {
			registry := failpoint.NewRegistry()
			catalog := faultinjection.RuleErrors()
			spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
				Key:                   key.Name(),
				ActivationProbability: new(1.0),
				Scope:                 map[string]string{failpointscope.NamespaceIDName: "target-id", failpointscope.RPCMethodName: "/test.Service/Start"},
				Errors:                map[string]*float64{"Unavailable": new(1.0)},
			}}}
			rules, err := spec.Resolve(failpointscope.RuleDimensions, 0, catalog)
			s.NoError(err)
			s.NoError(registry.SetRules(rules))

			start := &workflowservice.StartWorkflowExecutionRequest{Namespace: "target"}
			startWithID := struct {
				*workflowservice.StartWorkflowExecutionRequest
				*matchingservice.AddWorkflowTaskRequest
			}{start, &matchingservice.AddWorkflowTaskRequest{NamespaceId: "target-id"}}
			for _, tc := range []struct {
				name, method string
				req          any
				noResolver   bool
				lookupName   namespace.Name
				want         error
			}{
				{name: "matching namespace name resolves to ID", method: "/test.Service/Start", req: start, lookupName: "target", want: catalog["Unavailable"]},
				{name: "another namespace", method: "/test.Service/Start", req: &matchingservice.AddWorkflowTaskRequest{NamespaceId: "other-id"}},
				{name: "another method", method: "/test.Service/Stop", req: startWithID},
				{name: "namespace ID bypasses resolver", method: "/test.Service/Start", req: startWithID, want: catalog["Unavailable"]},
				{
					name: "namespace name without resolver", method: "/test.Service/Start", noResolver: true,
					req: &workflowservice.StartWorkflowExecutionRequest{Namespace: "target-id"},
				},
			} {
				s.Run(tc.name, func(s *interceptorSuite) {
					var resolveNamespaceID func(namespace.Name) namespace.ID
					if !tc.noResolver {
						resolveNamespaceID = func(name namespace.Name) namespace.ID {
							s.NotEmpty(tc.lookupName, "unexpected namespace lookup")
							s.Equal(tc.lookupName, name)
							return namespace.ID(name + "-id")
						}
					}
					intercept := grpcfaults.UnaryServerInterceptor(registry, resolveNamespaceID)
					resp, err := intercept(s.Context(), tc.req, &grpc.UnaryServerInfo{FullMethod: tc.method},
						func(context.Context, any) (any, error) { return "response", nil })
					s.ErrorIs(err, tc.want)
					if tc.want == nil {
						s.Equal("response", resp)
					}
				})
			}
		})
	}
}
