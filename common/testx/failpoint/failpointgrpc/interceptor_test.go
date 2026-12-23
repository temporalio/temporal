package failpointgrpc_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
)

type interceptorSuite struct {
	parallelsuite.Suite[*interceptorSuite]
}

func TestInterceptorSuite(t *testing.T) {
	parallelsuite.Run(t, &interceptorSuite{})
}

func (s *interceptorSuite) TestNilRegistry() {
	s.Nil(failpointgrpc.UnaryServerInterceptor(nil, nil))
}

func (s *interceptorSuite) TestFromCtxReturnsNilInterceptor() {
	marker := failpoint.FromCtx
	s.Nil(failpointgrpc.UnaryServerInterceptor(marker, nil))
}

func (s *interceptorSuite) TestAttachRegistryUnary() {
	first, next := failpoint.NewRegistry(), failpoint.NewRegistry()
	handlerErr := errors.New("handler")
	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
		want     []*failpoint.Registry
	}{
		{"append registry", next, []*failpoint.Registry{first, next}},
		{"nil registry", nil, []*failpoint.Registry{first}},
	} {
		s.Run(tc.name, func(s *interceptorSuite) {
			ctx := failpoint.WithRegistry(s.Context(), first)
			resp, err := failpointgrpc.AttachRegistryUnary(tc.registry)(ctx, "request", nil,
				func(ctx context.Context, req any) (any, error) {
					s.True(slices.Equal(tc.want, failpoint.Registries(ctx)))
					s.Equal("request", req)
					return "response", handlerErr
				})
			s.Equal("response", resp)
			s.ErrorIs(err, handlerErr)
		})
	}
}

func (s *interceptorSuite) TestRequestFaultSkipsHandler() {
	registry := failpoint.NewRegistry()
	intercept := failpointgrpc.UnaryServerInterceptor(registry, nil)
	injectedErr := errors.New("injected")
	req := new("request")
	requestCtx := s.Context()
	failpointtest.Inject(s.T(), registry, failpointgrpc.UnaryCall.Before()).CallWith(func(ctx context.Context, arg *string) error {
		s.Same(requestCtx, ctx)
		s.Same(req, arg)
		return injectedErr
	})

	resp, err := intercept(requestCtx, req, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) {
			s.FailNow("the handler ran")
			return nil, nil
		})
	s.ErrorIs(err, injectedErr)
	s.Nil(resp)
}

func (s *interceptorSuite) TestResponseFaultReplacesHandlerResult() {
	registry := failpoint.NewRegistry()
	intercept := failpointgrpc.UnaryServerInterceptor(registry, nil)
	handlerErr := errors.New("handler")
	injectedErr := errors.New("injected")
	requestCtx := s.Context()
	failpointtest.Inject(s.T(), registry, failpointgrpc.UnaryCall.After()).CallWith(func(ctx context.Context, result failpointgrpc.Result) error {
		s.Same(requestCtx, ctx)
		s.Equal(failpointgrpc.Result{Request: "request", Response: "response", Err: handlerErr}, result)
		return injectedErr
	})

	resp, err := intercept(requestCtx, "request", &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) { return "response", handlerErr })
	s.ErrorIs(err, injectedErr)
	s.Nil(resp)
}

func (s *interceptorSuite) TestUnconfiguredRegistrySkipsScopeAndPreservesResult() {
	intercept := failpointgrpc.UnaryServerInterceptor(failpoint.NewRegistry(), func(string, any) failpoint.Scope {
		s.FailNow("scope computed for an unconfigured registry")
		return nil
	})
	handlerErr := errors.New("handler")
	resp, err := intercept(s.Context(), "request", &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) { return "response", handlerErr })
	s.Equal("response", resp)
	s.Same(handlerErr, err)
}

func (s *interceptorSuite) TestDeadlineInterruptsFault() {
	for _, key := range []failpoint.FaultKey{failpointgrpc.UnaryCall.Before(), failpointgrpc.UnaryCall.After()} {
		s.Run(key.Name(), func(s *interceptorSuite) {
			s.Synctest(func(s *interceptorSuite) {
				registry := failpoint.NewRegistry()
				failpointtest.Inject(s.T(), registry, key).Pause(time.Minute)
				ctx, cancel := context.WithTimeout(s.Context(), time.Second)
				defer cancel()

				intercept := failpointgrpc.UnaryServerInterceptor(registry, nil)
				resp, err := intercept(ctx, "request", &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
					func(context.Context, any) (any, error) { return "response", nil })
				s.ErrorIs(err, context.DeadlineExceeded)
				s.Nil(resp)
			})
		})
	}
}

func (s *interceptorSuite) TestScopeUsedForBothStages() {
	registry := failpoint.NewRegistry()
	method := "/test.Service/Start"
	req := new("request")
	tenant := failpoint.NewDimension("tenant")
	scoped := failpointtest.Scoped(tenant.Matches("target"))
	failpointtest.Inject(s.T(), registry, failpointgrpc.UnaryCall.Before(), scoped).Return(nil)
	failpointtest.Inject(s.T(), registry, failpointgrpc.UnaryCall.After(), scoped).Return(nil)

	calls := 0
	intercept := failpointgrpc.UnaryServerInterceptor(registry, func(fullMethod string, request any) failpoint.Scope {
		s.Equal(method, fullMethod)
		s.Same(req, request)
		calls++
		return failpoint.Scope{tenant.Is("target")}
	})

	_, err := intercept(s.Context(), req, &grpc.UnaryServerInfo{FullMethod: method},
		func(ctx context.Context, _ any) (any, error) {
			s.Equal(failpoint.Scope{tenant.Is("target")}, failpoint.ScopeFrom(ctx))
			s.Empty(failpoint.Registries(ctx))
			return nil, nil
		})
	s.NoError(err)
	s.Equal(1, calls)
}
