package failpointgrpc_test

import (
	"context"
	"errors"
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

func (s *interceptorSuite) TestRequestFaultSkipsHandler() {
	registry := failpoint.NewRegistry()
	intercept := failpointgrpc.UnaryServerInterceptor(registry, nil)
	injectedErr := errors.New("injected")
	req := new("request")
	failpointtest.Inject(s.T(), registry, failpointgrpc.Request).CallWith(func(arg *string) error {
		s.Same(req, arg)
		return injectedErr
	})

	resp, err := intercept(s.Context(), req, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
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
	failpointtest.Inject(s.T(), registry, failpointgrpc.Response).CallWith(func(result failpointgrpc.Result) error {
		s.Equal(failpointgrpc.Result{Request: "request", Response: "response", Err: handlerErr}, result)
		return injectedErr
	})

	resp, err := intercept(s.Context(), "request", &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) { return "response", handlerErr })
	s.ErrorIs(err, injectedErr)
	s.Nil(resp)
}

func (s *interceptorSuite) TestNoFailpointPreservesResult() {
	intercept := failpointgrpc.UnaryServerInterceptor(failpoint.NewRegistry(), nil)
	handlerErr := errors.New("handler")
	resp, err := intercept(s.Context(), "request", &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) { return "response", handlerErr })
	s.Equal("response", resp)
	s.Same(handlerErr, err)
}

func (s *interceptorSuite) TestDeadlineInterruptsFault() {
	for _, key := range []failpoint.FaultKey{failpointgrpc.Request, failpointgrpc.Response} {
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
	failpointtest.Inject(s.T(), registry, failpointgrpc.Request, scoped).Return(nil)
	failpointtest.Inject(s.T(), registry, failpointgrpc.Response, scoped).Return(nil)

	calls := 0
	intercept := failpointgrpc.UnaryServerInterceptor(registry, func(fullMethod string, request any) failpoint.Scope {
		s.Equal(method, fullMethod)
		s.Same(req, request)
		calls++
		return failpoint.Scope{tenant.Is("target")}
	})

	_, err := intercept(s.Context(), req, &grpc.UnaryServerInfo{FullMethod: method},
		func(context.Context, any) (any, error) { return nil, nil })
	s.NoError(err)
	s.Equal(1, calls)
}
