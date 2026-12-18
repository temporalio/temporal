package failpointservice_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"go.temporal.io/testx/failpoint/failpointservice"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var (
	remoteFault  = failpoint.NewFaultKey("remotetest.fault", "A fault key of the remote tests.")
	remoteTenant = failpoint.NewDimension("tenant")
)

type grpcSuite struct {
	parallelsuite.Suite[*grpcSuite]
}

func TestGRPCSuite(t *testing.T) {
	parallelsuite.Run(t, &grpcSuite{})
}

// start serves a registry on a loopback listener and returns a client of it.
func start(t *testing.T) (*failpoint.Registry, failpointservicev1.FailpointServiceClient, func()) {
	t.Helper()
	registry := failpoint.NewRegistry()
	server := grpc.NewServer()
	closeService := failpointservice.Register(server, registry)
	t.Cleanup(closeService)
	return registry, connect(t, server), closeService
}

func connect(t *testing.T, server *grpc.Server) failpointservicev1.FailpointServiceClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return failpointservicev1.NewFailpointServiceClient(conn)
}

func (s *grpcSuite) TestRegister() {
	registry, client, closeService := start(s.T())
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	request := &failpointservicev1.InjectReturnRequest{
		Target:       &failpointservicev1.Target{Key: remoteFault.Name()},
		ErrorMessage: wrapperspb.String("injected over gRPC"),
		Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
	}
	_, err := client.InjectReturn(ctx, request)
	s.NoError(err)
	s.ErrorContains(remoteFault.Fail(ctx, registry), request.GetErrorMessage().GetValue())
	s.NoError(remoteFault.Fail(ctx, registry), "the injection fires once")

	// Closing the service removes what the client left behind.
	request.Recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS
	_, err = client.InjectReturn(ctx, request)
	s.NoError(err)
	closeService()
	s.NoError(remoteFault.Fail(ctx, registry))
}

func (s *grpcSuite) TestRegisterWithoutRegistry() {
	server := grpc.NewServer()
	failpointservice.Register(server, nil)()
	s.Empty(server.GetServiceInfo())
	s.Nil(failpointservice.New(nil))
}

func (s *grpcSuite) TestRegisterOnSharesControl() {
	registry := failpoint.NewRegistry()
	service := failpointservice.New(registry, failpointservice.WithDimensions(map[string]failpoint.Dimension{"tenant": remoteTenant}))
	s.T().Cleanup(service.Close)
	first, second := grpc.NewServer(), grpc.NewServer()
	service.RegisterOn(first)
	service.RegisterOn(second)
	firstClient, secondClient := connect(s.T(), first), connect(s.T(), second)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	_, err := secondClient.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
		Target:       &failpointservicev1.Target{Key: remoteFault.Name()},
		ErrorMessage: wrapperspb.String("unscoped"),
		Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.NoError(err)
	scoped := &failpointservicev1.Target{Key: remoteFault.Name(), Scope: map[string]string{"tenant": "acme"}}
	request := &failpointservicev1.InjectReturnRequest{
		Target: scoped, ErrorMessage: wrapperspb.String("for acme"),
		Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	}
	_, err = firstClient.InjectReturn(ctx, request)
	s.NoError(err)
	s.EqualError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")), "for acme")

	request.Target = &failpointservicev1.Target{Key: remoteFault.Name(), Scope: map[string]string{"unknown": "a"}}
	_, err = firstClient.InjectReturn(ctx, request)
	s.Equal(codes.InvalidArgument, status.Code(err))

	first.Stop()
	s.EqualError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")), "for acme")
	_, err = secondClient.DisableFailpoint(ctx, &failpointservicev1.DisableFailpointRequest{Target: scoped})
	s.NoError(err)
	s.EqualError(remoteFault.Fail(ctx, registry, remoteTenant.Is("acme")), "unscoped")
}

func (s *grpcSuite) TestCleanupIsReachableThroughTheFaultInterceptor() {
	registry := failpoint.NewRegistry()
	server := grpc.NewServer(grpc.UnaryInterceptor(failpointgrpc.UnaryServerInterceptor(registry, nil)))
	s.T().Cleanup(failpointservice.Register(server, registry))
	client := connect(s.T(), server)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	// A fault on every unary call would fail the calls of the control service too, and the test could not clear it.
	_, err := client.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
		Target:       &failpointservicev1.Target{Key: failpointgrpc.UnaryCall.Before().Name()},
		ErrorMessage: wrapperspb.String("every call fails"),
		Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.NoError(err)
	_, err = client.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{})
	s.NoError(err)
	_, err = client.DisableAllFailpoints(ctx, &failpointservicev1.DisableAllFailpointsRequest{})
	s.NoError(err)
	s.False(registry.Configured())
}

func (s *grpcSuite) TestProcessOwnedMapsToFailedPrecondition() {
	registry, client, _ := start(s.T())
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	local := failpoint.New(remoteFault)
	local.Return(errors.New("local"))
	registry.Set(local, failpoint.AnyScope)
	_, err := client.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
		Target:       &failpointservicev1.Target{Key: remoteFault.Name()},
		ErrorMessage: wrapperspb.String("remote"),
		Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.Equal(codes.FailedPrecondition, status.Code(err))
}
