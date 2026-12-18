package failpointservice_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"go.temporal.io/testx/failpoint/failpointservice"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/protorequire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var (
	remoteFault  = failpoint.NewFaultKey("remotetest.fault", "A fault key of the remote tests.")
	remoteSwitch = failpoint.NewSwitch("remotetest.switch", "A switch key of the remote tests.")
	remoteTenant = failpoint.NewDimension("tenant")
)

type grpcSuite struct {
	parallelsuite.Suite[*grpcSuite]
}

func TestGRPCSuite(t *testing.T) {
	parallelsuite.Run(t, &grpcSuite{})
}

// start serves a registry on an in-memory listener and returns a client of it.
func start(t *testing.T) (*failpoint.Registry, failpointservicev1.FailpointServiceClient, func()) {
	t.Helper()
	registry := failpointtest.NewRegistry(t)
	server := grpc.NewServer()
	closeService := failpointservice.Register(server, registry)
	t.Cleanup(closeService)
	return registry, connect(t, server), closeService
}

func connect(t *testing.T, server *grpc.Server) failpointservicev1.FailpointServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = listener.Close() })
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///failpoints",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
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

func (s *grpcSuite) TestUnblockFailpoint() {
	registry, client, _ := start(s.T())
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()
	target := &failpointservicev1.Target{Key: remoteFault.Name()}
	request := &failpointservicev1.UnblockFailpointRequest{
		Target: target, ErrorMessage: wrapperspb.String("released over gRPC"), RequestId: "release",
	}
	_, err := client.InjectBlock(ctx, &failpointservicev1.InjectBlockRequest{
		Target: target, Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	})
	s.NoError(err)
	_, err = client.UnblockFailpoint(ctx, request)
	s.Equal(codes.FailedPrecondition, status.Code(err))
	s.ErrorIs(failpointservice.ControlError(err), failpointcontrol.ErrNotBlocked)

	held := make(chan error, 1)
	go func() { held <- remoteFault.Fail(ctx, registry) }()
	_, err = client.AwaitBlock(ctx, &failpointservicev1.AwaitBlockRequest{Target: target})
	s.NoError(err)
	_, err = client.UnblockFailpoint(ctx, request)
	s.NoError(err)
	s.EqualError(s.Rcv(held), request.GetErrorMessage().GetValue())

	_, err = client.UnblockFailpoint(ctx, request)
	s.NoError(err)
}

func (s *grpcSuite) TestUnblockFailpointValidation() {
	for _, tc := range []struct {
		name    string
		key     string
		code    codes.Code
		message string
	}{
		{name: "unknown key before both error fields", key: "unknown", code: codes.NotFound, message: "unknown failpoint"},
		{name: "wrong key kind before both error fields", key: remoteSwitch.Name(), code: codes.InvalidArgument, message: "requires a fault key"},
		{name: "both error fields", key: remoteFault.Name(), code: codes.InvalidArgument, message: "error_name and error_message"},
	} {
		s.Run(tc.name, func(s *grpcSuite) {
			_, client, _ := start(s.T())
			_, err := client.UnblockFailpoint(s.Context(), &failpointservicev1.UnblockFailpointRequest{
				Target: &failpointservicev1.Target{Key: tc.key}, ErrorName: wrapperspb.String("some.error"), ErrorMessage: wrapperspb.String(""),
			})
			s.Equal(tc.code, status.Code(err))
			s.ErrorContains(err, tc.message)
		})
	}
}

func (s *grpcSuite) TestRegisterWithoutRegistry() {
	server := grpc.NewServer()
	failpointservice.Register(server, nil)()
	s.Empty(server.GetServiceInfo())
	s.Nil(failpointservice.New(nil).Control())
}

func (s *grpcSuite) TestRegisterOnSharesControl() {
	registry := failpointtest.NewRegistry(s.T())
	service := failpointservice.New(registry, failpointservice.WithDimensions(map[string]failpoint.Dimension{"tenant": remoteTenant}))
	s.T().Cleanup(service.Close)
	first, second := grpc.NewServer(), grpc.NewServer()
	service.RegisterOn(first)
	service.RegisterOn(second)
	firstClient, secondClient := connect(s.T(), first), connect(s.T(), second)
	ctx, cancel := context.WithTimeout(s.Context(), 10*time.Second)
	defer cancel()

	s.NoError(service.Control().Return(ctx, remoteFault.Name(), errors.New("unscoped")))
	scoped := &failpointservicev1.Target{Key: remoteFault.Name(), Scope: map[string]string{"tenant": "acme"}}
	request := &failpointservicev1.InjectReturnRequest{
		Target: scoped, ErrorMessage: wrapperspb.String("for acme"),
		Recurrence: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	}
	_, err := firstClient.InjectReturn(ctx, request)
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
	registry := failpointtest.NewRegistry(s.T())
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

func (s *grpcSuite) TestRequestIDReplayAcrossEntryPoints() {
	for _, first := range []string{"local", "grpc"} {
		s.Run(first+" first", func(s *grpcSuite) {
			registry := failpointtest.NewRegistry(s.T())
			service := failpointservice.New(registry)
			s.T().Cleanup(service.Close)
			server := grpc.NewServer()
			service.RegisterOn(server)
			client := connect(s.T(), server)
			ctx := s.Context()
			key := remoteFault.Name()
			request := &failpointservicev1.InjectReturnRequest{
				Target:       &failpointservicev1.Target{Key: key},
				ErrorMessage: wrapperspb.String("injected"),
				Recurrence:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
				RequestId:    "shared",
			}
			local := func() error {
				return service.Control().Return(ctx, key, errors.New("injected"), failpointcontrol.Once(), failpointcontrol.WithRequestID("shared"))
			}
			remote := func() error {
				_, err := client.InjectReturn(ctx, request)
				return err
			}
			install, retry := local, remote
			if first == "grpc" {
				install, retry = remote, local
			}
			s.NoError(install())
			s.EqualError(remoteFault.Fail(ctx, registry), "injected")
			s.NoError(retry())
			s.NoError(remoteFault.Fail(ctx, registry))
		})
	}
}

func (s *grpcSuite) TestRecurrenceRoundTrip() {
	const (
		always = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS
		once   = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE
		times  = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_TIMES
	)
	for _, tc := range []struct {
		recurrence failpointservicev1.FailpointRecurrence
		remaining  int32
	}{
		{always, 0},
		{once, 1},
		{times, 2},
	} {
		s.Run(tc.recurrence.String(), func(s *grpcSuite) {
			registry, client, _ := start(s.T())
			ctx := s.Context()
			if tc.recurrence == times {
				// TIMES is a listing value for registrations made directly on the registry.
				handle := failpoint.New(remoteFault)
				handle.Return(errors.New("injected"), failpoint.Times(3))
				registry.Set(handle, failpoint.AnyScope)
				s.EqualError(remoteFault.Fail(ctx, registry), "injected")
			} else {
				_, err := client.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
					Target:       &failpointservicev1.Target{Key: remoteFault.Name()},
					ErrorMessage: wrapperspb.String("injected"),
					Recurrence:   tc.recurrence,
				})
				s.NoError(err)
			}
			response, err := client.ListFailpoints(ctx, &failpointservicev1.ListFailpointsRequest{})
			s.NoError(err)
			keys := response.GetFailpoints()
			i := slices.IndexFunc(keys, func(key *failpointservicev1.FailpointInfo) bool { return key.GetKey() == remoteFault.Name() })
			s.GreaterOrEqual(i, 0)
			registrations := keys[i].GetRegistrations()
			s.Len(registrations, 1)
			protorequire.ProtoEqual(s.T(), &failpointservicev1.Registration{
				Enabled: true, Action: failpointservicev1.FailpointAction_FAILPOINT_ACTION_RETURN,
				Recurrence: tc.recurrence, RemainingFires: tc.remaining,
			}, registrations[0])
		})
	}
}

func (s *grpcSuite) TestApplyRulesAndClear() {
	registry, client, _ := start(s.T())
	ctx := s.Context()
	_, err := client.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{
		RulesJson: `{"rules":[{"key":"remotetest.switch","activationProbability":1,"fireProbability":1}]}`,
	})
	s.NoError(err)
	s.True(remoteSwitch.Trip(ctx, registry))

	_, err = client.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{})
	s.NoError(err)
	s.False(remoteSwitch.Trip(ctx, registry))
}
