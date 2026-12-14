package proxy

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type serviceSuite struct {
	parallelsuite.Suite[*serviceSuite]
}

func TestServiceSuite(t *testing.T) {
	parallelsuite.Run(t, &serviceSuite{})
}

// proxyBackend is the AdminService behind the proxy under test.
type proxyBackend struct {
	adminservice.UnimplementedAdminServiceServer

	mu sync.Mutex
	// headers are the incoming metadata of the last DescribeCluster.
	headers metadata.MD
	// failAfter, if positive, makes a replication stream fail with streamErr once it has
	// received more than this many messages.
	failAfter int
	streamErr error
	// streamDone, if set, is closed when a replication stream handler returns.
	streamDone chan struct{}
}

func (b *proxyBackend) DescribeCluster(
	ctx context.Context,
	_ *adminservice.DescribeClusterRequest,
) (*adminservice.DescribeClusterResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	b.mu.Lock()
	b.headers = md
	b.mu.Unlock()
	return &adminservice.DescribeClusterResponse{ClusterName: "backend"}, nil
}

// StreamWorkflowReplicationMessages answers each request with a message whose high watermark is
// the request's low watermark.
func (b *proxyBackend) StreamWorkflowReplicationMessages(
	stream adminservice.AdminService_StreamWorkflowReplicationMessagesServer,
) error {
	if b.streamDone != nil {
		defer close(b.streamDone)
	}
	for n := 1; ; n++ {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if b.failAfter > 0 && n > b.failAfter {
			return b.streamErr
		}
		resp := replicationMessages()
		resp.GetMessages().ExclusiveHighWatermark = req.GetSyncReplicationState().GetInclusiveLowWatermark()
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func watermarkRequest(n int64) *adminservice.StreamWorkflowReplicationMessagesRequest {
	return &adminservice.StreamWorkflowReplicationMessagesRequest{
		Attributes: &adminservice.StreamWorkflowReplicationMessagesRequest_SyncReplicationState{
			SyncReplicationState: &replicationspb.SyncReplicationState{InclusiveLowWatermark: n},
		},
	}
}

func (s *serviceSuite) TestNewAdminServiceProxyServer_RequiresClient() {
	_, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{})
	s.Error(err)
}

func (s *serviceSuite) TestAdminServiceProxy_ForwardsUnaryAndHeaders() {
	for _, disable := range []bool{false, true} {
		backend := &proxyBackend{}
		proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
			Client:                  dialFakeAdmin(s.T(), backend, nil, nil),
			DisableHeaderForwarding: disable,
		})
		s.NoError(err)
		client := dialFakeAdmin(s.T(), proxied, nil, nil)

		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-test", "1")
		resp, err := client.DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
		s.NoError(err)
		s.Equal("backend", resp.GetClusterName())

		backend.mu.Lock()
		got := backend.headers.Get("x-test")
		backend.mu.Unlock()
		if disable {
			s.Empty(got, "header forwarding is disabled")
		} else {
			s.Equal([]string{"1"}, got)
		}
	}
}

func (s *serviceSuite) TestAdminServiceProxy_ForwardsBidiStream() {
	backend := &proxyBackend{streamDone: make(chan struct{})}
	proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
		Client: dialFakeAdmin(s.T(), backend, nil, nil),
	})
	s.NoError(err)
	client := dialFakeAdmin(s.T(), proxied, nil, nil)

	ctx := s.Context()
	replStream, err := client.StreamWorkflowReplicationMessages(ctx)
	s.NoError(err)
	for i := int64(1); i <= 3; i++ {
		s.NoError(replStream.Send(watermarkRequest(i)))
		resp, err := replStream.Recv()
		s.NoError(err)
		s.Equal(i, resp.GetMessages().GetExclusiveHighWatermark())
	}

	// Closing the send side ends the backend stream, which ends the RPC cleanly.
	s.NoError(replStream.CloseSend())
	_, err = replStream.Recv()
	s.Equal(io.EOF, err)
	select {
	case <-backend.streamDone:
	case <-time.After(5 * time.Second):
		s.FailNow("backend stream did not finish")
	}
}

func (s *serviceSuite) TestAdminServiceProxy_BidiBackendError() {
	backend := &proxyBackend{
		failAfter: 2,
		streamErr: status.Error(codes.FailedPrecondition, "backend says no"),
	}
	proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
		Client: dialFakeAdmin(s.T(), backend, nil, nil),
	})
	s.NoError(err)
	client := dialFakeAdmin(s.T(), proxied, nil, nil)

	ctx := s.Context()
	replStream, err := client.StreamWorkflowReplicationMessages(ctx)
	s.NoError(err)
	for i := int64(1); i <= 3; i++ {
		s.NoError(replStream.Send(watermarkRequest(i)))
	}

	var recvErr error
	for range 3 {
		if _, recvErr = replStream.Recv(); recvErr != nil {
			break
		}
	}
	s.Equal(codes.FailedPrecondition, status.Code(recvErr))
	s.Contains(recvErr.Error(), "backend says no")
}

func (s *serviceSuite) TestAdminServiceProxy_WithVisitorInterceptor() {
	// The backend's replies pass through the proxy's client connection, whose stream
	// interceptor rewrites their payloads.
	srv := &fakeAdminServer{
		streamed: []*adminservice.StreamWorkflowReplicationMessagesResponse{
			replicationMessages(&replicationspb.ReplicationTask{
				Attributes: &replicationspb.ReplicationTask_HistoryTaskAttributes{
					HistoryTaskAttributes: &replicationspb.HistoryTaskAttributes{
						Events: encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "enc:in")),
					},
				},
			}),
		},
	}
	stream, err := NewVisitorStreamInterceptor(VisitorInterceptorOptions{
		Inbound: &VisitOptions{Payloads: stripPayloads("enc:"), Opaque: noopOpaque},
	})
	s.NoError(err)
	proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
		Client: dialFakeAdmin(s.T(), srv, nil, stream),
	})
	s.NoError(err)
	client := dialFakeAdmin(s.T(), proxied, nil, nil)

	ctx := s.Context()
	replStream, err := client.StreamWorkflowReplicationMessages(ctx)
	s.NoError(err)
	s.NoError(replStream.Send(&adminservice.StreamWorkflowReplicationMessagesRequest{}))

	resp, err := replStream.Recv()
	s.NoError(err)
	tasks := resp.GetMessages().GetReplicationTasks()
	s.Len(tasks, 1)
	events := decodeEvents(s.T(), tasks[0].GetHistoryTaskAttributes().GetEvents())
	s.Equal("in", inputOf(events[0]))
}
