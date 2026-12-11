package proxy

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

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

func TestNewAdminServiceProxyServer_RequiresClient(t *testing.T) {
	_, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{})
	require.Error(t, err)
}

func TestAdminServiceProxy_ForwardsUnaryAndHeaders(t *testing.T) {
	for _, disable := range []bool{false, true} {
		backend := &proxyBackend{}
		proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
			Client:                  dialFakeAdmin(t, backend, nil, nil),
			DisableHeaderForwarding: disable,
		})
		require.NoError(t, err)
		client := dialFakeAdmin(t, proxied, nil, nil)

		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-test", "1")
		resp, err := client.DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
		require.NoError(t, err)
		require.Equal(t, "backend", resp.GetClusterName())

		backend.mu.Lock()
		got := backend.headers.Get("x-test")
		backend.mu.Unlock()
		if disable {
			require.Empty(t, got, "header forwarding is disabled")
		} else {
			require.Equal(t, []string{"1"}, got)
		}
	}
}

func TestAdminServiceProxy_ForwardsBidiStream(t *testing.T) {
	backend := &proxyBackend{streamDone: make(chan struct{})}
	proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
		Client: dialFakeAdmin(t, backend, nil, nil),
	})
	require.NoError(t, err)
	client := dialFakeAdmin(t, proxied, nil, nil)

	ctx := t.Context()
	s, err := client.StreamWorkflowReplicationMessages(ctx)
	require.NoError(t, err)
	for i := int64(1); i <= 3; i++ {
		require.NoError(t, s.Send(watermarkRequest(i)))
		resp, err := s.Recv()
		require.NoError(t, err)
		require.Equal(t, i, resp.GetMessages().GetExclusiveHighWatermark())
	}

	// Closing the send side ends the backend stream, which ends the RPC cleanly.
	require.NoError(t, s.CloseSend())
	_, err = s.Recv()
	require.Equal(t, io.EOF, err)
	select {
	case <-backend.streamDone:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "backend stream did not finish")
	}
}

func TestAdminServiceProxy_BidiBackendError(t *testing.T) {
	backend := &proxyBackend{
		failAfter: 2,
		streamErr: status.Error(codes.FailedPrecondition, "backend says no"),
	}
	proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
		Client: dialFakeAdmin(t, backend, nil, nil),
	})
	require.NoError(t, err)
	client := dialFakeAdmin(t, proxied, nil, nil)

	ctx := t.Context()
	s, err := client.StreamWorkflowReplicationMessages(ctx)
	require.NoError(t, err)
	for i := int64(1); i <= 3; i++ {
		require.NoError(t, s.Send(watermarkRequest(i)))
	}

	var recvErr error
	for range 3 {
		if _, recvErr = s.Recv(); recvErr != nil {
			break
		}
	}
	require.Equal(t, codes.FailedPrecondition, status.Code(recvErr))
	require.Contains(t, recvErr.Error(), "backend says no")
}

func TestAdminServiceProxy_WithVisitorInterceptor(t *testing.T) {
	// The backend's replies pass through the proxy's client connection, whose stream
	// interceptor rewrites their payloads.
	srv := &fakeAdminServer{
		streamed: []*adminservice.StreamWorkflowReplicationMessagesResponse{
			replicationMessages(&replicationspb.ReplicationTask{
				Attributes: &replicationspb.ReplicationTask_HistoryTaskAttributes{
					HistoryTaskAttributes: &replicationspb.HistoryTaskAttributes{
						Events: encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "enc:in")),
					},
				},
			}),
		},
	}
	stream, err := NewVisitorStreamInterceptor(VisitorInterceptorOptions{
		Inbound: &VisitOptions{Payloads: stripPayloads("enc:"), Opaque: noopOpaque},
	})
	require.NoError(t, err)
	proxied, err := NewAdminServiceProxyServer(AdminServiceProxyOptions{
		Client: dialFakeAdmin(t, srv, nil, stream),
	})
	require.NoError(t, err)
	client := dialFakeAdmin(t, proxied, nil, nil)

	ctx := t.Context()
	s, err := client.StreamWorkflowReplicationMessages(ctx)
	require.NoError(t, err)
	require.NoError(t, s.Send(&adminservice.StreamWorkflowReplicationMessagesRequest{}))

	resp, err := s.Recv()
	require.NoError(t, err)
	tasks := resp.GetMessages().GetReplicationTasks()
	require.Len(t, tasks, 1)
	events := decodeEvents(t, tasks[0].GetHistoryTaskAttributes().GetEvents())
	require.Equal(t, "in", inputOf(events[0]))
}
