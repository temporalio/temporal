package proxy

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	apiproxy "go.temporal.io/api/proxy"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

// fakeAdminServer records what it receives and replies with canned responses.
type fakeAdminServer struct {
	adminservice.UnimplementedAdminServiceServer

	mu sync.Mutex
	// imported holds the history batches of the last ImportWorkflowExecution, which
	// GetWorkflowExecutionRawHistoryV2 echoes back.
	imported []*commonpb.DataBlob
	// mutableState is returned by DescribeMutableState as the database mutable state.
	mutableState *persistencespb.WorkflowMutableState
	// streamed are sent in order on each StreamWorkflowReplicationMessages stream.
	streamed []*adminservice.StreamWorkflowReplicationMessagesResponse
	// streamDone, if set, is closed when a stream's context is done. The stream stays open
	// after sending until then, like a real replication stream.
	streamDone chan struct{}
}

func (s *fakeAdminServer) StreamWorkflowReplicationMessages(
	stream adminservice.AdminService_StreamWorkflowReplicationMessagesServer,
) error {
	for _, m := range s.streamed {
		if err := stream.Send(m); err != nil {
			return err
		}
	}
	if s.streamDone != nil {
		<-stream.Context().Done()
		close(s.streamDone)
	}
	return nil
}

func (s *fakeAdminServer) DescribeMutableState(
	context.Context,
	*adminservice.DescribeMutableStateRequest,
) (*adminservice.DescribeMutableStateResponse, error) {
	return &adminservice.DescribeMutableStateResponse{DatabaseMutableState: s.mutableState}, nil
}

func (s *fakeAdminServer) ImportWorkflowExecution(
	_ context.Context,
	req *adminservice.ImportWorkflowExecutionRequest,
) (*adminservice.ImportWorkflowExecutionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.imported = req.GetHistoryBatches()
	return &adminservice.ImportWorkflowExecutionResponse{}, nil
}

func (s *fakeAdminServer) GetWorkflowExecutionRawHistoryV2(
	context.Context,
	*adminservice.GetWorkflowExecutionRawHistoryV2Request,
) (*adminservice.GetWorkflowExecutionRawHistoryV2Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &adminservice.GetWorkflowExecutionRawHistoryV2Response{HistoryBatches: s.imported}, nil
}

// dialFakeAdmin serves srv over an in-memory listener and returns a client whose connection
// uses the given interceptors.
func dialFakeAdmin(
	t *testing.T,
	srv adminservice.AdminServiceServer,
	unary grpc.UnaryClientInterceptor,
	stream grpc.StreamClientInterceptor,
) adminservice.AdminServiceClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	adminservice.RegisterAdminServiceServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	dialOpts := []grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	if unary != nil {
		dialOpts = append(dialOpts, grpc.WithUnaryInterceptor(unary))
	}
	if stream != nil {
		dialOpts = append(dialOpts, grpc.WithStreamInterceptor(stream))
	}
	conn, err := grpc.NewClient("passthrough:///bufconn", dialOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return adminservice.NewAdminServiceClient(conn)
}

// stripPayloads returns options that remove prefix from every payload.
func stripPayloads(prefix string) *apiproxy.VisitPayloadsOptions {
	return &apiproxy.VisitPayloadsOptions{
		Visitor: func(_ *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			for _, p := range ps {
				p.Data = []byte(strings.TrimPrefix(string(p.GetData()), prefix))
			}
			return ps, nil
		},
	}
}

func TestNewVisitorInterceptor_ValidatesOptions(t *testing.T) {
	invalid := &VisitOptions{Opaque: noopOpaque}
	valid := &VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque}

	for _, tc := range []struct {
		name    string
		opts    VisitorInterceptorOptions
		wantErr bool
	}{
		{"none", VisitorInterceptorOptions{}, false},
		{"valid", VisitorInterceptorOptions{Outbound: valid, Inbound: valid}, false},
		{"invalid outbound", VisitorInterceptorOptions{Outbound: invalid, Inbound: valid}, true},
		{"invalid inbound", VisitorInterceptorOptions{Outbound: valid, Inbound: invalid}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unary, err := NewVisitorInterceptor(tc.opts)
			if tc.wantErr {
				require.ErrorContains(t, err, "Payloads or Failures")
				require.Nil(t, unary)
			} else {
				require.NoError(t, err)
				require.NotNil(t, unary)
			}

			stream, err := NewVisitorStreamInterceptor(tc.opts)
			if tc.wantErr {
				require.ErrorContains(t, err, "Payloads or Failures")
				require.Nil(t, stream)
			} else {
				require.NoError(t, err)
				require.NotNil(t, stream)
			}
		})
	}
}

// The interceptor fails closed on a call that isn't AdminService, as the package doc says.
func TestVisitorInterceptor_HealthCheckFails(t *testing.T) {
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{
		Outbound: &VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque},
	})
	require.NoError(t, err)

	invoked := false
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		invoked = true
		return nil
	}
	err = unary(context.Background(), "/grpc.health.v1.Health/Check",
		&healthpb.HealthCheckRequest{}, &healthpb.HealthCheckResponse{}, nil, invoker)
	require.ErrorContains(t, err, "not an admin service or public API message")
	require.False(t, invoked)
}

// TestVisitorInterceptor_UnaryRoundTrip sends payloads out through ImportWorkflowExecution and
// reads them back through GetWorkflowExecutionRawHistoryV2, since the import response itself
// holds no payloads.
func TestVisitorInterceptor_UnaryRoundTrip(t *testing.T) {
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{
		Outbound: &VisitOptions{Payloads: prefixPayloads("enc:"), Opaque: noopOpaque},
		Inbound:  &VisitOptions{Payloads: stripPayloads("enc:"), Opaque: noopOpaque},
	})
	require.NoError(t, err)
	srv := &fakeAdminServer{}
	client := dialFakeAdmin(t, srv, unary, nil)
	ctx := context.Background()

	_, err = client.ImportWorkflowExecution(ctx, &adminservice.ImportWorkflowExecutionRequest{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in"))},
	})
	require.NoError(t, err)
	srv.mu.Lock()
	imported := srv.imported
	srv.mu.Unlock()
	require.Len(t, imported, 1)
	require.Equal(t, "enc:in", inputOf(decodeEvents(t, imported[0])[0]))

	resp, err := client.GetWorkflowExecutionRawHistoryV2(ctx, &adminservice.GetWorkflowExecutionRawHistoryV2Request{})
	require.NoError(t, err)
	require.Len(t, resp.GetHistoryBatches(), 1)
	require.Equal(t, "in", inputOf(decodeEvents(t, resp.GetHistoryBatches()[0])[0]))
}

func TestVisitorInterceptor_ResponseGetsRequestArchetype(t *testing.T) {
	srv := &fakeAdminServer{
		mutableState: &persistencespb.WorkflowMutableState{
			ChasmNodes: map[string]*persistencespb.ChasmNode{
				// A data node with no root node above it can only be typed by the archetype.
				"RequestData": dataNode(t, &activitypb.ActivityRequestData{Input: payloadsOf("in")}),
			},
		},
	}
	var r recorder
	inbound := r.options()
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{Inbound: &inbound})
	require.NoError(t, err)
	client := dialFakeAdmin(t, srv, unary, nil)

	_, err = client.DescribeMutableState(context.Background(), &adminservice.DescribeMutableStateRequest{
		ArchetypeId: activityArchetypeID,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"in"}, r.payloads)
	require.Empty(t, r.opaque)
}

// namespaceSeen is what a payload visitor read from NamespaceIDFromContext.
type namespaceSeen struct {
	id string
	ok bool
}

// recordNamespaces returns options whose payload visitor appends what it sees to seen.
func recordNamespaces(seen *[]namespaceSeen) *VisitOptions {
	return &VisitOptions{
		Payloads: &apiproxy.VisitPayloadsOptions{
			Visitor: func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
				id, ok := NamespaceIDFromContext(vctx)
				*seen = append(*seen, namespaceSeen{id: id, ok: ok})
				return ps, nil
			},
		},
		Opaque: noopOpaque,
	}
}

func TestVisitorInterceptor_RequestWithoutNamespaceSeedsNone(t *testing.T) {
	srv := &fakeAdminServer{
		mutableState: &persistencespb.WorkflowMutableState{
			ChasmNodes: map[string]*persistencespb.ChasmNode{
				"RequestData": dataNode(t, &activitypb.ActivityRequestData{Input: payloadsOf("in")}),
			},
		},
	}
	var seen []namespaceSeen
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{Inbound: recordNamespaces(&seen)})
	require.NoError(t, err)
	client := dialFakeAdmin(t, srv, unary, nil)

	// DescribeMutableStateRequest has an archetype_id but no namespace_id.
	_, err = client.DescribeMutableState(context.Background(), &adminservice.DescribeMutableStateRequest{
		ArchetypeId: activityArchetypeID,
	})
	require.NoError(t, err)
	require.Equal(t, []namespaceSeen{{id: "", ok: false}}, seen)
}

func TestVisitorInterceptor_RequestNamespaceSeedsResponse(t *testing.T) {
	srv := &fakeAdminServer{
		imported: []*commonpb.DataBlob{encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in"))},
	}
	var seen []namespaceSeen
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{Inbound: recordNamespaces(&seen)})
	require.NoError(t, err)
	client := dialFakeAdmin(t, srv, unary, nil)

	_, err = client.GetWorkflowExecutionRawHistoryV2(context.Background(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId: "ns-1",
	})
	require.NoError(t, err)
	require.Equal(t, []namespaceSeen{{id: "ns-1", ok: true}}, seen)
}

// replicationMessages wraps tasks in a stream response.
func replicationMessages(tasks ...*replicationspb.ReplicationTask) *adminservice.StreamWorkflowReplicationMessagesResponse {
	return &adminservice.StreamWorkflowReplicationMessagesResponse{
		Attributes: &adminservice.StreamWorkflowReplicationMessagesResponse_Messages{
			Messages: &replicationspb.WorkflowReplicationMessages{ReplicationTasks: tasks},
		},
	}
}

func TestVisitorStreamInterceptor_Replication(t *testing.T) {
	errOpaque := errors.New("opaque data")
	srv := &fakeAdminServer{
		streamed: []*adminservice.StreamWorkflowReplicationMessagesResponse{
			replicationMessages(&replicationspb.ReplicationTask{
				Attributes: &replicationspb.ReplicationTask_HistoryTaskAttributes{
					HistoryTaskAttributes: &replicationspb.HistoryTaskAttributes{
						Events: encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "enc:in")),
					},
				},
			}),
			// ReplicationTask.data is always opaque.
			replicationMessages(&replicationspb.ReplicationTask{
				Data: &commonpb.DataBlob{Data: []byte("raw")},
			}),
		},
	}
	stream, err := NewVisitorStreamInterceptor(VisitorInterceptorOptions{
		Outbound: &VisitOptions{Payloads: prefixPayloads("enc:"), Opaque: noopOpaque},
		Inbound: &VisitOptions{
			Payloads: stripPayloads("enc:"),
			Opaque:   func(context.Context, string, []byte) error { return errOpaque },
		},
	})
	require.NoError(t, err)
	client := dialFakeAdmin(t, srv, nil, stream)

	ctx := t.Context()
	s, err := client.StreamWorkflowReplicationMessages(ctx)
	require.NoError(t, err)
	require.NoError(t, s.Send(&adminservice.StreamWorkflowReplicationMessagesRequest{}))

	first, err := s.Recv()
	require.NoError(t, err)
	tasks := first.GetMessages().GetReplicationTasks()
	require.Len(t, tasks, 1)
	events := decodeEvents(t, tasks[0].GetHistoryTaskAttributes().GetEvents())
	require.Equal(t, "in", inputOf(events[0]))

	_, err = s.Recv()
	require.ErrorIs(t, err, errOpaque)
}

func TestVisitorStreamInterceptor_VisitErrorCancelsStream(t *testing.T) {
	errOpaque := errors.New("opaque data")
	srv := &fakeAdminServer{
		streamed: []*adminservice.StreamWorkflowReplicationMessagesResponse{
			// ReplicationTask.data is always opaque.
			replicationMessages(&replicationspb.ReplicationTask{Data: &commonpb.DataBlob{Data: []byte("raw")}}),
		},
		streamDone: make(chan struct{}),
	}
	stream, err := NewVisitorStreamInterceptor(VisitorInterceptorOptions{
		Inbound: &VisitOptions{
			Payloads: stripPayloads("enc:"),
			Opaque:   func(context.Context, string, []byte) error { return errOpaque },
		},
	})
	require.NoError(t, err)
	client := dialFakeAdmin(t, srv, nil, stream)

	// The caller's context stays live, so only the interceptor can end the stream.
	ctx := t.Context()
	s, err := client.StreamWorkflowReplicationMessages(ctx)
	require.NoError(t, err)

	_, err = s.Recv()
	require.ErrorIs(t, err, errOpaque)
	select {
	case <-srv.streamDone:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "server stream was not cancelled after the visit error")
	}
}

func TestVisit_NamespaceIDInContext(t *testing.T) {
	resp := &adminservice.GetReplicationMessagesResponse{
		ShardMessages: map[int32]*replicationspb.ReplicationMessages{
			1: {
				ReplicationTasks: []*replicationspb.ReplicationTask{
					{
						Attributes: &replicationspb.ReplicationTask_SyncActivityTaskAttributes{
							SyncActivityTaskAttributes: &replicationspb.SyncActivityTaskAttributes{
								NamespaceId: "ns-a",
								Details:     payloadsOf("a"),
							},
						},
					},
					{
						Attributes: &replicationspb.ReplicationTask_HistoryTaskAttributes{
							HistoryTaskAttributes: &replicationspb.HistoryTaskAttributes{
								NamespaceId: "ns-b",
								Events:      encodeEvents(t, enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "b")),
							},
						},
					},
				},
			},
		},
	}

	seen := map[string]string{}
	err := VisitPayloads(context.Background(), resp, apiproxy.VisitPayloadsOptions{
		Visitor: func(vctx *apiproxy.VisitPayloadsContext, ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
			id, ok := NamespaceIDFromContext(vctx)
			require.True(t, ok)
			for _, p := range ps {
				seen[string(p.GetData())] = id
			}
			return ps, nil
		},
	}, noopOpaque)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "ns-a", "b": "ns-b"}, seen)
}
