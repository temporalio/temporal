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
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

type interceptorSuite struct {
	parallelsuite.Suite[*interceptorSuite]
}

func TestInterceptorSuite(t *testing.T) {
	parallelsuite.Run(t, &interceptorSuite{})
}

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

func (s *interceptorSuite) TestNewVisitorInterceptor_ValidatesOptions() {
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
		s.Run(tc.name, func(s *interceptorSuite) {
			unary, err := NewVisitorInterceptor(tc.opts)
			if tc.wantErr {
				s.ErrorContains(err, "Payloads or Failures")
				s.Nil(unary)
			} else {
				s.NoError(err)
				s.NotNil(unary)
			}

			stream, err := NewVisitorStreamInterceptor(tc.opts)
			if tc.wantErr {
				s.ErrorContains(err, "Payloads or Failures")
				s.Nil(stream)
			} else {
				s.NoError(err)
				s.NotNil(stream)
			}
		})
	}
}

// The interceptor fails closed on a call that isn't AdminService, as the package doc says.
func (s *interceptorSuite) TestVisitorInterceptor_HealthCheckFails() {
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{
		Outbound: &VisitOptions{Payloads: prefixPayloads("x"), Opaque: noopOpaque},
	})
	s.NoError(err)

	invoked := false
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		invoked = true
		return nil
	}
	err = unary(context.Background(), "/grpc.health.v1.Health/Check",
		&healthpb.HealthCheckRequest{}, &healthpb.HealthCheckResponse{}, nil, invoker)
	s.ErrorContains(err, "not an admin service or public API message")
	s.False(invoked)
}

// TestVisitorInterceptor_UnaryRoundTrip sends payloads out through ImportWorkflowExecution and
// reads them back through GetWorkflowExecutionRawHistoryV2, since the import response itself
// holds no payloads.
func (s *interceptorSuite) TestVisitorInterceptor_UnaryRoundTrip() {
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{
		Outbound: &VisitOptions{Payloads: prefixPayloads("enc:"), Opaque: noopOpaque},
		Inbound:  &VisitOptions{Payloads: stripPayloads("enc:"), Opaque: noopOpaque},
	})
	s.NoError(err)
	srv := &fakeAdminServer{}
	client := dialFakeAdmin(s.T(), srv, unary, nil)
	ctx := context.Background()

	_, err = client.ImportWorkflowExecution(ctx, &adminservice.ImportWorkflowExecutionRequest{
		HistoryBatches: []*commonpb.DataBlob{encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in"))},
	})
	s.NoError(err)
	srv.mu.Lock()
	imported := srv.imported
	srv.mu.Unlock()
	s.Len(imported, 1)
	s.Equal("enc:in", inputOf(decodeEvents(s.T(), imported[0])[0]))

	resp, err := client.GetWorkflowExecutionRawHistoryV2(ctx, &adminservice.GetWorkflowExecutionRawHistoryV2Request{})
	s.NoError(err)
	s.Len(resp.GetHistoryBatches(), 1)
	s.Equal("in", inputOf(decodeEvents(s.T(), resp.GetHistoryBatches()[0])[0]))
}

func (s *interceptorSuite) TestVisitorInterceptor_ResponseGetsRequestArchetype() {
	srv := &fakeAdminServer{
		mutableState: &persistencespb.WorkflowMutableState{
			ChasmNodes: map[string]*persistencespb.ChasmNode{
				// A data node with no root node above it can only be typed by the archetype.
				"RequestData": dataNode(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("in")}),
			},
		},
	}
	var r recorder
	inbound := r.options()
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{Inbound: &inbound})
	s.NoError(err)
	client := dialFakeAdmin(s.T(), srv, unary, nil)

	_, err = client.DescribeMutableState(context.Background(), &adminservice.DescribeMutableStateRequest{
		ArchetypeId: activityArchetypeID,
	})
	s.NoError(err)
	s.Equal([]string{"in"}, r.payloads)
	s.Empty(r.opaque)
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

func (s *interceptorSuite) TestVisitorInterceptor_RequestWithoutNamespaceSeedsNone() {
	srv := &fakeAdminServer{
		mutableState: &persistencespb.WorkflowMutableState{
			ChasmNodes: map[string]*persistencespb.ChasmNode{
				"RequestData": dataNode(s.T(), &activitypb.ActivityRequestData{Input: payloadsOf("in")}),
			},
		},
	}
	var seen []namespaceSeen
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{Inbound: recordNamespaces(&seen)})
	s.NoError(err)
	client := dialFakeAdmin(s.T(), srv, unary, nil)

	// DescribeMutableStateRequest has an archetype_id but no namespace_id.
	_, err = client.DescribeMutableState(context.Background(), &adminservice.DescribeMutableStateRequest{
		ArchetypeId: activityArchetypeID,
	})
	s.NoError(err)
	s.Equal([]namespaceSeen{{id: "", ok: false}}, seen)
}

func (s *interceptorSuite) TestVisitorInterceptor_RequestNamespaceSeedsResponse() {
	srv := &fakeAdminServer{
		imported: []*commonpb.DataBlob{encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "in"))},
	}
	var seen []namespaceSeen
	unary, err := NewVisitorInterceptor(VisitorInterceptorOptions{Inbound: recordNamespaces(&seen)})
	s.NoError(err)
	client := dialFakeAdmin(s.T(), srv, unary, nil)

	_, err = client.GetWorkflowExecutionRawHistoryV2(context.Background(), &adminservice.GetWorkflowExecutionRawHistoryV2Request{
		NamespaceId: "ns-1",
	})
	s.NoError(err)
	s.Equal([]namespaceSeen{{id: "ns-1", ok: true}}, seen)
}

// replicationMessages wraps tasks in a stream response.
func replicationMessages(tasks ...*replicationspb.ReplicationTask) *adminservice.StreamWorkflowReplicationMessagesResponse {
	return &adminservice.StreamWorkflowReplicationMessagesResponse{
		Attributes: &adminservice.StreamWorkflowReplicationMessagesResponse_Messages{
			Messages: &replicationspb.WorkflowReplicationMessages{ReplicationTasks: tasks},
		},
	}
}

func (s *interceptorSuite) TestVisitorStreamInterceptor_Replication() {
	errOpaque := errors.New("opaque data")
	srv := &fakeAdminServer{
		streamed: []*adminservice.StreamWorkflowReplicationMessagesResponse{
			replicationMessages(&replicationspb.ReplicationTask{
				Attributes: &replicationspb.ReplicationTask_HistoryTaskAttributes{
					HistoryTaskAttributes: &replicationspb.HistoryTaskAttributes{
						Events: encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "enc:in")),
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
	s.NoError(err)
	client := dialFakeAdmin(s.T(), srv, nil, stream)

	ctx := s.Context()
	replStream, err := client.StreamWorkflowReplicationMessages(ctx)
	s.NoError(err)
	s.NoError(replStream.Send(&adminservice.StreamWorkflowReplicationMessagesRequest{}))

	first, err := replStream.Recv()
	s.NoError(err)
	tasks := first.GetMessages().GetReplicationTasks()
	s.Len(tasks, 1)
	events := decodeEvents(s.T(), tasks[0].GetHistoryTaskAttributes().GetEvents())
	s.Equal("in", inputOf(events[0]))

	_, err = replStream.Recv()
	s.ErrorIs(err, errOpaque)
}

func (s *interceptorSuite) TestVisitorStreamInterceptor_VisitErrorCancelsStream() {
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
	s.NoError(err)
	client := dialFakeAdmin(s.T(), srv, nil, stream)

	// The caller's context stays live, so only the interceptor can end the stream.
	ctx := s.Context()
	replStream, err := client.StreamWorkflowReplicationMessages(ctx)
	s.NoError(err)

	_, err = replStream.Recv()
	s.ErrorIs(err, errOpaque)
	select {
	case <-srv.streamDone:
	case <-time.After(5 * time.Second):
		s.FailNow("server stream was not cancelled after the visit error")
	}
}

func (s *interceptorSuite) TestVisit_NamespaceIDInContext() {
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
								Events:      encodeEvents(s.T(), enumspb.ENCODING_TYPE_PROTO3, scheduledEvent(1, "b")),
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
			s.True(ok)
			for _, p := range ps {
				seen[string(p.GetData())] = id
			}
			return ps, nil
		},
	}, noopOpaque)
	s.NoError(err)
	s.Equal(map[string]string{"a": "ns-a", "b": "ns-b"}, seen)
}
