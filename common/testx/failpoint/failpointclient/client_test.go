package failpointclient

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
)

type listSuite struct {
	parallelsuite.Suite[*listSuite]
}

func TestListSuite(t *testing.T) {
	parallelsuite.Run(t, &listSuite{})
}

func (s *listSuite) TestListFollowsNextPageToken() {
	first := &failpointservicev1.FailpointInfo{Key: "first"}
	last := &failpointservicev1.FailpointInfo{Key: "last"}
	rpc := &listRPC{pages: map[string]*failpointservicev1.ListFailpointsResponse{
		"":          {Failpoints: []*failpointservicev1.FailpointInfo{first}, NextPageToken: "next-page"},
		"next-page": {Failpoints: []*failpointservicev1.FailpointInfo{last}},
	}}
	client := &Client{rpc: rpc}
	keys, err := client.List(s.Context())
	s.NoError(err)
	s.Equal([]failpointcontrol.KeyState{{Key: first.GetKey()}, {Key: last.GetKey()}}, keys)
}

type listRPC struct {
	failpointservicev1.FailpointServiceClient
	pages map[string]*failpointservicev1.ListFailpointsResponse
}

func (r *listRPC) ListFailpoints(_ context.Context, req *failpointservicev1.ListFailpointsRequest, _ ...grpc.CallOption) (*failpointservicev1.ListFailpointsResponse, error) {
	return r.pages[req.GetPageToken()], nil
}

func (s *listSuite) TestRequestIDs() {
	rpc := &recordRPC{}
	client := &Client{rpc: rpc}
	ctx := s.Context()

	s.NoError(client.Block(ctx, "key"))
	s.NoError(client.Block(ctx, "key"))
	s.NotEmpty(rpc.ids[0])
	s.NotEqual(rpc.ids[0], rpc.ids[1], "each call gets a new ID")

	s.NoError(client.Block(ctx, "key", failpointcontrol.WithRequestID("retry-1")))
	s.NoError(client.Block(ctx, "key", failpointcontrol.WithRequestID("retry-1")))
	s.Equal("retry-1", rpc.ids[2])
	s.Equal(rpc.ids[2], rpc.ids[3])

	s.NoError(client.Return(ctx, "key", errors.New("x")))
	s.NoError(client.Panic(ctx, "key", "boom"))
	s.NoError(client.Pause(ctx, "key", time.Second))
	s.NoError(client.EnableSwitch(ctx, "key"))
	s.NoError(client.Remove(ctx, "key"))
	s.NoError(client.RemoveAll(ctx))
	s.NoError(client.ApplyRules(ctx, failpointcontrol.RuleSetSpec{}))
	for _, id := range rpc.ids[4:] {
		s.NotEmpty(id)
	}
}

func (s *listSuite) TestReturnSendsError() {
	for _, tc := range []struct {
		name string
		err  error
		want *failpointservicev1.InjectReturnRequest
	}{
		{
			name: "catalog name",
			err:  failpointcontrol.ErrorName("remote.error"),
			want: &failpointservicev1.InjectReturnRequest{
				Error: &failpointservicev1.InjectReturnRequest_ErrorName{ErrorName: "remote.error"},
			},
		},
		{
			name: "free-form message",
			err:  errors.New("injected"),
			want: &failpointservicev1.InjectReturnRequest{
				Error: &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: "injected"},
			},
		},
		{
			name: "empty message",
			err:  errors.New(""),
			want: &failpointservicev1.InjectReturnRequest{
				Error: &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: ""},
			},
		},
	} {
		s.Run(tc.name, func(s *listSuite) {
			rpc := &recordRPC{}
			client := &Client{rpc: rpc}
			s.NoError(client.Return(s.Context(), "key", tc.err))
			s.Equal(tc.want.GetError(), rpc.returnRequest.GetError())
		})
	}
}

type recordRPC struct {
	failpointservicev1.FailpointServiceClient
	ids           []string
	returnRequest *failpointservicev1.InjectReturnRequest
}

func (r *recordRPC) InjectBlock(_ context.Context, req *failpointservicev1.InjectBlockRequest, _ ...grpc.CallOption) (*failpointservicev1.InjectBlockResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	return &failpointservicev1.InjectBlockResponse{}, nil
}

func (r *recordRPC) InjectReturn(_ context.Context, req *failpointservicev1.InjectReturnRequest, _ ...grpc.CallOption) (*failpointservicev1.InjectReturnResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	r.returnRequest = req
	return &failpointservicev1.InjectReturnResponse{}, nil
}

func (r *recordRPC) InjectPanic(_ context.Context, req *failpointservicev1.InjectPanicRequest, _ ...grpc.CallOption) (*failpointservicev1.InjectPanicResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	return &failpointservicev1.InjectPanicResponse{}, nil
}

func (r *recordRPC) InjectPause(_ context.Context, req *failpointservicev1.InjectPauseRequest, _ ...grpc.CallOption) (*failpointservicev1.InjectPauseResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	return &failpointservicev1.InjectPauseResponse{}, nil
}

func (r *recordRPC) EnableSwitch(_ context.Context, req *failpointservicev1.EnableSwitchRequest, _ ...grpc.CallOption) (*failpointservicev1.EnableSwitchResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	return &failpointservicev1.EnableSwitchResponse{}, nil
}

func (r *recordRPC) RemoveFailpoint(_ context.Context, req *failpointservicev1.RemoveFailpointRequest, _ ...grpc.CallOption) (*failpointservicev1.RemoveFailpointResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	return &failpointservicev1.RemoveFailpointResponse{}, nil
}

func (r *recordRPC) RemoveAllFailpoints(_ context.Context, req *failpointservicev1.RemoveAllFailpointsRequest, _ ...grpc.CallOption) (*failpointservicev1.RemoveAllFailpointsResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	return &failpointservicev1.RemoveAllFailpointsResponse{}, nil
}

func (r *recordRPC) ApplyRules(_ context.Context, req *failpointservicev1.ApplyRulesRequest, _ ...grpc.CallOption) (*failpointservicev1.ApplyRulesResponse, error) {
	r.ids = append(r.ids, req.GetRequestId())
	return &failpointservicev1.ApplyRulesResponse{}, nil
}

func (s *listSuite) TestListRejectsRepeatedToken() {
	client := &Client{rpc: &listRPC{pages: map[string]*failpointservicev1.ListFailpointsResponse{
		"":       {NextPageToken: "first"},
		"first":  {NextPageToken: "second"},
		"second": {NextPageToken: "first"},
	}}}
	keys, err := client.List(s.Context())
	s.ErrorIs(err, failpointcontrol.ErrInvalidArgument)
	s.Nil(keys)
}

func (s *listSuite) TestListLimitsPages() {
	rpc := &unendingListRPC{}
	client := &Client{rpc: rpc}
	keys, err := client.List(s.Context())
	s.ErrorIs(err, failpointcontrol.ErrLimit)
	s.Nil(keys)
	s.Equal(10_000, rpc.calls)
}

type unendingListRPC struct {
	failpointservicev1.FailpointServiceClient
	calls int
}

func (r *unendingListRPC) ListFailpoints(context.Context, *failpointservicev1.ListFailpointsRequest, ...grpc.CallOption) (*failpointservicev1.ListFailpointsResponse, error) {
	r.calls++
	return &failpointservicev1.ListFailpointsResponse{NextPageToken: strconv.Itoa(r.calls)}, nil
}
