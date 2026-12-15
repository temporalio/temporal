package failpointclient

import (
	"context"
	"testing"

	"go.temporal.io/server/api/failpointservice/v1"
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
	first := &failpointservice.FailpointInfo{Key: "first"}
	last := &failpointservice.FailpointInfo{Key: "last"}
	rpc := &listRPC{pages: map[string]*failpointservice.ListFailpointsResponse{
		"":          {Failpoints: []*failpointservice.FailpointInfo{first}, NextPageToken: "next-page"},
		"next-page": {Failpoints: []*failpointservice.FailpointInfo{last}},
	}}
	client := &Client{rpc: rpc}
	keys, err := client.List(s.Context())
	s.NoError(err)
	s.Equal([]*failpointservice.FailpointInfo{first, last}, keys)
}

type listRPC struct {
	failpointservice.FailpointServiceClient
	pages map[string]*failpointservice.ListFailpointsResponse
}

func (r *listRPC) ListFailpoints(_ context.Context, req *failpointservice.ListFailpointsRequest, _ ...grpc.CallOption) (*failpointservice.ListFailpointsResponse, error) {
	return r.pages[req.GetPageToken()], nil
}
