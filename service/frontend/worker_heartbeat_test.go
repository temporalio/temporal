package frontend

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	workerstatepb "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/protorequire"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestDurableHeartbeatRequestOmitsMetadata(t *testing.T) {
	t.Parallel()
	worker := &workerpb.WorkerHeartbeat{
		WorkerInstanceKey: "worker-1",
		WorkerIdentity:    "worker-identity",
		TaskQueue:         "task-queue",
		HostInfo: &workerpb.WorkerHostInfo{
			WorkerGroupingKey: "group-1",
			HostName:          "host",
			ProcessId:         "process",
		},
	}
	request := &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace: "namespace",
		Identity:  "client-identity",
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
			worker,
			{WorkerInstanceKey: "worker-2", HostInfo: &workerpb.WorkerHostInfo{WorkerGroupingKey: "group-1"}},
		},
	}
	original := common.CloneProto(request)

	// Forward the worker keys and routing information for the whole batch.
	got := newDurableHeartbeatRequest(request, "group-1")
	protorequire.ProtoEqual(t, &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace:  request.Namespace,
		Identity:   request.Identity,
		ResourceId: "group-1",
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
			{WorkerInstanceKey: "worker-1"},
			{WorkerInstanceKey: "worker-2"},
		},
	}, got)

	// Matching still needs the original metadata for every worker.
	protorequire.ProtoEqual(t, original, request)
}

// TestWorkerHeartbeatIndependentUpdates verifies that each update runs despite
// the other failing, and that either failure prevents acknowledgment.
func TestWorkerHeartbeatIndependentUpdates(t *testing.T) {
	t.Parallel()
	matchingErr := serviceerror.NewUnavailable("matching unavailable")
	durableErr := serviceerror.NewUnavailable("durable heartbeat unavailable")
	for _, tc := range []struct {
		name        string
		matchingErr error
		durableErr  error
		expectedErr error
	}{
		{name: "both succeed"},
		{name: "matching fails", matchingErr: matchingErr, expectedErr: matchingErr},
		{name: "durable update fails", durableErr: durableErr, expectedErr: durableErr},
		{name: "both fail", matchingErr: matchingErr, durableErr: durableErr, expectedErr: matchingErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			registry := namespace.NewMockRegistry(controller)
			registry.EXPECT().GetNamespaceID(namespace.Name("namespace")).Return(namespace.ID("namespace-id"), nil)
			matching := matchingservicemock.NewMockMatchingServiceClient(controller)
			matchingStarted := make(chan struct{})
			durableStarted := make(chan struct{})
			matching.EXPECT().RecordWorkerHeartbeat(gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ *matchingservice.RecordWorkerHeartbeatRequest, _ ...grpc.CallOption) (*matchingservice.RecordWorkerHeartbeatResponse, error) {
					close(matchingStarted)
					// Matching waits for the durable call to start, so serial forwarding cannot pass.
					select {
					case <-durableStarted:
						return &matchingservice.RecordWorkerHeartbeatResponse{}, tc.matchingErr
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			)
			handler := &WorkflowHandler{
				config: &Config{
					WorkerHeartbeatsEnabled:       func(string) bool { return true },
					EnableDurableWorkerHeartbeats: func(string) bool { return true },
				},
				namespaceRegistry: registry,
				matchingClient:    matching,
				logger:            log.NewNoopLogger(),
				workerClient: &heartbeatTestClient{recordHeartbeat: func(ctx context.Context, _ *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error) {
					select {
					case <-matchingStarted:
						close(durableStarted)
						return &workerstatepb.RecordHeartbeatResponse{}, tc.durableErr
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}},
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			response, err := handler.RecordWorkerHeartbeat(ctx, &workflowservice.RecordWorkerHeartbeatRequest{
				Namespace: "namespace",
				WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
					WorkerInstanceKey: "worker",
					HostInfo:          &workerpb.WorkerHostInfo{WorkerGroupingKey: "group"},
				}},
			})
			if tc.expectedErr != nil {
				require.ErrorIs(t, err, tc.expectedErr)
				require.Nil(t, response)
			} else {
				require.NoError(t, err)
				require.NotNil(t, response)
			}
			// A Matching failure must not skip the durable heartbeat.
			select {
			case <-durableStarted:
			default:
				t.Fatal("durable heartbeat was not sent")
			}
		})
	}
}

func TestWorkerHeartbeatForwardsValidBatch(t *testing.T) {
	t.Parallel()
	request := &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace: "namespace",
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
			workerHeartbeatForGroup("worker-1", "group"),
			workerHeartbeatForGroup("worker-2", "group"),
		},
	}
	handler, client := newHeartbeatForwardingHandler(t, request, true)

	_, err := handler.RecordWorkerHeartbeat(t.Context(), request)
	require.NoError(t, err)
	protorequire.ProtoEqual(t, &workerstatepb.RecordHeartbeatRequest{
		NamespaceId:       "namespace-id",
		WorkerGroupingKey: "group",
		FrontendRequest: &workflowservice.RecordWorkerHeartbeatRequest{
			Namespace:  "namespace",
			ResourceId: "group",
			WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
				{WorkerInstanceKey: "worker-1"},
				{WorkerInstanceKey: "worker-2"},
			},
		},
	}, client.request)
}

func TestWorkerHeartbeatForwardsVersionedReportAndAcknowledgment(t *testing.T) {
	t.Parallel()
	activityInfo := &workerpb.WorkerActivityInfo{Report: &workerpb.WorkerActivityInfo_Delta{
		Delta: &workerpb.TaskBindingDelta{Bindings: []*workerpb.TaskBinding{
			{Operation: workerpb.TaskBinding_OPERATION_REMOVE, TaskToken: []byte("token")},
			{Operation: workerpb.TaskBinding_OPERATION_ADD, TaskToken: []byte("token")},
		}},
	}}
	request := &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace:        "namespace",
		ResourceId:       "group",
		Version:          &workerpb.HeartbeatVersion{CurrentVersion: 2, LastAckToken: []byte("previous")},
		HeartbeatTimeout: durationpb.New(3 * time.Minute),
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
			{WorkerInstanceKey: "worker", WorkerIdentity: "identity", ActivityInfo: activityInfo},
		},
	}
	handler, client := newHeartbeatForwardingHandler(t, request, true)
	ack := &workflowservice.RecordWorkerHeartbeatResponse{
		Status:   enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED,
		AckToken: []byte("latest"),
	}
	client.recordHeartbeat = func(context.Context, *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error) {
		return &workerstatepb.RecordHeartbeatResponse{FrontendResponse: ack}, nil
	}

	response, err := handler.RecordWorkerHeartbeat(t.Context(), request)
	require.NoError(t, err)
	protorequire.ProtoEqual(t, ack, response)
	protorequire.ProtoEqual(t, &workerstatepb.RecordHeartbeatRequest{
		NamespaceId:       "namespace-id",
		WorkerGroupingKey: "group",
		FrontendRequest: &workflowservice.RecordWorkerHeartbeatRequest{
			Namespace:        "namespace",
			ResourceId:       "group",
			Version:          request.GetVersion(),
			HeartbeatTimeout: request.GetHeartbeatTimeout(),
			WorkerHeartbeat:  []*workerpb.WorkerHeartbeat{{WorkerInstanceKey: "worker", ActivityInfo: activityInfo}},
		},
	}, client.request)
}

func TestVersionedWorkerHeartbeatIndependentUpdates(t *testing.T) {
	t.Parallel()
	durableErr := serviceerror.NewUnavailable("durable heartbeat unavailable")
	matchingErr := serviceerror.NewUnavailable("matching unavailable")
	ack := &workflowservice.RecordWorkerHeartbeatResponse{
		Status:   enumspb.WORKER_HEARTBEAT_STATUS_ACCEPTED,
		AckToken: []byte("accepted"),
	}
	unacknowledged := &workflowservice.RecordWorkerHeartbeatResponse{}
	for _, tc := range []struct {
		name          string
		matchingFirst bool
		timeout       *durationpb.Duration
		response      *workflowservice.RecordWorkerHeartbeatResponse
		durableErr    error
		matchingErr   error
		wantErr       error
	}{
		{name: "history finishes first", response: ack},
		{name: "matching finishes first", matchingFirst: true, response: ack},
		{name: "successful lease opt-out", matchingFirst: true, timeout: durationpb.New(-time.Second), response: unacknowledged},
		{name: "successful stale response", response: unacknowledged},
		{name: "durable failure", matchingFirst: true, durableErr: durableErr, wantErr: durableErr},
		{name: "matching failure", response: ack, matchingErr: matchingErr, wantErr: matchingErr},
		{name: "both fail", durableErr: durableErr, matchingErr: matchingErr, wantErr: durableErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			controller := gomock.NewController(t)
			registry := namespace.NewMockRegistry(controller)
			registry.EXPECT().GetNamespaceID(namespace.Name("namespace")).Return(namespace.ID("namespace-id"), nil)
			matching := matchingservicemock.NewMockMatchingServiceClient(controller)
			request := &workflowservice.RecordWorkerHeartbeatRequest{
				Namespace:        "namespace",
				ResourceId:       "group",
				Version:          &workerpb.HeartbeatVersion{CurrentVersion: 1},
				HeartbeatTimeout: tc.timeout,
				WorkerHeartbeat:  []*workerpb.WorkerHeartbeat{{WorkerInstanceKey: "worker"}},
			}
			matchingStarted, durableStarted := make(chan struct{}), make(chan struct{})
			matchingFinished, durableFinished := make(chan struct{}), make(chan struct{})
			waitMatching, waitDurable := (<-chan struct{})(matchingStarted), (<-chan struct{})(durableFinished)
			if tc.matchingFirst {
				waitMatching, waitDurable = matchingFinished, durableStarted
			}

			matching.EXPECT().RecordWorkerHeartbeat(gomock.Any(), &matchingservice.RecordWorkerHeartbeatRequest{
				NamespaceId: "namespace-id", HeartbeartRequest: request,
			}).DoAndReturn(func(ctx context.Context, _ *matchingservice.RecordWorkerHeartbeatRequest, _ ...grpc.CallOption) (*matchingservice.RecordWorkerHeartbeatResponse, error) {
				close(matchingStarted)
				defer close(matchingFinished)
				select {
				case <-waitDurable:
					return &matchingservice.RecordWorkerHeartbeatResponse{}, tc.matchingErr
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
			client := &heartbeatTestClient{
				recordHeartbeat: func(ctx context.Context, _ *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error) {
					close(durableStarted)
					defer close(durableFinished)
					select {
					case <-waitMatching:
						return &workerstatepb.RecordHeartbeatResponse{FrontendResponse: tc.response}, tc.durableErr
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			}
			handler := &WorkflowHandler{
				config: &Config{
					WorkerHeartbeatsEnabled:       func(string) bool { return true },
					EnableDurableWorkerHeartbeats: func(string) bool { return true },
				},
				namespaceRegistry: registry,
				matchingClient:    matching,
				logger:            log.NewNoopLogger(),
				workerClient:      client,
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			response, err := handler.RecordWorkerHeartbeat(ctx, request)
			require.NotNil(t, client.request)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, response)
			} else {
				require.NoError(t, err)
				protorequire.ProtoEqual(t, tc.response, response)
			}
		})
	}
}

func TestWorkerHeartbeatSkipsDurableUpdateWhenDisabled(t *testing.T) {
	t.Parallel()
	request := &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace:       "namespace",
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{workerHeartbeatForGroup("worker", "group")},
	}
	handler, client := newHeartbeatForwardingHandler(t, request, false)

	_, err := handler.RecordWorkerHeartbeat(t.Context(), request)
	require.NoError(t, err)
	require.Nil(t, client.request)
}

func TestWorkerHeartbeatSkipsEmptyBatch(t *testing.T) {
	t.Parallel()
	request := &workflowservice.RecordWorkerHeartbeatRequest{Namespace: "namespace"}
	handler, client := newHeartbeatForwardingHandler(t, request, true)

	_, err := handler.RecordWorkerHeartbeat(t.Context(), request)
	require.NoError(t, err)
	require.Nil(t, client.request)
}

func TestWorkerHeartbeatSkipsMissingGroupingKey(t *testing.T) {
	t.Parallel()
	request := &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace:       "namespace",
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{workerHeartbeatForGroup("worker", "")},
	}
	handler, client := newHeartbeatForwardingHandler(t, request, true)

	_, err := handler.RecordWorkerHeartbeat(t.Context(), request)
	require.NoError(t, err)
	require.Nil(t, client.request)
}

func TestWorkerHeartbeatRejectsMixedGroups(t *testing.T) {
	t.Parallel()
	request := &workflowservice.RecordWorkerHeartbeatRequest{
		Namespace: "namespace",
		WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
			workerHeartbeatForGroup("worker-1", "group"),
			workerHeartbeatForGroup("worker-2", "other-group"),
		},
	}
	handler, client := newHeartbeatForwardingHandler(t, request, true)

	// Rejecting durable tracking must not prevent Matching from recording the heartbeat.
	_, err := handler.RecordWorkerHeartbeat(t.Context(), request)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.Nil(t, client.request)
}

func newHeartbeatForwardingHandler(
	t *testing.T,
	request *workflowservice.RecordWorkerHeartbeatRequest,
	enabled bool,
) (*WorkflowHandler, *heartbeatTestClient) {
	t.Helper()
	controller := gomock.NewController(t)
	registry := namespace.NewMockRegistry(controller)
	registry.EXPECT().GetNamespaceID(namespace.Name("namespace")).Return(namespace.ID("namespace-id"), nil)
	matching := matchingservicemock.NewMockMatchingServiceClient(controller)
	matching.EXPECT().RecordWorkerHeartbeat(gomock.Any(), &matchingservice.RecordWorkerHeartbeatRequest{
		NamespaceId: "namespace-id", HeartbeartRequest: request,
	}).Return(&matchingservice.RecordWorkerHeartbeatResponse{}, nil)
	client := &heartbeatTestClient{
		recordHeartbeat: func(context.Context, *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error) {
			return &workerstatepb.RecordHeartbeatResponse{}, nil
		},
	}
	handler := &WorkflowHandler{
		config: &Config{
			WorkerHeartbeatsEnabled:       func(string) bool { return true },
			EnableDurableWorkerHeartbeats: func(string) bool { return enabled },
		},
		namespaceRegistry: registry,
		matchingClient:    matching,
		logger:            log.NewNoopLogger(),
		workerClient:      client,
	}
	return handler, client
}

func workerHeartbeatForGroup(instanceKey, groupKey string) *workerpb.WorkerHeartbeat {
	return &workerpb.WorkerHeartbeat{
		WorkerInstanceKey: instanceKey,
		HostInfo:          &workerpb.WorkerHostInfo{WorkerGroupingKey: groupKey},
	}
}

type heartbeatTestClient struct {
	workerstatepb.WorkerServiceClient
	request         *workerstatepb.RecordHeartbeatRequest
	recordHeartbeat func(context.Context, *workerstatepb.RecordHeartbeatRequest) (*workerstatepb.RecordHeartbeatResponse, error)
}

func (c *heartbeatTestClient) RecordHeartbeat(ctx context.Context, req *workerstatepb.RecordHeartbeatRequest, _ ...grpc.CallOption) (*workerstatepb.RecordHeartbeatResponse, error) {
	c.request = req
	return c.recordHeartbeat(ctx, req)
}
