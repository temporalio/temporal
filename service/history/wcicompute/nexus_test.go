package wcicompute

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	"go.temporal.io/auto-scaled-workers/wci/computeservice"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/api/workercontrollerservice/v1"
	"go.temporal.io/server/chasm/lib/workercontroller"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const systemNamespaceID = "system-ns-id"

// fakeMatching answers DispatchNexusTask; by default it runs the compute server as the WCI worker would.
type fakeMatching struct {
	matchingservice.MatchingServiceClient
	server   *computeservice.Server
	requests []*matchingservice.DispatchNexusTaskRequest
	deadline time.Time
	respond  func(*matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error)
}

func (f *fakeMatching) DispatchNexusTask(ctx context.Context, req *matchingservice.DispatchNexusTaskRequest, _ ...grpc.CallOption) (*matchingservice.DispatchNexusTaskResponse, error) {
	f.requests = append(f.requests, req)
	f.deadline, _ = ctx.Deadline()
	if f.respond != nil {
		return f.respond(req)
	}
	start := req.GetRequest().GetStartOperation()
	var out proto.Message
	var err error
	switch start.GetOperation() {
	case computeservice.OperationValidateConfig:
		in := &workercontrollerservice.ValidateConfigRequest{}
		if err = sdk.PreferProtoDataConverter.FromPayload(start.GetPayload(), in); err == nil {
			out, err = f.server.ValidateConfig(ctx, in)
		}
	case computeservice.OperationInvokeWorker:
		in := &workercontrollerservice.InvokeWorkerRequest{}
		if err = sdk.PreferProtoDataConverter.FromPayload(start.GetPayload(), in); err == nil {
			out, err = f.server.InvokeWorker(ctx, in)
		}
	case computeservice.OperationUpdateWorkerSetSize:
		in := &workercontrollerservice.UpdateWorkerSetSizeRequest{}
		if err = sdk.PreferProtoDataConverter.FromPayload(start.GetPayload(), in); err == nil {
			out, err = f.server.UpdateWorkerSetSize(ctx, in)
		}
	default:
		err = fmt.Errorf("unknown operation %q", start.GetOperation())
	}
	if err != nil {
		return nil, err
	}
	// Encoded as the Go SDK worker would.
	payload, err := converter.GetDefaultDataConverter().ToPayload(out)
	if err != nil {
		return nil, err
	}
	return syncSuccess(payload), nil
}

func syncSuccess(payload *commonpb.Payload) *matchingservice.DispatchNexusTaskResponse {
	return &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Response{Response: &nexuspb.Response{
		Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
			Variant: &nexuspb.StartOperationResponse_SyncSuccess{SyncSuccess: &nexuspb.StartOperationResponse_Sync{Payload: payload}},
		}},
	}}}
}

// newNexusTestClient routes the test providers to the WCI process over Nexus.
func newNexusTestClient(t *testing.T) (*Client, *fakeMatching) {
	t.Helper()
	dc := testDC(dynamicconfig.StaticClient{
		workercontroller.InProcessComputeProviders.Key():     []string{},
		workercontroller.RemoteComputeProviders.Key():        []string{"test-invoke", "test-worker-set"},
		client.WorkerControllerEnabledComputeProviders.Key(): []string{"test-invoke", "test-worker-set"},
	})
	registry := namespace.NewMockRegistry(gomock.NewController(t))
	registry.EXPECT().GetNamespaceID(namespace.Name(primitives.SystemLocalNamespace)).Return(namespace.ID(systemNamespaceID), nil).AnyTimes()
	matching := &fakeMatching{server: computeservice.NewServer(dc)}
	nexus := NewNexusClient(matching, registry, noEndpoints, dc)
	return NewClient(NewFactory(dc, nexus, nexus)).(*Client), matching
}

// newFakeNexusClient serves Nexus calls with the compute server on dc, as the WCI worker would.
func newFakeNexusClient(t *testing.T, dc *dynamicconfig.Collection) *NexusClient {
	t.Helper()
	registry := namespace.NewMockRegistry(gomock.NewController(t))
	registry.EXPECT().GetNamespaceID(namespace.Name(primitives.SystemLocalNamespace)).Return(namespace.ID(systemNamespaceID), nil).AnyTimes()
	return NewNexusClient(&fakeMatching{server: computeservice.NewServer(dc)}, registry, noEndpoints, dc)
}

var noEndpoints = nexustest.FakeEndpointRegistry{
	OnGetByName: func(_ context.Context, _ namespace.ID, name string) (*persistencespb.NexusEndpointEntry, error) {
		return nil, serviceerror.NewNotFoundf("endpoint %s", name)
	},
}

// Each operation reaches the compute service on the system namespace's compute queue and comes back decoded.
func TestNexusClientRoundTrip(t *testing.T) {
	c, matching := newNexusTestClient(t)
	cfg := spec(t, "test-invoke", map[string]any{})

	require.NoError(t, c.InvokeWorker(t.Context(), rc, cfg, "42"))
	require.NoError(t, c.UpdateWorkerSetSize(t.Context(), rc, spec(t, "test-worker-set", map[string]any{}), 3))
	require.NoError(t, c.ValidateSpec(t.Context(), rc, specOf(cfg)))

	var ops []string
	for _, req := range matching.requests {
		require.Equal(t, systemNamespaceID, req.GetNamespaceId())
		require.Equal(t, "temporal-sys-compute-tq", req.GetTaskQueue().GetName(), "the OSS default")
		require.Equal(t, enumspb.TASK_QUEUE_KIND_NORMAL, req.GetTaskQueue().GetKind())
		require.Equal(t, computeservice.NexusServiceName, req.GetRequest().GetStartOperation().GetService())
		ops = append(ops, req.GetRequest().GetStartOperation().GetOperation())
	}
	require.Equal(t, []string{computeservice.OperationInvokeWorker, computeservice.OperationUpdateWorkerSetSize, computeservice.OperationValidateConfig}, ops)

	invoke := &workercontrollerservice.InvokeWorkerRequest{}
	require.NoError(t, sdk.PreferProtoDataConverter.FromPayload(matching.requests[0].GetRequest().GetStartOperation().GetPayload(), invoke))
	require.Equal(t, "42", invoke.GetRequestId())
	require.Equal(t, rc.NamespaceName, invoke.GetContext().GetNamespaceName())
}

// A provider's answer keeps its class across the operation result.
func TestNexusClientKeepsFailureClass(t *testing.T) {
	c, _ := newNexusTestClient(t)
	bad := spec(t, "test-invoke", map[string]any{})
	bad.Config = &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte("not json")}
	err := c.InvokeWorker(t.Context(), rc, bad, "1")
	var pErr *compute.ProviderError
	require.ErrorAs(t, err, &pErr)
	require.Equal(t, compute.FailureRejected, pErr.Class)
}

// No poller, transport and handler failures are ours: never a ProviderError, so the task retries.
func TestNexusClientInfrastructureErrors(t *testing.T) {
	for name, respond := range map[string]func(*matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error){
		"no poller": func(*matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error) {
			return &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_RequestTimeout{RequestTimeout: &matchingservice.DispatchNexusTaskResponse_Timeout{}}}, nil
		},
		"transport": func(*matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error) {
			return nil, serviceerror.NewUnavailable("matching down")
		},
		"handler failure": func(*matchingservice.DispatchNexusTaskRequest) (*matchingservice.DispatchNexusTaskResponse, error) {
			return &matchingservice.DispatchNexusTaskResponse{Outcome: &matchingservice.DispatchNexusTaskResponse_Failure{Failure: &failurepb.Failure{
				Message:     "compute operation invoke-worker panicked: bug",
				FailureInfo: &failurepb.Failure_NexusHandlerFailureInfo{NexusHandlerFailureInfo: &failurepb.NexusHandlerFailureInfo{Type: "INTERNAL"}},
			}}}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, matching := newNexusTestClient(t)
			matching.respond = respond
			err := c.InvokeWorker(t.Context(), rc, spec(t, "test-invoke", map[string]any{}), "1")
			require.Error(t, err)
			var pErr *compute.ProviderError
			require.NotErrorAs(t, err, &pErr, "infrastructure, not the provider's answer")
		})
	}
}

// The dispatch leaves time on the task's deadline to save the result.
func TestNexusClientLeavesTimeToSave(t *testing.T) {
	c, matching := newNexusTestClient(t)
	deadline := time.Now().Add(2 * time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	require.NoError(t, c.InvokeWorker(ctx, rc, spec(t, "test-invoke", map[string]any{}), "1"))
	require.Equal(t, deadline.Add(-saveBuffer), matching.deadline)
}

func TestRemoteListedTypesAreSupported(t *testing.T) {
	c, _ := newNexusTestClient(t)
	require.True(t, c.Supports("ns", "test-invoke"), "remote-listed types run on CHASM without membership")
}

func specOf(cfg *iface.ComputeProviderSpec) *iface.WorkerControllerInstanceSpec {
	return &iface.WorkerControllerInstanceSpec{ScalingGroupSpecs: map[string]iface.ScalingGroupSpec{"g": {Compute: *cfg}}}
}
