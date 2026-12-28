package controllerclient

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workercontroller"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

type fakeService struct {
	workercontrollerpb.WorkerControllerInstanceServiceClient

	err       error
	describe  *workercontrollerpb.DescribeWorkerControllerInstanceResponse
	update    *workercontrollerpb.UpdateWorkerControllerInstanceRequest
	taskAdd   *workercontrollerpb.RecordTaskAddRequest
	migration *workercontrollerpb.CreateFromMigrationStateRequest
	activate  *workercontrollerpb.ActivateMigrationRequest
	abort     *workercontrollerpb.AbortMigrationRequest
}

func (f *fakeService) ActivateMigration(_ context.Context, req *workercontrollerpb.ActivateMigrationRequest, _ ...grpc.CallOption) (*workercontrollerpb.ActivateMigrationResponse, error) {
	f.activate = req
	return &workercontrollerpb.ActivateMigrationResponse{}, f.err
}

func (f *fakeService) AbortMigration(_ context.Context, req *workercontrollerpb.AbortMigrationRequest, _ ...grpc.CallOption) (*workercontrollerpb.AbortMigrationResponse, error) {
	f.abort = req
	return &workercontrollerpb.AbortMigrationResponse{}, f.err
}

func (f *fakeService) DescribeWorkerControllerInstance(context.Context, *workercontrollerpb.DescribeWorkerControllerInstanceRequest, ...grpc.CallOption) (*workercontrollerpb.DescribeWorkerControllerInstanceResponse, error) {
	return f.describe, f.err
}

func (f *fakeService) UpdateWorkerControllerInstance(_ context.Context, req *workercontrollerpb.UpdateWorkerControllerInstanceRequest, _ ...grpc.CallOption) (*workercontrollerpb.UpdateWorkerControllerInstanceResponse, error) {
	f.update = req
	return &workercontrollerpb.UpdateWorkerControllerInstanceResponse{ScalingGroupSpecs: map[string]*workercontrollerpb.ScalingGroupSpec{"g": {Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"}}}}, f.err
}

func (f *fakeService) RecordTaskAdd(_ context.Context, req *workercontrollerpb.RecordTaskAddRequest, _ ...grpc.CallOption) (*workercontrollerpb.RecordTaskAddResponse, error) {
	f.taskAdd = req
	return &workercontrollerpb.RecordTaskAddResponse{}, f.err
}

func (f *fakeService) CreateFromMigrationState(_ context.Context, req *workercontrollerpb.CreateFromMigrationStateRequest, _ ...grpc.CallOption) (*workercontrollerpb.CreateFromMigrationStateResponse, error) {
	f.migration = req
	return &workercontrollerpb.CreateFromMigrationStateResponse{}, f.err
}

var (
	testVersion = &deploymentpb.WorkerDeploymentVersion{DeploymentName: "dep", BuildId: "build"}
	testNS      = namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, "active")
)

// Errors arrive as fresh serviceerrors after gRPC, so mapping must not rely on identity.
func overTheWire(err error) error {
	return serviceerror.FromStatus(serviceerror.ToStatus(err))
}

func TestErrorMapping(t *testing.T) {
	require.ErrorIs(t, mapError(overTheWire(workercontroller.ErrClosed)), wciclient.ErrInstanceClosed)
	require.ErrorIs(t, mapError(overTheWire(workercontroller.ErrProviderNotSupportedOnCHASM)), wciclient.ErrProviderNotSupportedOnCHASM)
	require.ErrorIs(t, mapError(overTheWire(workercontroller.ErrRegionsNotSupportedOnCHASM)), wciclient.ErrProviderNotSupportedOnCHASM)

	var notFound *serviceerror.NotFound
	require.ErrorAs(t, mapError(overTheWire(serviceerror.NewNotFound("missing"))), &notFound)
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(t, mapError(overTheWire(workercontroller.ErrMigrationPending)), &unavailable, "retryable, not a fall-through")
	require.ErrorIs(t, mapError(overTheWire(workercontroller.ErrMigrationPending)), wciclient.ErrMigrationPending)
	require.ErrorAs(t, mapError(overTheWire(workercontroller.ErrClosedDuringUpdate)), &unavailable, "the caller retries through the router")
	require.NotErrorIs(t, mapError(overTheWire(workercontroller.ErrClosedDuringUpdate)), wciclient.ErrInstanceClosed)

	// The history client's own retry would skip the router's probes.
	for _, err := range []error{workercontroller.ErrMigrationPending, workercontroller.ErrClosedDuringUpdate} {
		require.False(t, common.IsServiceClientTransientError(overTheWire(err)), err.Error())
	}
}

func TestExists(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "running", want: true},
		{name: "missing", err: serviceerror.NewNotFound("missing")},
		{name: "closed", err: workercontroller.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &fakeService{describe: &workercontrollerpb.DescribeWorkerControllerInstanceResponse{}}
			if tc.err != nil {
				svc.err = overTheWire(tc.err)
			}
			got, err := New(Params{Service: svc}).WorkerControllerInstanceExists(t.Context(), testNS, testVersion)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestDescribeConverts(t *testing.T) {
	svc := &fakeService{describe: &workercontrollerpb.DescribeWorkerControllerInstanceResponse{
		DeploymentName:    "dep",
		BuildId:           "build",
		ConflictToken:     []byte("token"),
		ScalingGroupSpecs: map[string]*workercontrollerpb.ScalingGroupSpec{"g": {Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"}}},
		ValidationStatus:  &workercontrollerpb.ValidationStatus{Result: workercontrollerpb.VALIDATION_RESULT_SUCCESS},
	}}
	resp, token, err := New(Params{Service: svc}).DescribeWorkerControllerInstance(t.Context(), testNS, testVersion)
	require.NoError(t, err)
	require.Equal(t, []byte("token"), token)
	require.Equal(t, iface.ComputeProviderType("test-invoke"), resp.Spec.ScalingGroupSpecs["g"].Compute.ProviderType)
	require.Equal(t, iface.ValidationResultSuccess, resp.ValidationStatus.Status)
}

func TestUpdateAndSignalAddressTheWorkflowID(t *testing.T) {
	svc := &fakeService{}
	c := New(Params{Service: svc})

	resp, err := c.UpdateWorkerControllerInstance(t.Context(), testNS, testVersion, []byte("tok"), "me",
		map[string]iface.ScalingGroupSpecUpdate{"g": {Spec: iface.ScalingGroupSpec{Compute: iface.ComputeProviderSpec{ProviderType: "test-invoke"}}}}, nil)
	require.NoError(t, err)
	require.Contains(t, resp.Spec.ScalingGroupSpecs, "g")
	require.Equal(t, wciclient.GenerateWorkerControllerInstanceWorkflowID(testVersion), svc.update.GetInstanceId())
	require.Equal(t, "ns-id", svc.update.GetNamespaceId())
	require.Equal(t, "build", svc.update.GetBuildId())

	require.NoError(t, c.SignalTaskAddEvent(t.Context(), testNS, testVersion, &iface.SignalTaskAddRequest{TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, NoSyncMatchSignalsSinceLast: 3}))
	require.Equal(t, svc.update.GetInstanceId(), svc.taskAdd.GetInstanceId())
	require.EqualValues(t, 3, svc.taskAdd.GetEvent().GetNoSyncMatchSignalsSinceLast())
}

// A history that predates the rejection would drop region IDs; the client must not send them.
// History decides whether it can serve region IDs (it needs its host region); the client passes them through.
func TestRegionScopedSpecsReachCHASM(t *testing.T) {
	svc := &fakeService{}
	c := New(Params{Service: svc})
	regional := iface.ScalingGroupSpec{RegionIds: []string{"us-east-1"}, Compute: iface.ComputeProviderSpec{ProviderType: "test-invoke"}}
	upserts := map[string]iface.ScalingGroupSpecUpdate{"g": {Spec: regional}}

	_, err := c.UpdateWorkerControllerInstance(t.Context(), testNS, testVersion, nil, "me", upserts, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"us-east-1"}, svc.update.GetUpsertScalingGroups()["g"].GetSpec().GetRegionIds())
}

// The instance limit counts what List would list.
func TestCountQueriesRunning(t *testing.T) {
	_, err := New(Params{Service: &fakeService{}}).CountRunningInstances(t.Context(), testNS)
	var unimplemented *serviceerror.Unimplemented
	require.ErrorAs(t, err, &unimplemented)

	visibility := chasm.NewMockVisibilityManager(gomock.NewController(t))
	visibility.EXPECT().CountExecutions(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ reflect.Type, req *chasm.CountExecutionsRequest) (*visibilityservice.CountChasmExecutionsResponse, error) {
			require.Equal(t, workercontroller.RunningListQuery, req.Query)
			require.Equal(t, testNS.Name().String(), req.NamespaceName)
			return &visibilityservice.CountChasmExecutionsResponse{Count: 7}, nil
		})
	count, err := New(Params{Service: &fakeService{}, Visibility: visibility}).CountRunningInstances(t.Context(), testNS)
	require.NoError(t, err)
	require.EqualValues(t, 7, count)
}

func TestUncoveredProviders(t *testing.T) {
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		wciclient.WorkerControllerEnabledComputeProviders.Key(): []string{"test-invoke", "aws-lambda", "gcp-cloud-run", "nexus"},
		workercontroller.RemoteComputeProviders.Key():           []string{"aws-lambda"},
		workercontroller.InProcessComputeProviders.Key():        []string{"test-invoke"},
	}, log.NewNoopLogger())
	c := New(Params{Service: &fakeService{}, DynamicConfig: dc})
	require.Equal(t, []string{"gcp-cloud-run"}, c.UncoveredProviders("ns"), "in process by default, remote, or nexus are covered")
}
