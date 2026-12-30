package tdbg_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type wciAdminClient struct {
	adminservice.AdminServiceClient
	req     *adminservice.MigrateWorkerControllerInstanceRequest
	listReq *adminservice.ListWorkerControllerInstancesRequest
}

func (c *wciAdminClient) ListWorkerControllerInstances(
	_ context.Context,
	req *adminservice.ListWorkerControllerInstancesRequest,
	_ ...grpc.CallOption,
) (*adminservice.ListWorkerControllerInstancesResponse, error) {
	c.listReq = req
	return &adminservice.ListWorkerControllerInstancesResponse{
		Instances: []*adminservice.ListWorkerControllerInstancesResponse_Instance{{
			InstanceId:        "wci-id",
			Status:            "Running",
			ValidationStatus:  "Succeeded",
			ComputeProviders:  []string{"aws-lambda", "gcp-cloud-run"},
			DeploymentVersion: "dep:b1",
			StartTime:         timestamppb.Now(),
			LastUpdateTime:    timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
			Backend:           "chasm",
		}, {
			InstanceId:        "wf-id",
			Status:            "Running",
			DeploymentVersion: "dep:b2",
			StartTime:         timestamppb.Now(),
			Backend:           "workflow",
		}},
	}, nil
}

func TestListWorkerControllerInstances(t *testing.T) {
	admin := &wciAdminClient{}
	stdout, _, err := runMigrate(t, migrateClientFactory{admin: admin}, "-n", "my-ns", "wc", "list")
	require.NoError(t, err)
	require.Equal(t, "my-ns", admin.listReq.GetNamespace())
	require.Empty(t, admin.listReq.GetQuery(), "the server applies the running-only default")
	for _, want := range []string{"NAMESPACE", "my-ns", "wci-id", "BACKEND", "chasm", "Running", "Succeeded", "aws-lambda,gcp-cloud-run", "dep:b1", "LASTUPDATETIME", "2026-01-02 03:04:05", "wf-id", "workflow", "dep:b2"} {
		require.Contains(t, stdout, want)
	}

	_, stderr, err := runMigrate(t, migrateClientFactory{admin: admin}, "-n", "my-ns", "wc", "list", "-q", "WorkerDeploymentName = 'dep'", "--print-json")
	require.NoError(t, err)
	require.Equal(t, "WorkerDeploymentName = 'dep'", admin.listReq.GetQuery())
	require.Contains(t, stderr, "CHASM-backed instances only")
}
