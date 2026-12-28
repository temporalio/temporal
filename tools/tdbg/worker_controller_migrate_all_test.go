package tdbg_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	wciclient "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
)

// migrateAllAdminClient serves two list pages and answers each migrate from errs, keyed by build ID.
type migrateAllAdminClient struct {
	adminservice.AdminServiceClient
	pages [][]*adminservice.ListWorkerControllerInstancesResponse_Instance
	errs  map[string]error

	mu       sync.Mutex
	migrated []string
}

func (c *migrateAllAdminClient) ListWorkerControllerInstances(_ context.Context, req *adminservice.ListWorkerControllerInstancesRequest, _ ...grpc.CallOption) (*adminservice.ListWorkerControllerInstancesResponse, error) {
	page := 0
	if len(req.GetNextPageToken()) > 0 {
		page = int(req.GetNextPageToken()[0])
	}
	resp := &adminservice.ListWorkerControllerInstancesResponse{Instances: c.pages[page]}
	if page+1 < len(c.pages) {
		resp.NextPageToken = []byte{byte(page + 1)}
	}
	return resp, nil
}

func (c *migrateAllAdminClient) MigrateWorkerControllerInstance(_ context.Context, req *adminservice.MigrateWorkerControllerInstanceRequest, _ ...grpc.CallOption) (*adminservice.MigrateWorkerControllerInstanceResponse, error) {
	if req.GetTarget() != adminservice.MigrateWorkerControllerInstanceRequest_TARGET_CHASM {
		return nil, fmt.Errorf("unexpected target %v", req.GetTarget())
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.migrated = append(c.migrated, req.GetDeploymentName()+":"+req.GetBuildId())
	return &adminservice.MigrateWorkerControllerInstanceResponse{}, c.errs[req.GetBuildId()]
}

func workflowWCI(build string) *adminservice.ListWorkerControllerInstancesResponse_Instance {
	return &adminservice.ListWorkerControllerInstancesResponse_Instance{InstanceId: "id-" + build, Backend: "workflow", DeploymentName: "dep", DeploymentVersion: "dep:" + build}
}

func newMigrateAllClient() *migrateAllAdminClient {
	return &migrateAllAdminClient{
		pages: [][]*adminservice.ListWorkerControllerInstancesResponse_Instance{
			{workflowWCI("b1"), {InstanceId: "on-chasm", Backend: "chasm", DeploymentName: "dep", DeploymentVersion: "dep:c1"}, workflowWCI("pending")},
			{workflowWCI("gone"), workflowWCI("lambda"), workflowWCI("b:2"), {InstanceId: "no-memo", Backend: "workflow"}, workflowWCI("down"), workflowWCI("wire")},
		},
		errs: map[string]error{
			"pending": fmt.Errorf("%w: %w", wciclient.ErrMigrationPending, serviceerror.NewUnavailable("errMigrationPending")),
			"gone":    serviceerror.NewNotFound("workflow execution already completed"),
			"lambda":  serviceerror.NewFailedPrecondition("scaling group g: compute provider aws-lambda can't run on CHASM in this namespace"),
			"down":    serviceerror.NewUnavailable("frontend down"),
			// As the gRPC client returns it.
			"wire": serviceerror.ToStatus(serviceerror.NewFailedPrecondition("session worker controller instances can't migrate to CHASM")).Err(),
		},
	}
}

func TestMigrateAllWorkerControllerInstancesToCHASM(t *testing.T) {
	admin := newMigrateAllClient()
	stdout, _, err := runMigrate(t, migrateClientFactory{admin: admin}, "-n", "my-ns", "wc", "migrate-to-chasm", "--all", "--rps", "1000", "--concurrency", "3")
	require.ErrorContains(t, err, "1 worker controller instances failed")

	slices.Sort(admin.migrated)
	require.Equal(t, []string{"dep:b1", "dep:b:2", "dep:down", "dep:gone", "dep:lambda", "dep:pending", "dep:wire"}, admin.migrated, "every workflow row on both pages; a build ID may contain ':'")
	for _, want := range []string{
		"dep:b1\tmigrating",
		"dep:pending\tskipped: mid-handover",
		"dep:gone\tskipped: no longer a workflow",
		"dep:lambda\tskipped: scaling group g: compute provider aws-lambda can't run on CHASM",
		"dep:down\tfailed:",
		"dep:wire\tskipped: session worker controller instances",
		"no-memo\tskipped: version not recorded yet",
		"2 migrating, 4 skipped, 1 failed",
	} {
		require.Contains(t, stdout, want)
	}
	require.NotContains(t, stdout, "dep:c1")
}

func TestMigrateAllWorkerControllerInstancesDryRun(t *testing.T) {
	admin := newMigrateAllClient()
	stdout, _, err := runMigrate(t, migrateClientFactory{admin: admin}, "-n", "my-ns", "wc", "migrate-to-chasm", "--all", "--dry-run")
	require.NoError(t, err)
	require.Empty(t, admin.migrated, "a dry run sends nothing")
	require.Contains(t, stdout, "dep:lambda\twould migrate")
	require.Contains(t, stdout, "Dry run: 7 workflow-backed instances")
}

func TestMigrateAllWorkerControllerInstancesIsRateLimited(t *testing.T) {
	admin := newMigrateAllClient()
	admin.errs = nil
	start := time.Now()
	_, _, err := runMigrate(t, migrateClientFactory{admin: admin}, "-n", "my-ns", "wc", "migrate-to-chasm", "--all", "--rps", "20", "--concurrency", "6")
	require.NoError(t, err)
	require.Len(t, admin.migrated, 7)
	// Burst 1: seven requests at 20/s span at least six intervals of 50 ms, however many run at once.
	require.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
}

func TestMigrateToCHASMFlags(t *testing.T) {
	for _, args := range [][]string{
		{"migrate-to-chasm"},
		{"migrate-to-chasm", "--deployment-name", "dep"},
		{"migrate-to-chasm", "--all", "--deployment-name", "dep", "--build-id", "b1"},
		{"migrate-to-chasm", "--all", "--rps", "0"},
		{"migrate-to-chasm", "--all", "--concurrency", "0"},
	} {
		admin := newMigrateAllClient()
		_, _, err := runMigrate(t, migrateClientFactory{admin: admin}, append([]string{"-n", "my-ns", "wc"}, args...)...)
		require.Error(t, err, args)
		require.Empty(t, admin.migrated, args)
	}
}
