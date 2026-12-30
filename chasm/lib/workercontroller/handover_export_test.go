package workercontroller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"google.golang.org/grpc"
)

// ConformanceEnv exposes a CHASM WCI engine to the external handover conformance test, which needs
// controllerclient and so can't live in this package.
type ConformanceEnv struct {
	e *e2e
}

func NewConformanceEnv(t *testing.T) *ConformanceEnv {
	return &ConformanceEnv{e: newE2E(t, fakeAlgo{})}
}

func (c *ConformanceEnv) Context() context.Context { return c.e.ctx }

// Service serves the handler in process, so callers go through controllerclient's error mapping as over gRPC.
func (c *ConformanceEnv) Service() workercontrollerpb.WorkerControllerInstanceServiceClient {
	return handlerClient{h: c.e.handler}
}

func (c *ConformanceEnv) PassDeadline(t *testing.T) {
	w, _ := c.e.live(t)
	_, err := chasmtest.ExecutePureTask(c.e.ctx, c.e.engine, w, &ActivationDeadlineTaskHandler{}, chasm.TaskAttributes{}, &workercontrollerpb.ActivationDeadlineTask{Deadline: w.ActivationDeadline})
	require.NoError(t, err)
}

func (c *ConformanceEnv) Delete(t *testing.T) {
	_, err := c.e.handler.DeleteWorkerControllerInstance(c.e.ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
	require.NoError(t, err)
}

func (c *ConformanceEnv) Live(*testing.T) bool {
	resp, err := c.e.describe()
	return err == nil && resp.GetStatus() == StatusRunning
}

// AppliedTaskAdds counts the task-adds the scaling algorithm handled, so a re-applied entry shows.
func (c *ConformanceEnv) AppliedTaskAdds(*testing.T) int {
	return fake.taskAddCalls
}

const ConformanceNamespaceID = testNamespaceID

type handlerClient struct {
	workercontrollerpb.WorkerControllerInstanceServiceClient
	h *handler
}

func (c handlerClient) CreateFromMigrationState(ctx context.Context, req *workercontrollerpb.CreateFromMigrationStateRequest, _ ...grpc.CallOption) (*workercontrollerpb.CreateFromMigrationStateResponse, error) {
	return c.h.CreateFromMigrationState(ctx, req)
}

func (c handlerClient) ActivateMigration(ctx context.Context, req *workercontrollerpb.ActivateMigrationRequest, _ ...grpc.CallOption) (*workercontrollerpb.ActivateMigrationResponse, error) {
	return c.h.ActivateMigration(ctx, req)
}

func (c handlerClient) AbortMigration(ctx context.Context, req *workercontrollerpb.AbortMigrationRequest, _ ...grpc.CallOption) (*workercontrollerpb.AbortMigrationResponse, error) {
	return c.h.AbortMigration(ctx, req)
}
