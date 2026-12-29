package workercontroller

import (
	"context"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
)

// HandoverTaskHandlers is empty until moving WCIs between backends lands.
type HandoverTaskHandlers struct{}

func NewHandoverTaskHandlers() HandoverTaskHandlers { return HandoverTaskHandlers{} }

func (l *Library) handoverTasks() []*chasm.RegistrableTask { return nil }

var errHandoverUnimplemented = serviceerror.NewUnimplemented("moving a worker controller instance between backends is not supported")

func (h *handler) CreateFromMigrationState(context.Context, *workercontrollerpb.CreateFromMigrationStateRequest) (*workercontrollerpb.CreateFromMigrationStateResponse, error) {
	return nil, errHandoverUnimplemented
}

func (h *handler) ActivateMigration(context.Context, *workercontrollerpb.ActivateMigrationRequest) (*workercontrollerpb.ActivateMigrationResponse, error) {
	return nil, errHandoverUnimplemented
}

func (h *handler) AbortMigration(context.Context, *workercontrollerpb.AbortMigrationRequest) (*workercontrollerpb.AbortMigrationResponse, error) {
	return nil, errHandoverUnimplemented
}

func (h *handler) MigrateToWorkflow(context.Context, *workercontrollerpb.MigrateToWorkflowRequest) (*workercontrollerpb.MigrateToWorkflowResponse, error) {
	return nil, errHandoverUnimplemented
}

// Set 1 never enters the migrating states, so these are unreachable.
func (w *WorkerControllerInstance) carryHandoverMarks(snapshotOf) {}

func (w *WorkerControllerInstance) queueMigrationTaskAdd(chasm.MutableContext, *workercontrollerpb.TaskAddEvent) {
}
