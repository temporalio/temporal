package workercontroller

import (
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/primitives"
)

var WorkflowTaskQueue = dynamicconfig.NewGlobalStringSetting(
	"workercontroller.workflowTaskQueue",
	primitives.PerNSWorkerTaskQueue,
	`WorkflowTaskQueue is where a WCI migrated back to the workflow backend is started. It must match
the WCI client's task queue (cloud uses temporal-sys-worker-controller-per-ns-tq).`,
)
