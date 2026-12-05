package workflow

import (
	"time"

	workerpb "go.temporal.io/api/worker/v1"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// WorkflowTaskLeaseDeadline returns the hard deadline in workflow time, or zero for an unleased attempt.
func WorkflowTaskLeaseDeadline(ms historyi.MutableState, task *historyi.WorkflowTaskInfo, config *configs.Config) time.Time {
	if ms.GetExecutionInfo().GetWorkflowTaskLeaseWorkerInstanceKey() == "" {
		return time.Time{}
	}
	return task.StartedTime.Add(max(0, config.WorkflowTaskMaxLeaseDuration(ms.GetNamespaceEntry().Name().String())))
}

// BindWorkflowTaskLease binds a task about to start to the worker's heartbeat lease.
func BindWorkflowTaskLease(shard historyi.ShardContext, ms historyi.MutableState, workerInstanceKey string) error {
	if workerInstanceKey == "" || !shard.GetConfig().WorkflowTaskLeasesEnabled(ms.GetNamespaceEntry().Name().String()) {
		return nil
	}
	clock, err := shard.NewVectorClock()
	if err != nil {
		return err
	}
	info := ms.GetExecutionInfo()
	info.WorkflowTaskLeaseWorkerInstanceKey = workerInstanceKey
	info.WorkflowTaskLeaseClock = clock
	return nil
}

// AddWorkflowTaskLeaseNotification queues a notification for the exact started attempt.
func AddWorkflowTaskLeaseNotification(ms historyi.MutableState, reason workerpb.WorkflowTaskNotification_Reason) error {
	task, err := NewWorkflowTaskLeaseNotification(ms, reason)
	if err != nil || task == nil {
		return err
	}
	return ms.AddWorkerCommandsTasks(task.Commands, task.Destination)
}

// NewWorkflowTaskLeaseNotification captures a notification independently of mutable state.
// It returns nil when no leased attempt can be notified.
func NewWorkflowTaskLeaseNotification(ms historyi.MutableState, reason workerpb.WorkflowTaskNotification_Reason) (*tasks.WorkerCommandsTask, error) {
	info := ms.GetExecutionInfo()
	if info.GetWorkflowTaskLeaseWorkerInstanceKey() == "" || info.GetWorkflowTaskWorkerControlQueue() == "" {
		return nil, nil
	}
	task := ms.GetStartedWorkflowTask()
	if task == nil {
		return nil, nil
	}
	key := ms.GetWorkflowKey()
	token, err := tasktoken.NewSerializer().Serialize(tasktoken.NewWorkflowTaskToken(
		key.NamespaceID, key.WorkflowID, key.RunID, task.ScheduledEventID, task.StartedEventID,
		timestamppb.New(task.StartedTime), task.Attempt, info.GetWorkflowTaskLeaseClock(), task.Version,
	))
	if err != nil {
		return nil, err
	}
	return &tasks.WorkerCommandsTask{
		WorkflowKey: key,
		Destination: info.GetWorkflowTaskWorkerControlQueue(),
		Commands: []*workerpb.WorkerCommand{{
			Type: &workerpb.WorkerCommand_WorkflowTaskNotification{
				WorkflowTaskNotification: &workerpb.WorkflowTaskNotification{
					TaskToken: token,
					Reason:    reason,
				},
			},
		}},
	}, nil
}
