package wideevents

import (
	"errors"
	"maps"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/persistence"
	"google.golang.org/grpc/codes"
)

const (
	TaskQueueUserDataApplyResult = "task_queue_user_data_apply_result"
	TaskQueueUserDataRootApply   = "task_queue_user_data_root_apply"
	TaskQueueUserDataTargetWrite = "task_queue_user_data_target_write"
	TaskQueueUserDataDLQWrite    = "task_queue_user_data_dlq_write"
)

type TaskQueueUserDataReplicationEvent struct {
	Phase       string
	NamespaceID string
	TaskQueue   string
	Info        *matchingservice.TaskQueueUserDataReplicationInfo
	Details     map[string]any
	Error       error
}

func (e TaskQueueUserDataReplicationEvent) EventName() string {
	return NamespaceLifecycleEventName
}

func (e TaskQueueUserDataReplicationEvent) Attributes() []attribute.KeyValue {
	details := make(map[string]any, len(e.Details)+9)
	maps.Copy(details, e.Details)
	details["task_queue"] = e.TaskQueue
	if e.Info != nil {
		details["target_cluster"] = e.Info.GetTargetCluster()
		if e.Info.GetDeliveryId() != "" {
			details["source_cluster"] = e.Info.GetSourceCluster()
			details["source_task_id"] = e.Info.GetSourceTaskId()
			details["delivery_id"] = e.Info.GetDeliveryId()
			if e.Phase == TaskQueueUserDataRootApply || e.Phase == TaskQueueUserDataTargetWrite {
				details["worker_attempt"] = e.Info.GetWorkerAttempt()
			}
		}
		if e.Info.GetCallId() != "" {
			details["call_id"] = e.Info.GetCallId()
			details["root_host"] = e.Info.GetRootHost()
		}
	}
	if e.Error != nil {
		details["error_code"] = TaskQueueUserDataReplicationErrorCode(e.Error).String()
		msg := e.Error.Error()
		details["error_message"] = strings.ToValidUTF8(msg[:min(len(msg), 512)], "")
	}
	return NamespaceLifecyclePayload{
		Phase:       e.Phase,
		Namespace:   e.Info.GetNamespace(),
		NamespaceID: e.NamespaceID,
		Details:     details,
	}.Attributes()
}

func TaskQueueUserDataReplicationErrorCode(err error) codes.Code {
	if _, ok := errors.AsType[*persistence.TimeoutError](err); ok {
		return codes.DeadlineExceeded
	}
	if persistence.IsConflictErr(err) {
		return codes.FailedPrecondition
	}
	return serviceerror.ToStatus(err).Code()
}

func TaskQueueUserDataReplicationOutcomeUnknown(err error) bool {
	switch TaskQueueUserDataReplicationErrorCode(err) {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.Unknown, codes.Internal:
		return true
	default:
		return false
	}
}
