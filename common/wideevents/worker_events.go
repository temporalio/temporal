package wideevents

import "go.opentelemetry.io/otel/attribute"

// Worker events are split into config and metrics because they have different
// lifecycles: config is static per worker, metrics change continuously.
const (
	WorkerConfigEventName            = "worker_config"
	WorkerMetricsEventName           = "worker_metrics"
	SessionWorkerQueueDrainEventName = "session_worker_queue_drain"
)

// WorkerConfigPayload describes the static properties of a worker.
type WorkerConfigPayload struct {
	Namespace                 string
	TaskQueue                 string
	WorkerInstanceKey         string
	WorkerIdentity            string
	StartTime                 string
	SdkName                   string
	SdkVersion                string
	DeploymentName            string
	BuildID                   string
	Runtimes                  map[string]string // type → version
	HostingEnvironments       map[string]string // type → version
	OS                        string
	OSVersion                 string
	Architecture              string
	Libc                      string
	Plugins                   map[string]string // name → version
	Drivers                   []string
	WorkflowPollerAutoscaling bool
	ActivityPollerAutoscaling bool
	NexusPollerAutoscaling    bool
	// Details holds additional properties not covered by the fields above.
	// Empty today; reserved for future extensibility without schema changes.
	Details map[string]any
}

func (p WorkerConfigPayload) EventName() string { return WorkerConfigEventName }

func (p WorkerConfigPayload) Attributes() []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("namespace", p.Namespace),
		attribute.String("task_queue", p.TaskQueue),
		attribute.String("worker_instance_key", p.WorkerInstanceKey),
		attribute.String("worker_identity", p.WorkerIdentity),
		attribute.String("start_time", p.StartTime),
		attribute.String("sdk_name", p.SdkName),
		attribute.String("sdk_version", p.SdkVersion),
		attribute.String("deployment_name", p.DeploymentName),
		attribute.String("build_id", p.BuildID),
		stringMapAttr("runtimes", p.Runtimes),
		stringMapAttr("hosting_environments", p.HostingEnvironments),
		attribute.String("os", p.OS),
		attribute.String("os_version", p.OSVersion),
		attribute.String("architecture", p.Architecture),
		attribute.String("libc", p.Libc),
		stringMapAttr("plugins", p.Plugins),
		stringSliceAttr("drivers", p.Drivers),
		attribute.Bool("workflow_poller_autoscaling", p.WorkflowPollerAutoscaling),
		attribute.Bool("activity_poller_autoscaling", p.ActivityPollerAutoscaling),
		attribute.Bool("nexus_poller_autoscaling", p.NexusPollerAutoscaling),
	}
	if len(p.Details) > 0 {
		attrs = append(attrs, jsonAttr("details", p.Details))
	}
	return attrs
}

// WorkerTaskTypeStats holds per-task-type capacity data. Pointer fields are
// omitted when the source message is absent, distinguishing "not reported"
// from an actual zero value.
type WorkerTaskTypeStats struct {
	TotalSlots *int32
	UsedSlots  *int32
	// Current number of in-flight pollers.
	CurrentPollers *int32
	// Desired number of pollers.
	TargetPollers *int32
	// Current number of in-flight sticky pollers.
	CurrentStickyPollers *int32
	// Desired number of sticky pollers.
	TargetStickyPollers *int32
	TotalProcessedTasks *int32
	TotalFailedTasks    *int32
}

// appendAttributes adds one attribute per reported stat, prefixed with the
// task type (e.g. workflow_used_slots).
func (s WorkerTaskTypeStats) appendAttributes(attrs []attribute.KeyValue, taskType string) []attribute.KeyValue {
	appendStat := func(name string, v *int32) {
		if v != nil {
			attrs = append(attrs, attribute.Int64(taskType+"_"+name, int64(*v)))
		}
	}
	appendStat("total_slots", s.TotalSlots)
	appendStat("used_slots", s.UsedSlots)
	appendStat("current_pollers", s.CurrentPollers)
	appendStat("target_pollers", s.TargetPollers)
	appendStat("current_sticky_pollers", s.CurrentStickyPollers)
	appendStat("target_sticky_pollers", s.TargetStickyPollers)
	appendStat("total_processed_tasks", s.TotalProcessedTasks)
	appendStat("total_failed_tasks", s.TotalFailedTasks)
	return attrs
}

// WorkerMetricsPayload is a point-in-time snapshot of a worker's metrics.
// Stats are flat attributes, one per task type and stat, so each one can be
// stored and queried as its own typed column.
// Tip: to aggregate for a task queue, take the latest row per worker and
// sum. Handle unknown total_slots (-1) separately.
type WorkerMetricsPayload struct {
	Namespace         string
	TaskQueue         string
	WorkerInstanceKey string
	Workflow          WorkerTaskTypeStats
	Activity          WorkerTaskTypeStats
	Nexus             WorkerTaskTypeStats
	LocalActivity     WorkerTaskTypeStats
	StickyCacheSize   int32
	StickyCacheHit    int32
	StickyCacheMiss   int32
	// Details holds additional metrics not covered by the fields above.
	// Empty today; reserved for future extensibility without schema changes.
	Details map[string]any
}

func (p WorkerMetricsPayload) EventName() string { return WorkerMetricsEventName }

func (p WorkerMetricsPayload) Attributes() []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("namespace", p.Namespace),
		attribute.String("task_queue", p.TaskQueue),
		attribute.String("worker_instance_key", p.WorkerInstanceKey),
	}
	attrs = p.Workflow.appendAttributes(attrs, "workflow")
	attrs = p.Activity.appendAttributes(attrs, "activity")
	attrs = p.Nexus.appendAttributes(attrs, "nexus")
	attrs = p.LocalActivity.appendAttributes(attrs, "local_activity")
	attrs = append(attrs,
		attribute.Int64("sticky_cache_size", int64(p.StickyCacheSize)),
		attribute.Int64("sticky_cache_hit", int64(p.StickyCacheHit)),
		attribute.Int64("sticky_cache_miss", int64(p.StickyCacheMiss)),
	)
	if len(p.Details) > 0 {
		attrs = append(attrs, jsonAttr("details", p.Details))
	}
	return attrs
}

// Statuses of a session worker queue drain.
const (
	SessionWorkerQueueDrainStarted = "started"
	// SessionWorkerQueueDrainRunning does not promise progress: if tasks cannot be loaded from persistence, no unbind
	// fails and the status stays running while TasksDrained stops increasing.
	SessionWorkerQueueDrainRunning = "running"
	// SessionWorkerQueueDrainBlocked means no task was drained since the previous event and unbinds are failing.
	SessionWorkerQueueDrainBlocked   = "blocked"
	SessionWorkerQueueDrainCompleted = "completed"
	SessionWorkerQueueDrainStopped   = "stopped"
)

// Reasons a session worker queue drain stopped before the queue was empty.
const (
	SessionWorkerQueueDrainStopUnloaded           = "queue_unloaded"
	SessionWorkerQueueDrainStopNamespaceNotActive = "namespace_not_active"
	SessionWorkerQueueDrainStopZeroRate           = "zero_drain_rate"
	SessionWorkerQueueDrainStopOther              = "other"
)

// SessionWorkerQueueDrainPayload describes the drain of one queue of a dead multi-session worker. It is emitted when the
// drain starts, periodically while it runs, and when it ends. A graceful host shutdown usually ends it as stopped; a drain
// whose events cease without a completed or stopped status was most likely lost with its host.
type SessionWorkerQueueDrainPayload struct {
	Namespace         string
	TaskQueue         string
	WorkerInstanceKey string
	TaskType          string
	// DrainID tells apart several drains of the same queue.
	DrainID      string
	Status       string
	TasksDrained int64
	// TasksRemaining is approximate.
	TasksRemaining int64
	// LastError is set while the latest unbind has failed, with the workflow it failed on.
	LastError           error
	LastErrorWorkflowID string
	LastErrorRunID      string
	// StopReason is only set when Status is stopped.
	StopReason string
	// Details holds additional properties not covered by the fields above.
	// Empty today; reserved for future extensibility without schema changes.
	Details map[string]any
}

func (p SessionWorkerQueueDrainPayload) EventName() string { return SessionWorkerQueueDrainEventName }

func (p SessionWorkerQueueDrainPayload) Attributes() []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("namespace", p.Namespace),
		attribute.String("task_queue", p.TaskQueue),
		attribute.String("worker_instance_key", p.WorkerInstanceKey),
		attribute.String("task_type", p.TaskType),
		attribute.String("drain_id", p.DrainID),
		attribute.String("status", p.Status),
		attribute.Int64("tasks_drained", p.TasksDrained),
		attribute.Int64("tasks_remaining", p.TasksRemaining),
	}
	if p.LastError != nil {
		attrs = append(attrs,
			attribute.String("last_error", errorMessage(p.LastError)),
			attribute.String("last_error_workflow_id", p.LastErrorWorkflowID),
			attribute.String("last_error_run_id", p.LastErrorRunID),
		)
	}
	if p.StopReason != "" {
		attrs = append(attrs, attribute.String("stop_reason", p.StopReason))
	}
	if len(p.Details) > 0 {
		attrs = append(attrs, jsonAttr("details", p.Details))
	}
	return attrs
}
