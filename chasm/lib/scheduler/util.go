package scheduler

import (
	"encoding/binary"
	"time"

	schedulerinternal "go.temporal.io/server/chasm/lib/scheduler/internal"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// SentinelRequestID derives the request ID of the dummy workflow a CHASM-path
// CreateSchedule writes at the V1 key. It differs from the request's own ID so
// the dummy and a real V1 scheduler never dedup into each other. Returns "" for
// an empty request ID (history then assigns a random one).
func SentinelRequestID(requestID string) string {
	if requestID == "" {
		return ""
	}
	return "schedule-sentinel:" + requestID
}

func generateRequestID(scheduler *Scheduler, backfillID string, nominal, actual time.Time) string {
	return schedulerinternal.GenerateRequestID(
		scheduler.NamespaceId,
		scheduler.ScheduleId,
		scheduler.ConflictToken,
		backfillID,
		nominal,
		actual,
	)
}

// serializeConflictToken serializes a conflict token as a byte slice.
func serializeConflictToken(conflictToken int64) []byte {
	token := make([]byte, 8)
	binary.LittleEndian.PutUint64(token, uint64(conflictToken))
	return token
}

// newTaggedLogger returns a logger tagged with the Scheduler's attributes.
func newTaggedLogger(baseLogger log.Logger, scheduler *Scheduler) log.Logger {
	return log.With(
		baseLogger,
		tag.WorkflowNamespace(scheduler.Namespace),
		tag.ScheduleID(scheduler.ScheduleId),
	)
}

// newTaggedMetricsHandler returns a metrics handler tagged with the Scheduler's namespace and backend.
func newTaggedMetricsHandler(baseHandler metrics.Handler, scheduler *Scheduler) metrics.Handler {
	return newNamespaceTaggedMetricsHandler(baseHandler, scheduler.Namespace)
}

// newNamespaceTaggedMetricsHandler carries the V1-compatible label set; see
// metrics.ScheduleSDKCompatTags.
func newNamespaceTaggedMetricsHandler(baseHandler metrics.Handler, namespace string) metrics.Handler {
	return baseHandler.WithTags(append(
		metrics.ScheduleSDKCompatTags(),
		metrics.NamespaceTag(namespace),
		metrics.StringTag(metrics.ScheduleBackendTag, metrics.ScheduleBackendChasm),
	)...)
}

// Outcomes for task-lifecycle counters (e.g. ScheduleIdleTask). Mutually
// exclusive: a given task run either fires (Validate=true, Execute ran) or is
// invalidated (Validate=false; reason tag explains why). "skipped" covers the
// arm side rather than a task run: a task that was deliberately not created
// because an equivalent one is already pending.
const (
	outcomeFired       = "fired"
	outcomeInvalidated = "invalidated"
	outcomeSkipped     = "skipped"
)

// reasonNone is the ReasonTag value emitted on the "fired" outcome. Prometheus
// binds a fixed label set to a metric name, so the fired and invalidated paths
// of a counter must carry the same labels; the invalidated path always sets a
// ReasonTag, so the fired path sets this sentinel to keep the label set
// identical.
const reasonNone metrics.ReasonString = "none"

// Outcomes and reasons for ScheduleCallbackReattach. not_found synthesizes a
// completion, so it is recorded distinctly from already_closed.
const (
	outcomeReattachAttached  = "attached"
	outcomeReattachCompleted = "completed"

	reasonReattachNotFound      metrics.ReasonString = "not_found"
	reasonReattachAlreadyClosed metrics.ReasonString = "already_closed"
)

// validateTaskHighWaterMark validates a component's lastProcessedTime against a
// task timestamp. A task is valid if its scheduled time is after the high water mark.
// Immediate tasks (zero scheduled time) are always valid since they execute inline.
func validateTaskHighWaterMark(
	lastProcessedTime *timestamppb.Timestamp,
	scheduledAt time.Time,
) (bool, error) {
	// Immediate tasks are always valid - they execute inline during the transaction.
	if scheduledAt.IsZero() {
		return true, nil
	}
	// If lastProcessedTime is not set, all scheduled tasks are valid.
	if lastProcessedTime == nil || (lastProcessedTime.GetSeconds() == 0 && lastProcessedTime.GetNanos() == 0) {
		return true, nil
	}
	// Scheduled tasks are valid if their time is after the high water mark.
	return scheduledAt.After(lastProcessedTime.AsTime()), nil
}

// jsonStringer wraps a proto.Message for lazy JSON serialization. Intended for
// debug logging structures.
type jsonStringer struct {
	proto.Message
}

func (j jsonStringer) String() string {
	json, _ := protojson.Marshal(j.Message)
	return string(json)
}
