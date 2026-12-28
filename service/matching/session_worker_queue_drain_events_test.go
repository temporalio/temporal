package matching

import (
	"context"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/wideevents"
)

func readDrainEvent(t *testing.T, logger *captureEventLogger) map[string]any {
	t.Helper()
	return drainEventFields(t, await.Rcv(t, logger.records))
}

func drainEventFields(t *testing.T, record otellog.Record) map[string]any {
	t.Helper()
	require.Equal(t, "session_worker_queue_drain", record.EventName())
	fields := make(map[string]any)
	record.WalkAttributes(func(attr attribute.KeyValue) bool {
		if attr.Value.Type() == attribute.INT64 {
			fields[string(attr.Key)] = attr.Value.AsInt64()
		} else {
			fields[string(attr.Key)] = attr.Value.AsString()
		}
		return true
	})
	return fields
}

func TestSessionWorkerQueueDrainEvents(t *testing.T) {
	task := &persistencespb.AllocatedTaskInfo{Data: &persistencespb.TaskInfo{WorkflowId: "wf", RunId: "run"}}
	unavailable := serviceerror.NewUnavailable("history is down")
	notActive := serviceerror.NewNamespaceNotActive("ns", "standby", "active")

	event := func(status string, drained int64, extra map[string]any) map[string]any {
		fields := map[string]any{
			"namespace": "ns", "task_queue": "tq", "worker_instance_key": "worker", "task_type": "Workflow",
			"drain_id": "drain", "status": status, "tasks_drained": drained, "tasks_remaining": int64(7),
		}
		maps.Copy(fields, extra)
		return fields
	}
	failed := func(err error) map[string]any {
		return map[string]any{"last_error": err.Error(), "last_error_workflow_id": "wf", "last_error_run_id": "run"}
	}
	// next returns the only event emitted since the last call.
	next := func(t *testing.T, logger *captureEventLogger) map[string]any {
		t.Helper()
		synctest.Wait()
		require.Len(t, logger.records, 1)
		return drainEventFields(t, <-logger.records)
	}
	start := func(t *testing.T) (*sessionWorkerQueueDrainEvents, *captureEventLogger) {
		logger := &captureEventLogger{records: make(chan otellog.Record, 10)}
		events := startSessionWorkerQueueDrainEvents(logger, wideevents.SessionWorkerQueueDrainPayload{
			Namespace: "ns", TaskQueue: "tq", WorkerInstanceKey: "worker", TaskType: "Workflow", DrainID: "drain",
		}, func() int64 { return 7 })
		require.Equal(t, event("started", 0, nil), next(t, logger))
		return events, logger
	}

	t.Run("progress", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			events, logger := start(t)
			tick := func() map[string]any {
				time.Sleep(sessionWorkerQueueDrainEventInterval) //nolint:forbidigo // synctest time
				return next(t, logger)
			}

			events.recordUnbind(t.Context(), task, nil)
			require.Equal(t, event("running", 1, nil), tick())

			// Some tasks were drained since the previous event, so a failing unbind is not a block yet.
			events.recordUnbind(t.Context(), task, serviceerror.NewNotFound("workflow is gone"))
			events.recordUnbind(t.Context(), task, unavailable)
			require.Equal(t, event("running", 2, failed(unavailable)), tick())
			require.Equal(t, event("blocked", 2, failed(unavailable)), tick())

			events.recordUnbind(t.Context(), task, nil)
			require.Equal(t, event("running", 3, nil), tick())

			events.finish(t.Context(), 100, true)
			require.Equal(t, event("completed", 3, nil), next(t, logger))
			time.Sleep(2 * sessionWorkerQueueDrainEventInterval) //nolint:forbidigo // synctest time
			require.Empty(t, logger.records, "no event follows the final one")
		})
	})

	closed, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name       string
		tqCtx      context.Context
		maxRate    float64
		unbindErr  error
		stopReason string
		want       map[string]any
	}{
		{name: "namespace not active", tqCtx: t.Context(), maxRate: 100, unbindErr: notActive, stopReason: "namespace_not_active", want: failed(notActive)},
		{name: "queue unloaded", tqCtx: closed, maxRate: 100, unbindErr: context.Canceled, stopReason: "queue_unloaded", want: map[string]any{}},
		{name: "zero drain rate", tqCtx: t.Context(), stopReason: "zero_drain_rate", want: map[string]any{}},
		{name: "other", tqCtx: t.Context(), maxRate: 100, stopReason: "other", want: map[string]any{}},
	} {
		t.Run("stopped/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				events, logger := start(t)
				if tc.unbindErr != nil {
					events.recordUnbind(tc.tqCtx, task, tc.unbindErr)
				}
				events.finish(tc.tqCtx, tc.maxRate, false)
				tc.want["stop_reason"] = tc.stopReason
				require.Equal(t, event("stopped", 0, tc.want), next(t, logger))
			})
		})
	}
}
