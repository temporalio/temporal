package matching

import (
	"context"
	"sync"
	"time"

	otellog "go.opentelemetry.io/otel/log"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/goro"
	"go.temporal.io/server/common/wideevents"
)

const sessionWorkerQueueDrainEventInterval = time.Minute

// sessionWorkerQueueDrainEvents emits the wide events of one drain. The periodic events come from their own goroutine,
// so a slow unbind does not make a live drain look lost.
type sessionWorkerQueueDrainEvents struct {
	logger         otellog.Logger
	tasksRemaining func() int64
	emitter        *goro.Handle

	lock    sync.Mutex
	payload wideevents.SessionWorkerQueueDrainPayload // progress so far; protected by lock
}

func startSessionWorkerQueueDrainEvents(
	logger otellog.Logger,
	payload wideevents.SessionWorkerQueueDrainPayload,
	tasksRemaining func() int64,
) *sessionWorkerQueueDrainEvents {
	d := &sessionWorkerQueueDrainEvents{
		logger:         logger,
		tasksRemaining: tasksRemaining,
		payload:        payload,
	}
	d.emitter = goro.NewHandle(context.Background()).Go(func(ctx context.Context) error {
		// Emitted here because counting the remaining tasks can wait for persistence.
		d.emit(payload, wideevents.SessionWorkerQueueDrainStarted)
		d.emitPeriodically(ctx)
		return nil
	})
	return d
}

// recordUnbind records History's answer for one backlog task.
func (d *sessionWorkerQueueDrainEvents) recordUnbind(ctx context.Context, task *persistencespb.AllocatedTaskInfo, err error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	switch {
	case unbindDropsTask(err):
		d.payload.TasksDrained++
		d.payload.LastError = nil
	case ctx.Err() != nil:
		// The queue is closing, so this error says nothing about the workflow.
	default:
		d.payload.LastError = err
		d.payload.LastErrorWorkflowID = task.GetData().GetWorkflowId()
		d.payload.LastErrorRunID = task.GetData().GetRunId()
	}
}

// finish emits the final event. No event of this drain follows it.
func (d *sessionWorkerQueueDrainEvents) finish(tqCtx context.Context, maxRate float64, drained bool) {
	d.emitter.Cancel()
	<-d.emitter.Done()

	payload := d.progress()
	if drained {
		d.emit(payload, wideevents.SessionWorkerQueueDrainCompleted)
		return
	}
	switch {
	case unbindStopsDrain(payload.LastError):
		payload.StopReason = wideevents.SessionWorkerQueueDrainStopNamespaceNotActive
	case tqCtx.Err() != nil:
		payload.StopReason = wideevents.SessionWorkerQueueDrainStopUnloaded
	case maxRate <= 0:
		payload.StopReason = wideevents.SessionWorkerQueueDrainStopZeroRate
	default:
		payload.StopReason = wideevents.SessionWorkerQueueDrainStopOther
	}
	d.emit(payload, wideevents.SessionWorkerQueueDrainStopped)
}

func (d *sessionWorkerQueueDrainEvents) emitPeriodically(ctx context.Context) {
	ticker := time.NewTicker(sessionWorkerQueueDrainEventInterval)
	defer ticker.Stop()
	var previouslyDrained int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		payload := d.progress()
		status := wideevents.SessionWorkerQueueDrainRunning
		if payload.LastError != nil && payload.TasksDrained == previouslyDrained {
			status = wideevents.SessionWorkerQueueDrainBlocked
		}
		previouslyDrained = payload.TasksDrained
		d.emit(payload, status)
	}
}

func (d *sessionWorkerQueueDrainEvents) progress() wideevents.SessionWorkerQueueDrainPayload {
	d.lock.Lock()
	defer d.lock.Unlock()
	return d.payload
}

func (d *sessionWorkerQueueDrainEvents) emit(payload wideevents.SessionWorkerQueueDrainPayload, status string) {
	payload.Status = status
	payload.TasksRemaining = d.tasksRemaining()
	wideevents.Emit(d.logger, payload)
}
