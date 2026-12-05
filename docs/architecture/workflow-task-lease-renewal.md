# Workflow Task lease renewal

**Status:** Experimental, implemented on the matching SDK and Server handoff branches.

## Purpose

A Workflow Task lease lets a worker keep a started Workflow Task open past its configured
start-to-close timeout while it can still make progress, for example while running
[speculative Activities and Timers](https://github.com/temporalio/sdk-rust/blob/klassenq/local-execution-sdk/arch_docs/speculative_activities_and_timers.md).
The lease does not make that work durable. It does not change schedule-to-start, Workflow Run,
or Workflow Execution timeouts. It is not a separate [Workflow Task type](./speculative-workflow-task.md).

## Binding and renewal

1. **The worker opts in.** Its poll advertises `supports_workflow_task_leases` and includes its
   instance key and control queue. If the namespace supports worker heartbeats and commands,
   Rust Core starts the control poller and waits for an acknowledged worker heartbeat before
   its first Workflow Task poll. This wait is bounded; if startup stalls, Core can poll
   without requesting a lease. Applications do not need a warm-up Workflow.
2. **History binds the started attempt.** The namespace must enable worker heartbeats, worker
   commands, and `history.workflowTaskLeasesEnabled` (default `true`). History stores the
   binding and returns `workflow_task_lease_enabled` for that
   attempt. Core uses a lease only when this field is true. Otherwise it uses the configured
   Workflow Task timeout and ordinary Workflow Task heartbeating, including on older Servers.
   An inline successor can inherit the binding only while new grants are enabled. Disabling new
   grants leaves existing bindings intact. The initial eager-start Workflow Task is unleased.
3. **Matching renews worker liveness, not individual tasks.** `RecordWorkerHeartbeat` refreshes
   the in-memory registry entry for the namespace and worker instance key. Expiration is the
   last heartbeat receipt time plus `matching.workerRegistryEntryTTL` (default `5m`). A heartbeat
   carries no Workflow Task token list and does not write workflow mutable state. Core batches
   worker heartbeats by namespace; the same heartbeat covers every task bound to that worker.

## When History checks the lease

History creates the original start-to-close timeout at the earlier of the configured Workflow
Task deadline and the hard lease cap. For a bound attempt, the cap is measured from its start
using `history.workflowTaskMaxLeaseDuration` (default `10m`, configurable per namespace).
Nonpositive values expire leased attempts immediately. History also rejects a completion at or
after the cap, even if the timer executor has not processed the timeout. Worker registry expiration
is checked by the timeout executor, not by the completion RPC. Core can checkpoint sooner using
its own duration or event-count limit; those settings do not change the Server cap.

When the original timeout becomes due, History looks up the current worker expiration in
Matching outside the workflow lock. Under the lock it verifies that the timer still matches the
current attempt and that the binding is unchanged. If the lease and cap both have time remaining
and no external work is buffered, the executor defers the check until the earlier of the
**current worker lease expiration** and the **hard cap**. This wake-up is a check, not a decision
to time out: a later check reads Matching again, so a heartbeat received in the meantime can
extend the wait without changing the original timer.

For example, a task with a 10-second timeout that is waiting on a 20-second speculative Timer
gets a lease check at 10 seconds. If the worker has a live lease and there is no buffered
external work, History leaves the task running. The worker can checkpoint at 20 seconds without
waiting for the deferred check to wake up.

An expired or missing registry entry, reaching the cap, or buffered external work at the
timeout check takes the normal timeout and retry path for the current attempt. A stale check for
an already-ended attempt has no effect. Other Matching errors are retried if the task is
otherwise eligible to defer; an unavailable lookup is not proof that the worker is dead, and
it cannot override the hard cap.

## Persistence and shard movement

| Operation | Persistence behavior |
| --- | --- |
| Worker heartbeat | Matching updates its in-memory registry. No Workflow Task write. |
| Starting a normal Workflow Task | History persists the original timeout task as part of the existing start transaction. |
| Healthy lease check | History keeps that timer durable and unacknowledged, and parks its executable in the in-memory rescheduler. No mutable-state update, history event, or replacement timer insert. |
| Durable update ends or supersedes the attempt | History retires the matching parked check after commit. The ordinary queue checkpoint can reclaim the original row without waiting for the next lease check. |
| Shard unload or History restart | The parked wake-up is lost. The new owner can reload the original unacknowledged timer and check the current worker lease. |

For a Server-side speculative Workflow Task, the timeout is already in an in-memory queue.
A healthy check schedules its next timeout there instead of parking a durable timer.

## External work and failure modes

- History uses [worker commands](./worker-commands.md) to notify the exact started attempt
  about buffered external work or invalidation. A notification can prompt Core to checkpoint
  early. A consistent Query buffered behind a lease can send this notification without writing
  history. If events, a Query, or outgoing Update messages are still buffered at the next timeout
  check, History does not extend the attempt.
- A worker crash stops heartbeats. History can still wait until the last recorded heartbeat
  expires or the cap is reached. A Matching process restart or eviction can lose the registry
  entry earlier and cause a Workflow Task retry.
- A lease is not a reservation free of resource costs. History still does a Matching lookup at
  each check, parked timers count toward the timer queue's pending capacity until retired, and
  the worker holds the Workflow Task slot. Queue saturation and unrelated Timer latency under
  many simultaneous leases remain rollout concerns.

## Verification

The [Server integration tests](../../tests/workflow_task_lease_query_test.go) cover the original
timer row surviving shard reload through lease expiry, reclamation after durable completion
both with and without shard reload, and notification for a buffered Query.
The [timer executor tests](../../service/history/timer_queue_active_task_executor_test.go)
cover decisions to defer or time out. The Rust integration cases named `workflow_task_lease_*`
exercise the worker side, including lease duration, early checkpoints, and invalidation.
See the [development guide](../development/speculative-activities-and-timers.md) for branch and test setup.
