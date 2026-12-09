# Workflow Task lease renewal

**Status:** Experimental on the `klassenq/speculative-execution` Server and SDK branches.
Not ready for general production rollout; see [Production readiness](#production-readiness).

## Purpose

A Workflow Task lease lets a worker keep a started Workflow Task open past its configured
start-to-close timeout, for example while running
[speculative Activities and Timers](https://github.com/temporalio/sdk-rust/blob/klassenq/speculative-execution/arch_docs/speculative_activities_and_timers.md).
The heartbeat shows that the worker can reach the Server, not that a particular Workflow Task
is making progress. The lease does not make that work durable. It does not change schedule-to-start,
Workflow Run, or Workflow Execution timeouts. It is not a separate
[Workflow Task type](./speculative-workflow-task.md).

See [Speculative Activities and Timers vs. Activity-driven Speculative Workflow Tasks](./workflow-progress-comparison.md)
for the difference between running work before it is durable and avoiding a Workflow Task
after an Activity result.

## High-level description

A Workflow Task lease lets History keep the same task attempt running past its normal
timeout, up to a hard cap.

An opted-in worker sends periodic heartbeats to Matching, which tracks worker liveness in
memory rather than renewing each Workflow Task separately. The SDK sends a heartbeat every
10 seconds by default, and each heartbeat keeps the worker's leases live for 15 seconds.
That liveness window is separate from the 5-minute worker registry TTL. History binds each
granted task to that worker and keeps the original timeout. When the timeout comes due,
History checks worker liveness and can defer the timeout without writing Workflow state
or replacing the timer.

When an event such as a Signal arrives during a leased Workflow Task, History
buffers it and sends a best-effort notification asking the worker to complete the task
after its current activation. The next Workflow Task delivers the buffered event. If the
event is still buffered at the next timeout check, History times out the current attempt
and schedules a replacement instead of extending the lease.

## Binding and renewal

This example uses a 10-second Workflow Task timeout and a 20-second speculative Timer.
Worker RPCs go through Frontend, omitted here to show which service owns each part of the lease.
In this example, History's first check runs just before the second heartbeat arrives.

```mermaid
sequenceDiagram
    participant W as SDK worker
    participant M as Matching
    participant H as History
    W->>M: Record the first worker heartbeat
    M-->>W: Acknowledge heartbeat
    W->>M: Poll with lease capability and worker identity
    M->>H: Start the Workflow Task
    Note over H: Bind the attempt and persist its original timeout
    H-->>M: Return task token and hard lease deadline
    M-->>W: Deliver the leased Workflow Task
    Note over W: Start a speculative Timer
    Note over H: Original timeout becomes due at 10 seconds
    H->>M: Look up worker lease expiration
    M-->>H: Return the first heartbeat's expiry at about 15 seconds
    Note over H: Park the original timeout until that expiry without a write
    W->>M: Record the next worker heartbeat at about 10 seconds
    H->>M: Recheck at about 15 seconds
    M-->>H: Return the renewed lease expiring at about 25 seconds
    Note over H: Park the same timeout again
    Note over W: Timer fires at 20 seconds
    W->>H: Complete the task with the Timer events
    Note over H: Commit history and retire the parked check
    H-->>W: Acknowledge completion
```

1. **The worker opts in** with `use_workflow_task_lease`. Its poll advertises
   `supports_workflow_task_leases` and includes its instance key and control queue. If the
   namespace supports worker heartbeats and commands, Rust Core starts the control poller and
   waits for an acknowledged worker heartbeat before polling for Workflow Tasks over the network.
   If startup takes longer than five seconds, Core can poll without requesting a lease. The wait
   does not block eager Workflow Tasks.
2. **History binds the started attempt.** Frontend strips the lease request unless
   `frontend.WorkerHeartbeatsEnabled` and `frontend.WorkerCommandsEnabled` allow it. History
   also requires `history.workflowTaskLeasesEnabled` (default `true`), a worker instance key,
   and a control queue. History records the worker key and the vector clock used in the
   attempt's task token. History returns `workflow_task_lease_enabled` and
   `workflow_task_lease_deadline` for that attempt. Core extends its budget only when it
   receives both. Otherwise it uses the configured Workflow Task timeout and ordinary
   Workflow Task heartbeating, including on older Servers.
   An inline successor can inherit the binding only while new grants are enabled. Disabling new
   grants leaves existing bindings intact. The initial eager-start Workflow Task is unleased.
3. **Matching renews worker liveness, not individual tasks.** `RecordWorkerHeartbeat` refreshes
   the in-memory registry entry for the namespace and worker instance key. The lease expires
   `matching.workflowTaskLeaseTimeout` (default `15s`) after Matching received the last heartbeat.
   The separate `matching.workerRegistryEntryTTL` (default `5m`) controls entry retention.
   A heartbeat carries no Workflow Task token list and does not write workflow mutable state.
   Core batches worker heartbeats by namespace on a connection; the same heartbeat covers every
   task bound to that worker. Rust and Python default to a `10s` heartbeat interval. The first
   acknowledgment is a startup gate, not an ongoing check of lease freshness.

`RecordWorkerHeartbeat` does not complete or replace a Workflow Task. A **Workflow Task
heartbeat**, by contrast, completes the current task and requests a successor. Core can use
that path when it needs to checkpoint while a Local Activity is still running.

## When History checks the lease

History schedules the original start-to-close timeout at the earlier of the configured Workflow
Task deadline and the hard lease cap. For a bound attempt, the cap is measured from its start
using `history.workflowTaskMaxLeaseDuration` (default `10m`, configurable per namespace).
With a nonpositive cap, History rejects completion immediately but still relies on the timeout
executor to retry the attempt. The Server reads the current cap at each check. Changing it
does not move a timer already scheduled or parked.

When the timeout comes due, History checks worker liveness using the namespace and worker
instance key recorded on the timeout task. On a cache miss it sends `DescribeWorker` with
`check_workflow_task_lease` to the Matching host that owns the namespace's worker registry.
All shards on a History host share a single in-flight lookup per worker in a namespace. Each
caller can stop waiting independently; the shared RPC keeps its own bounded deadline.

The shards also share a bounded cache of live replies. A reply is reusable until
the earlier of `history.workflowTaskLeaseCacheTTL` (default `1s`) and the expiration Matching
returned. Missing, expired, recovering, or failed lookups are not cached. Set the TTL to `0`
and restart History to disable caching without disabling in-flight sharing.

History makes the lookup before taking the workflow lock, then checks that the attempt is
still current and eligible for deferral. A hit uses the original worker lease expiration;
it does not renew the lease or change the Workflow Task's hard cap. If Matching evicts the
worker while a cached reply is still reusable, a hit can defer the task until that previously
observed expiration.

```mermaid
flowchart TD
    Due["Leased timeout becomes due"] --> Lookup["Check cached liveness or call Matching outside the workflow lock"]
    Lookup --> Current{"Still the same attempt?"}
    Current -->|"No"| Ignore["Ignore the stale timeout"]
    Current -->|"Yes"| Eligible{"Same binding, below cap, and no buffered work?"}
    Eligible -->|"No"| Timeout["Record the timeout and schedule a replacement"]
    Eligible -->|"Yes"| Expired{"Worker expired or missing outside recovery?"}
    Expired -->|"Yes"| Timeout
    Expired -->|"No"| Reply{"Live lease or active recovery window?"}
    Reply -->|"Yes"| AtDeadline["Use the lease expiry or recovery deadline"]
    Reply -->|"No"| Soon["Failed lookup or late reply: schedule a short recheck"]
    AtDeadline --> Park["Recheck at the earlier of that time and the hard cap"]
    Soon --> Park
    Park --> Due
```

The hard cap is a completion fence, not a guarantee that a replacement starts on time.
History can reject the old token at the cap while the timeout still waits for a timer queue
slot or a Matching lookup.

### Matching registry recovery

A missing worker after a Matching restart or a namespace ownership move does not prove the
worker died. `matching.workerRegistryLeaseStartupGracePeriod` (`25s` by default) is the time
from process startup or from when the host acquired that namespace's worker-registry routing
key. At the default `10s` heartbeat cadence, the window leaves time for one missed heartbeat
and about `5s` of slack. Keep a longer window if lease-enabled workers still use a slower
heartbeat cadence during rollout. Changing the setting requires restarting Matching.

Matching retains a bounded history of recent routing changes to determine when the key moved,
including during a gradual drain. Unrelated membership changes and repeated lookups do not
renew the window. If extreme churn evicts the history needed to establish a move, Matching
does not infer a new window from the oldest record it still has.

If History routes a lease lookup to a host that does not yet see itself as the owner, an
absent or expired entry is inconclusive. History rechecks rather than timing out the attempt
while membership converges.

A missing entry during grace returns `worker_lease_recovery_deadline` to History, not a live
lease expiration. An expired heartbeat from before an ownership move also qualifies, but an
expired heartbeat received on the current owner after the move does not. Public worker lookups
are unchanged. A heartbeat received during the window restores the worker's normal lease
immediately, but that heartbeat must still be fresh when History rechecks. The recovery window
does not extend a recovered heartbeat's 15-second default liveness. If the worker is still missing
or its lease has expired when History rechecks after the window, History times out the task.
A grace reply that arrives after its deadline still requires a fresh lookup; it is not proof
of expiry.

Here, Matching B has already been running past its startup grace. The ownership move starts
a window for this namespace only. The example assumes the hard cap is still ahead and no
external work is buffered.

```mermaid
sequenceDiagram
    participant W as SDK worker
    participant A as Matching A
    participant B as Matching B
    participant H as History
    W->>A: Record worker heartbeat before the move
    Note over A,B: Registry routing for the namespace moves from A to B
    H->>B: Check worker lease
    B-->>H: Worker missing with a fixed recovery deadline
    Note over H: Keep the original timeout pending
    alt Worker resumes regular heartbeats before grace expires
        W->>B: Record a heartbeat that is still fresh at the recheck
        H->>B: Recheck at the recovery deadline
        B-->>H: Return live worker lease
        Note over H: Keep the original attempt running
    else No heartbeat before the recovery deadline
        H->>B: Recheck at the recovery deadline
        B-->>H: Worker still missing and grace has expired
        Note over H: Time out the attempt and schedule a replacement
    end
```

During recovery, History reuses the original timer and schedules its recheck no later than
the hard cap. A failed lookup is rechecked in five seconds; an already elapsed recovery
reply is rechecked in one second. Both intervals are capped by the time left until the hard
cap. Lookup failures do not count as timer execution failures that could send the only
durable timeout to the dead-letter queue. Neither recovery nor RPC errors override the hard
cap or buffered work.

### History recovery

If History restarts or a shard moves, the in-memory recheck is lost. For a normal Workflow
Task, the shard owner reloads the original timeout from persistence and checks the worker's
current lease with Matching.

## Persistence and shard movement

| Operation | Persistence behavior |
| --- | --- |
| Worker heartbeat | Matching updates its in-memory registry. No Workflow Task write. |
| Starting a normal Workflow Task | History persists the original timeout task as part of the existing start transaction. |
| Deferred lease check | History keeps that timer durable and unacknowledged, and parks its executable in the in-memory rescheduler. No mutable-state update, history event, or replacement timer insert. |
| Durable update ends or supersedes the attempt | History retires the matching parked check after commit. The ordinary queue checkpoint can reclaim the original row without waiting for the next lease check. |

For a Server-side speculative Workflow Task, the timeout is already in an in-memory queue.
A deferred check schedules its next timeout there instead of parking a durable timer.

## Worker command queue

The worker polls a separate [Nexus control queue](./worker-commands.md), which History
records when it grants the lease. When a Signal or other input is waiting behind the
leased Workflow Task, History sends a best-effort `WorkflowTaskNotification` through
Matching to that queue, with the task token for the current attempt. If the token matches
the worker's active task, the worker lets any current activation finish, then completes
the task early so the next Workflow Task can process the input. A notification that
invalidates the attempt instead tells the worker to discard it without completing it.

## External work and failure modes

- Buffered events and new Updates can enqueue a durable outbound command. A consistent
  Query dispatches without writing history. This notification path only applies to leased
  Workflow Tasks.
- Buffered work does not reschedule an already parked check. If the notification does not reach
  the current attempt, work can wait until the worker completes or the existing check wakes.
  If events, a Query, or outgoing Update messages are still buffered then, History times out
  the attempt rather than extending it.
- A worker crash stops heartbeats. History can still wait until the last recorded heartbeat
  expires or the cap is reached. At the default cadence, the lease typically expires
  `5–15s` after the crash. History still has to process the timeout; the original
  start-to-close timeout and timer queue delay can make recovery take longer. A cold Matching
  restart or ownership move gives a worker a separate, bounded chance to re-register.
  An eviction outside the recovery window can still cause an earlier retry. Neither grace
  nor renewal makes uncommitted speculative results durable.
- Compared with repeated Workflow Task heartbeats, a lease avoids the persistence writes
  for completing the current task and starting a successor each time. One worker heartbeat
  covers all of that worker's leases. Nearby checks on the same History host can reuse a
  live reply or share one in-flight RPC.
  The open task still uses a worker slot, and its parked timeout counts toward timer queue
  capacity.

## Production readiness

- **Coordinate heartbeat and timeout settings.** Upgrade lease-enabled workers before
  switching to the `15s` lease timeout, or keep `matching.workflowTaskLeaseTimeout` above
  the longest heartbeat interval in use until the upgrade is complete. At the `10s` cadence,
  a single missed heartbeat can let a `15s` lease expire. Keep the registry entry TTL longer
  than the lease timeout so eviction does not shorten the lease.
- **Allow for clock skew and config changes.** Core uses the wall-clock deadline
  advertised at dispatch. A worker clock that trails History or a reduction of the cap
  during an active lease can still result in a rejected completion. Monitor timeouts
  and use `history.workflowTaskLeasesEnabled` to stop new grants before lowering the cap.
- **Bound completion size.** An optional journal entry limit is not a byte limit. A burst of
  speculative results can make a single checkpoint too large even when each payload would
  be accepted on its own. The ordered completion does not support pagination, and History
  can terminate the Workflow after a gRPC message-too-large failure. A production implementation
  needs an encoded byte budget and a tested fallback for results that do not fit.
- **Set and test a recovery target.** Measure from worker death to the replacement task
  starting, not just to lease expiry. Include the initial timeout and timer queue delay.
  Test Matching restarts and ownership moves separately: the `25s` recovery grace can make
  failover take longer than the normal liveness timeout. Also measure recovery when a control
  command is lost or the worker is alive but its Workflow activation is hung.
- **Use the namespace switch to stop new grants.** Set `history.workflowTaskLeasesEnabled`
  to `false`, then drain existing leased work before disabling the heartbeat/control
  capabilities or rolling back the Server. The switch does not revoke active leases, and
  shrinking the cap does not immediately wake parked timeouts.
- **Canary before scaling up.** Compare Workflow Task timeout/retry rates, Signal/Update/Query
  latency, worker slot saturation, and unrelated Timer dispatch latency against a non-leased
  cohort. Track Matching lookup errors and registry eviction, as well as timer queue pending
  counts. Add metrics for grants, lease checks by outcome, parked check age, and notifications
  that matched the current attempt before relying on this feature at scale.

## Open questions

- **Recovery targets.** How quickly should a replacement Workflow Task start after a worker
  dies, after Matching restarts or changes owners, or when the worker is alive but the
  Workflow activation is hung?
- **Heartbeat defaults.** Is a `15s` lease timeout at a `10s` heartbeat cadence worth the
  faster crash recovery, or should the default tolerate one missed heartbeat? Is the `25s`
  Matching recovery window enough during real failovers?
- **Cost under load.** Compared with repeated Workflow Task heartbeats, do leases save enough
  persistence work to justify the extra Matching lookups? Do bursts of lease checks delay
  unrelated Timers or replacement tasks enough to warrant coalescing lookups per worker?
- **Buffered input latency.** How long can a Signal, Update, or Query wait if a checkpoint
  notification arrives too early or is lost? Is the next lease check a good enough fallback?
- **Oversized checkpoints.** What byte budget should Core enforce, and how should it commit
  ordered speculative results that do not fit in one completion?
- **Mixed-version rollout.** Can we rely on upgrading workers before shortening the lease
  timeout, or should lease grants account for the worker's heartbeat cadence?

## Verification

The [Server integration tests](../../tests/workflow_task_lease_query_test.go) cover
deadline delivery, timer row survival through shard reload and the hard cap, reclamation
after durable completion both with and without shard reload, and notification for a
buffered Query. They also drop the History response after a successful commit and verify
that a retry cannot apply the checkpoint twice. The
[recovery tests](../../tests/workflow_task_lease_recovery_test.go) cover worker lease expiry
while the worker is still listed in the registry,
a worker that never reappears during startup, and missing, unavailable, or timed-out Matching
lookups. They verify that a replacement worker can complete and the stale token cannot, even
with a one-attempt timer DLQ threshold. The shard reload tests also use a cold Matching registry
and re-register the worker on both sides of History's recheck, including a heartbeat whose
response is lost after Matching updates the registry.
The [timer executor tests](../../service/history/timer_queue_active_task_executor_test.go)
cover decisions to defer or time out. The Rust integration cases named `workflow_task_lease_*`
exercise the worker side, including lease duration, early checkpoints, and invalidation.
See the [development guide](../development/speculative-activities-and-timers.md) for branch and test setup.

A local test with the default settings kept a leased Workflow Task open across three Python
worker heartbeats, then killed the worker. A replacement task started 14.88 seconds after the
kill, while the dead worker was still listed in the registry. This is a local observation, not
a bound on failover latency.

The [membership unit tests](../../common/membership/ringpop/ownership_history_test.go) verify
that grace starts when an individual key moves, not when a drain is announced or an unrelated
member changes. [Matching tests](../../service/matching/handler_workflow_task_lease_test.go)
cover missing workers and expired entries from before and after the move. A local
two-Matching-process test also drained the original owner while History stayed up and lease
checks were parked. The new owner was already past startup grace. A worker that returned after
History's first recheck kept its original attempt; a worker that never returned was retried after
ownership grace elapsed.

A separate local two-host probe verified the `25s` default directly through Matching lease
lookups. Both cold hosts reported startup grace. After that grace expired, moving a registry
key started a new window on its new owner. Repeated lookups kept the same deadline, an
unmoved key got no grace, and the missing worker returned Not Found after the deadline.

Remaining coverage before rollout:

- A burst near the completion request size limit makes forward progress.
- Automate the warm Matching ownership-move test in a multi-host harness.
- An external notification arriving before poll delivery, being dropped after the first check,
  or arriving twice still leaves buffered work with a tested latency bound and does not affect
  a successor. Include control-queue changes during client replacement.
- Mixed-version rollout and rollback, global namespace failover, and time-skipped workflows
  cover durable and in-memory timeout paths separately.
- A hot shard near the timer queue's pending limit still dispatches unrelated Timers on time
  while many leases are parked, wake together, or retire after concurrent completions.
