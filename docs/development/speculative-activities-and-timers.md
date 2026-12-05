# Developing speculative Activities and Timers

The Server branch pins the generated Go API bindings in `go.mod`. Go downloads them
automatically; you don't need a separate API checkout or a Go workspace to build and run the Server.

### Run a local Server for Python

Clone the Server branch:

```sh
git clone --branch klassenq/speculative-execution https://github.com/temporalio/temporal.git
cd temporal
```

Add these keys to `config/dynamicconfig/development-sql.yaml`:

```yaml
frontend.WorkerHeartbeatsEnabled:
  - value: true
frontend.WorkerCommandsEnabled:
  - value: true
```

Build and start the in-memory SQLite Server:

```sh
CGO_ENABLED=0 go build -o temporal-server ./cmd/server
./temporal-server --config-file config/development-sqlite.yaml --allow-no-auth start
```

In another terminal, register the namespace if it doesn't already exist:

```sh
temporal operator namespace create --address 127.0.0.1:7233 --tls=false --namespace default --retention 1d
```

Follow the [Python quick start](https://github.com/temporalio/sdk-python/blob/klassenq/speculative-execution/SPECULATIVE_EXECUTION.md) to run a Workflow against this Server.

An ordinary Activity or Timer that runs on the worker before the Workflow Task commits is
**speculative**. Local Activities are the separate, marker-based SDK feature. When a checkpoint
leaves the Workflow open, History adopts a running speculative Activity and takes over any
pending speculative Timer. After that, the Activity is adopted and the Timer is Server-owned.

## Namespace rollout controls

Both settings default to `true` and can be turned off independently:

```yaml
history.workflowTaskLeasesEnabled:
  - value: false
    constraints: { namespace: example }
frontend.speculativeExecutionEnabled:
  - value: false
    constraints: { namespace: example }
```

Disabling leases stops new grants, including inline successors, without revoking existing grants
or disabling worker heartbeats or commands. Enabling leases still requires worker opt-in and the
worker heartbeat and command capabilities above.

Disabling speculation tells compatible workers not to start speculative Activities or Timers or
defer eligible commands on newly delivered Workflow Tasks. Even with speculation enabled,
cancellations of recorded Timers and Activities and Update acceptance and completion require
the worker to opt in with `defer_server_commands_during_speculation`. No lease is required.
Already dispatched tasks can still finish and checkpoint. The setting does not change the
selected history format, replay, or handoff of work already performed.
Workers from before this setting was introduced ignore the signal; upgrade them before using it
as a rollout control.

## Workflow Task leases

See the [Workflow Task lease renewal design](../architecture/workflow-task-lease-renewal.md)
for the lease protocol, timer queue behavior, and recovery guarantees.

Set `use_workflow_task_lease` on the worker, not when starting a Workflow. The Server grants the lease on each eligible polled task and reports the grant on the task itself. If there is no grant, the worker uses the configured Workflow Task timeout and normal Workflow Task heartbeating. Inline successors can inherit the binding; the initial eager-start task is unleased.

The worker sends its normal `RecordWorkerHeartbeat` with its instance key, not a list of Workflow Task tokens. A worker must heartbeat before its first leased attempt reaches the configured Workflow Task deadline. Matching measures the lease from heartbeat receipt using the worker registry TTL. If the lease is still live at the configured deadline, History checks again at the earlier of worker lease expiry and the Workflow Task lease cap. If the lease is gone, the attempt follows the normal timeout and retry path. Worker lease state is in-memory in Matching; a registry restart or eviction can force a retry.

For a normal Workflow Task, History defers the original timeout task in memory without updating workflow mutable state or inserting a replacement task. When a durable update ends that attempt, History retires the parked check and the next timer queue checkpoint can reclaim it. If the shard unloads first, the new owner reloads the original task and checks the current lease.

`history.workflowTaskMaxLeaseDuration` defaults to `10m` and can be overridden per namespace. The limit is measured from the start of each leased attempt. Heartbeats cannot extend an attempt past it, and a completion at or after the deadline is rejected even if the timeout task has not run. This does not change the timeout of an unleased Workflow Task.

History sends attempt-scoped notifications on the worker control queue for external input or invalidation. A consistent Query buffered behind a leased task also triggers a notification, without writing workflow history. If a notification does not lead to completion and work is still buffered at the next timeout check, History can time out the task so the work is not blocked indefinitely. Workflow Run and Workflow Execution timeouts are unchanged.

## Workflow Task command boundaries

Rust Local Activity result markers, patch markers, Memo upserts, and Search Attribute upserts can be recorded alongside speculative work without forcing a checkpoint. They retain their order relative to speculative results and are validated and persisted by History when the Workflow Task completes. A command that requires Server execution, such as starting a Child Workflow, completes the current Workflow Task normally and is sent in the same request as any speculative work already performed.

Use matching SDK and Server builds: older handoff Server builds do not accept all of these commands before the ordered completion boundary. See the [SDK design](https://github.com/temporalio/sdk-rust/blob/klassenq/speculative-execution/arch_docs/speculative_activities_and_timers.md) for Timer handoff and the limits on mixing Local Activities with speculative work.

## Speculative Activity retries

Before handoff, Core uses its built-in defaults for omitted retry policy fields; it cannot
read namespace-configured retry defaults. Set a retry policy explicitly to use different
values during speculation. Core stops retries that would be scheduled after Schedule-to-Close
and matches non-retryable error types exactly, as History does. After handoff, History
handles subsequent failures through the normal Activity retry path.

## Speculative Activity cancellation after handoff

When History adopts a running speculative Activity, the same attempt keeps running on the same worker. History records the worker's control queue if one was advertised. With `system.enableCancelActivityWorkerCommand` enabled for the namespace, History can send cancellation on that queue without waiting for an Activity heartbeat. Core maps the Server-issued token in the cancel command back to the local attempt. If push is unavailable, the attempt can still learn about cancellation on its next Activity heartbeat.

### Test push cancellation

Run a Server built from this branch. Add these settings to its dynamic config:

```yaml
frontend.WorkerHeartbeatsEnabled:
  - value: true
frontend.WorkerCommandsEnabled:
  - value: true
system.enableCancelActivityWorkerCommand:
  - value: true
```

From the matching `sdk-rust` checkout, point the integration runner at that Server's gRPC endpoint:

```sh
TEMPORAL_SERVICE_ADDRESS=http://127.0.0.1:7233 \
  cargo integ-test --server-kind external speculative_activity_can_be_canceled_on_a_later_workflow_task
```

The `push` case waits for handoff before requesting cancellation from a later Workflow Task. It verifies that the running Activity acknowledges cancellation without sending any Activity heartbeats. Worker heartbeats remain enabled to receive control commands and maintain the Workflow Task lease.
