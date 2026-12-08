# Developing speculative Activities and Timers

The Server branch pins the generated Go API bindings in `go.mod`. You don't need a
separate API checkout or Go workspace overlay.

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

To try the Activity-driven mode, also [enable progress commits for the namespace](#activity-driven-speculative-workflow-tasks).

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
for diagrams of lease negotiation, the timeout decision, and recovery when Matching ownership moves.

Set `use_workflow_task_lease` on the worker, not when starting a Workflow. History
advertises the per-task deadline from `history.workflowTaskMaxLeaseDuration` (default
`10m`). Core checkpoints before it. Set `max_workflow_task_lease_duration` if the
worker should checkpoint even sooner.

Only granted tasks use a lease. The initial eager-start task is unleased, and any
task without a grant keeps the normal Workflow Task timeout and heartbeating.

## Activity-driven Speculative Workflow Tasks

Enable progress commits for the test namespace in `config/dynamicconfig/development-sql.yaml`
(off by default):

```yaml
history.enableWorkflowProgressCommit:
  - value: true
    constraints: { namespace: default }
```

Set `speculative_workflow_task_on_activity_completion=True` on a Python worker.
Use a dedicated unversioned task queue with workers that support `EVENT_DRIVEN`
history. No Worker Deployment setup is required, and Workflow code can keep using
ordinary Activities.
This mode disables Workflow Task leases and speculative Activities and Timers for the
worker, even when an ineligible result falls back to ordinary completion.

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
