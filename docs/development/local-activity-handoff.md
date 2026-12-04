# Building the local activity handoff branch

Use the [`klassenq/local-activity-handoff` API branch](https://github.com/temporalio/api/tree/klassenq/local-activity-handoff) alongside the server branch of the same name. The API worktree contains protobuf sources, not the `go.temporal.io/api` Go module. Until generated bindings are published, build a local Go workspace from the API worktree:

```sh
workspace=$(sh cmd/tools/getproto/local-activity-handoff.sh /path/to/temporal-api)
GOWORK="$workspace" go test -tags test_dep ./service/history/api/respondworkflowtaskcompleted
```

The script requires `protoc`, `protogen`, `protoc-gen-go`, and `protoc-gen-go-helpers` on `PATH`. It regenerates the affected bindings on top of the pinned Go module under `.tmp/local-activity-handoff/`, without changing `go.mod`. Rerun it after changing the API protos. Set `GOWORK="$workspace"` for other server build and test commands that need the local bindings.

## Workflow Task leases

See the [Workflow Task lease renewal design](../architecture/workflow-task-lease-renewal.md)
for the lease protocol, timer queue behavior, and recovery guarantees.

Set `use_workflow_task_lease` when starting a workflow. The setting carries across Continue-As-New, retries, and cron runs. A polled Workflow Task opts in when the worker advertises lease support and supplies its worker instance key and control queue. Inline successors inherit the binding; the initial eager-start task uses the configured Workflow Task timeout.

The worker sends its normal `RecordWorkerHeartbeat` with its instance key, not a list of Workflow Task tokens. A worker must heartbeat before its first leased attempt reaches the configured Workflow Task deadline. Matching measures the lease from heartbeat receipt using the worker registry TTL. If the lease is still live at the configured deadline, History checks again at the earlier of worker lease expiry and the Workflow Task lease cap. If the lease is gone, the attempt follows the normal timeout and retry path. Worker lease state is in-memory in Matching; a registry restart or eviction can force a retry.

For a normal Workflow Task, History defers the original timeout task in memory without updating workflow mutable state or inserting a replacement task. When a durable update ends that attempt, History retires the parked check and the next timer queue checkpoint can reclaim it. If the shard unloads first, the new owner reloads the original task and checks the current lease.

`history.workflowTaskMaxLeaseDuration` defaults to `10m` and can be overridden per namespace. The limit is measured from the start of each leased attempt. Heartbeats cannot extend an attempt past it, and a completion at or after the deadline is rejected even if the timeout task has not run. This does not change the timeout of an unleased Workflow Task.

History sends attempt-scoped notifications on the worker control queue for external input or invalidation. A consistent Query buffered behind a leased task also triggers a notification, without writing workflow history. If a notification does not lead to completion and work is still buffered at the next timeout check, History can time out the task so the work is not blocked indefinitely. Workflow Run and Workflow Execution timeouts are unchanged.

## Workflow Task command boundaries

Rust Local Activity result markers, patch markers, Memo upserts, and Search Attribute upserts can be recorded alongside speculative work without forcing a checkpoint. They retain their order relative to speculative results and are validated and persisted by History when the Workflow Task completes. A command that requires Server execution, such as starting a Child Workflow, completes the current Workflow Task normally and is sent in the same request as any speculative work already performed.

Use matching SDK and Server builds: older handoff Server builds do not accept all of these commands before the ordered completion boundary. See the [SDK design](https://github.com/temporalio/sdk-rust/blob/klassenq/local-execution-sdk/arch_docs/speculative_activities_and_timers.md) for Timer handoff and the limits on mixing Local Activities with speculative work.

## Activity cancellation after handoff

When History adopts a running speculative Activity, the same attempt keeps running on the same worker. History records the worker's control queue if one was advertised. With `system.enableCancelActivityWorkerCommand` enabled for the namespace, History can send cancellation on that queue without waiting for an Activity heartbeat. Core maps the Server-issued token in the cancel command back to the local attempt. If push is unavailable, the attempt can still learn about cancellation on its next Activity heartbeat.

### Test push cancellation

Run a Server built from this branch with the matching API bindings described above. Add these settings to its dynamic config:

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
