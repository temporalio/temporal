# Building the local activity handoff branch

Use the [`codex/local-activity-handoff` API branch](https://github.com/Quinn-With-Two-Ns/api/tree/codex/local-activity-handoff) alongside the server branch of the same name. The API worktree contains protobuf sources, not the `go.temporal.io/api` Go module. Until generated bindings are published, build a local Go workspace from the API worktree:

```sh
workspace=$(sh cmd/tools/getproto/local-activity-handoff.sh /path/to/temporal-api)
GOWORK="$workspace" go test -tags test_dep ./service/history/api/respondworkflowtaskcompleted
```

The script requires `protoc`, `protogen`, `protoc-gen-go`, and `protoc-gen-go-helpers` on `PATH`. It regenerates the affected bindings on top of the pinned Go module under `.tmp/local-activity-handoff/`, without changing `go.mod`. Rerun it after changing the API protos. Set `GOWORK="$workspace"` for other server build and test commands that need the local bindings.

## Workflow Task leases

Set `use_workflow_task_lease` when starting a workflow. The setting carries across Continue-As-New, retries, and cron runs. A polled Workflow Task opts in when the worker advertises lease support and supplies its worker instance key and control queue. Inline successors inherit the binding; the initial eager-start task uses the configured Workflow Task timeout.

The worker sends its normal `RecordWorkerHeartbeat` with its instance key, not a list of Workflow Task tokens. A worker must heartbeat before its first leased attempt reaches the configured Workflow Task deadline. Matching measures the lease from heartbeat receipt using the worker registry TTL. At the configured deadline, History checks the shared lease and, if it is still live, schedules the next check for lease expiration. If the lease is gone, the attempt follows the normal timeout and retry path. Worker lease state is in-memory in Matching; a registry restart or eviction can force a retry.

History sends attempt-scoped notifications on the worker control queue for external input or invalidation. A consistent Query buffered behind a leased task also triggers a notification, without writing workflow history. If a notification does not lead to completion and work is still buffered at the next timeout check, History can time out the task so the work is not blocked indefinitely. Workflow Run and Workflow Execution timeouts are unchanged.
