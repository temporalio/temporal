# Check task queue user data before switching reads to CHASM

Run the sweep one namespace at a time with a server and `tdbg` build that include the migration admin APIs. Keep legacy storage authoritative, dual writes enabled and shadow reads running during the migration.

## Check persisted data

```sh
tdbg taskqueue sweep-user-data --namespace "$NAMESPACE" --rps 10 --pagesize 100
```

The default pass reads the legacy inventory and the corresponding CHASM UserData children directly. It does not load task queues through Matching. A cold queue can be missing until the full sweep runs. A successful storage check alone does not establish what workers see.

## Populate cold queues and check Matching

```sh
tdbg taskqueue sweep-user-data --namespace "$NAMESPACE" --populate --rps 10
```

This pass can change data. For each nonempty family, it checks for existing drift before loading queues through Matching. The normal load path can seed missing data or reconcile a stale copy. The command never writes directly to CHASM.

For each migrated task type, the full sweep calls DescribeTaskQueue and checks the configuration Matching serves. It rechecks both stores after loading. Storage comparisons cover deployment data as well as configuration. They ignore retired v1/v2 fields and compare payloads even when clocks agree. A generated CHASM clock is valid when the legacy clock is absent.

The rate limit is in task queue families per second. A family can require several RPCs. Start at a rate appropriate for the cell and monitor errors and latency.

## Interpret the result

Save the JSON report with the namespace and run settings. Require a zero exit status and `complete: true` for the full pass. The report counts scanned, skipped, loaded, verified, failed and mismatched families. Loaded includes families already in memory. It does not count newly created children.

The sweep stops on the first failure. Inspect the reported queue, CHASM execution and differing fields. To recheck that family's persisted data without triggering a load, use the single-queue command.

```sh
tdbg taskqueue verify-user-data-migration --namespace "$NAMESPACE" --task-queue "$TASK_QUEUE"
```

- **Missing child.** Check the write gate and Matching logs. A queue already in memory may predate the gate and a Describe call may not trigger a fresh load.
- **Storage mismatch.** Investigate the reported per-type payload or clock. Do not use population to repair divergent data.
- **Matching configuration mismatch.** A field such as `matching.per_type[1].config` means the served configuration differed while the stored copies agreed. Check for a stale partition.
- **Changing data or RPC failure.** Check write activity, timeouts and capacity before retrying.

Keep dual writes on, resolve the cause and rerun the full sweep from the beginning before advancing reads. The inventory covers legacy families only. It cannot find orphaned CHASM executions.
