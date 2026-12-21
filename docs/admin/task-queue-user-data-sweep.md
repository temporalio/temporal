# Check task queue user data before switching reads to CHASM

Run the sweep one namespace at a time on the active cluster, with a server and `tdbg` build that include the migration admin APIs. Confirm ownership for the targeted queues before populating a replicated namespace. Keep legacy storage authoritative, dual writes enabled and shadow reads running during the migration.

## Check persisted data

```sh
tdbg taskqueue sweep-user-data --namespace "$NAMESPACE" --rps 10 --pagesize 100
```

The default pass compares every family in the legacy inventory with its CHASM UserData child without loading queues through Matching. An empty legacy row can still have a stale CHASM override after a rollback. The sweep skips a family only when both sides have no migrated payload. A TaskQueue root alone does not establish that the child exists.

A cold queue can be missing until the full sweep runs. A successful storage check alone does not establish what workers see.

## Populate cold queues and check Matching

```sh
tdbg taskqueue sweep-user-data --namespace "$NAMESPACE" --populate --rps 10
```

This pass can change data. It stops on existing divergence before loading the affected family. For a missing child, the normal Matching load path can populate CHASM. Matching can also reconcile data on load if the state changes during a run. The sweep never writes directly to CHASM.

For each migrated task type, the full sweep calls DescribeTaskQueue for the public configuration and GetTaskQueueUserData for the partition's configuration and deployment membership. It checks both stores again after loading. Storage comparisons ignore retired v1/v2 fields and compare payloads even when clocks agree. A generated CHASM clock is valid when the legacy clock is absent.

The rate limit counts families per second. Each family can require several RPCs. Loading queues can keep extra partitions and CHASM polls active beyond the scan. Start with a small namespace and a low rate. Monitor Matching and History capacity, persistence throttling, latency and errors. Stop if the load is unsafe. The default rate is not a production capacity estimate.

## Interpret the result

Save the JSON report with the cluster, namespace and run settings. For the full pass, require a zero exit status, `populate: true` and `complete: true`. The report includes `rps` and counts of scanned, skipped, loaded, verified, failed and mismatched families. Loaded includes families already in memory. It does not count newly created children.

Each RPC attempt gets its own timeout. Transient RPC failures receive up to four attempts with backoff. Comparisons allow time for propagation and discard observations that race a write. The sweep stops at the first confirmed discrepancy or unresolved error. A failed run provides partial coverage only.

Inspect the reported queue, execution and differing fields. To recheck the persisted copies without loading the family, use the single-queue command.

```sh
tdbg taskqueue verify-user-data-migration --namespace "$NAMESPACE" --task-queue "$TASK_QUEUE"
```

- **Missing child.** Confirm the active cluster, write gate and Matching logs. A partition already in memory when the gate changed may never have seeded. Allow a normal unload and reload, then recheck. For a busy partition that stays loaded, coordinate a targeted reload with the Matching owner. The sweep does not force eviction.
- **Storage mismatch.** Hold the read ramp. Inspect the clock, payloads and dual-write errors with the migration owner. A stale child after an unset or different payloads at the same clock may need separate reconciliation. A reload alone cannot guarantee repair.
- **Matching mismatch.** Fields ending in `.config` or `.deployment_data` under `matching.per_type` identify stale served data. Check propagation and the affected partition before retrying.
- **Changing data or RPC failure.** Check write activity, timeouts and capacity. Reduce the rate if the namespace is throttled.

Keep dual writes on, resolve the cause and rerun the full sweep from the beginning before advancing reads. The inventory covers legacy families only. It cannot find orphaned CHASM executions without a legacy row.
