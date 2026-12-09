# Server-side SAA batching PoC

Measure packing, start latency, and persistence COGS at the same offered rate as unbatched SAA. Use unary SAA APIs and the existing collection and worker-task paths.

1. Gate Frontend batching by namespace and a reserved benchmark Activity ID prefix. Keep separate dynamic settings for admission, maximum size, and collection wait. Group validated requests on each Frontend, bound items and bytes, and send each caller its own durable start result.
2. Store one immutable locator per test Activity ID. The first reserved item holds the proposed batch membership and inputs so a retry can finish an interrupted batch. The collection schedules only the items whose locators point to it. Use the same UUID as the Collection ID and run ID. Result polls with that run ID go directly to the Collection. The locator handles Start retries, Activity-ID-only polls, and polls for batches created before this change. Use ordinary worker tokens for completion.
3. Keep each locator available until its collection expires. The collection stores the exact locator run IDs. Its existing retention task deletes those runs before deleting the collection. Keep locator reads, writes, retained bytes, and deletion in the measured cost.
4. Verify ordinary start and per-item result polling through Frontend, retry after an interrupted response, and live config changes. Compare 100 offered starts/sec in a single Frontend first, then repeat with normal traffic routing and a matched bursty baseline. Match the worker, payload, eager, Visibility, and retention settings. Record observed batch sizes, buffering and start latency, completed items, and persistence rates.

Direct result polls avoid one locator RPC per poll. Collection creation checks that the preassigned run ID is unused once per new batch. Include that persistence check in the comparison.

## Happy-path architecture

The client starts and polls each activity by ID. Frontend groups the starts, History stores them in one Collection, and workers receive individual tasks.

```mermaid
sequenceDiagram
    participant Client
    participant FE as Frontend
    participant LH as History · locator shards
    participant CH as History · Collection shard
    participant Matching
    participant Worker

    Client->>FE: Start activity A
    Client->>FE: Start activity B
    Note over Client,FE: The same Frontend buffers both starts in memory.<br/>The RPCs stay open until the batch commits.

    FE->>LH: Reserve A as the leader and save the batch proposal
    FE->>LH: Reserve B
    LH-->>FE: Durable A → Collection and B → Collection mappings
    FE->>CH: Commit Collection with children A and B
    Note over CH: One persistence transaction saves the Collection<br/>and schedules each child's dispatch.
    CH-->>FE: Collection committed
    FE-->>Client: Return one Start response per activity

    par Poll for A
        Client->>FE: Poll activity A
        alt Client sends the run ID from Start
            FE->>CH: Route to the Collection using the run ID
        else Client supplies only the Activity ID
            FE->>LH: Look up A's Collection
            LH-->>FE: Collection ID
            FE->>CH: Wait for child A's result
        end
        Note over CH: Watch Collection state changes.<br/>Return when A closes, even if B is still running.
        CH-->>FE: A's result
        FE-->>Client: A's result
    and Run each child
        CH->>Matching: Dispatch one task per child
        Worker->>FE: Poll for an activity task
        FE->>Matching: Forward worker poll
        Matching->>CH: Record child pickup
        Matching-->>FE: Individual task and task token
        FE-->>Worker: Individual task and task token
        Worker->>FE: Complete child using its task token
        FE->>CH: Record the result on that child
    end

    Note over CH: The Collection closes once all children close.
    Note over CH: The Collection's retention timer fires.
    CH->>LH: Delete locators by exact run ID
    CH->>CH: Delete the Collection
```

## Test-cell setup

Use the existing OMES standalone activity scenario with `eager-start=false` and the client-side batch option unset. Keep each activity's schedule-to-close timeout at five minutes or shorter. With `omesctl --run-id server-batch-1` and the Go worker, OMES generates activity IDs with the prefix `standalone-activity-cicd-go-server-batch-1-`. Use a fresh run ID for each arm.

| Namespace dynamic config | Suggested value |
| --- | --- |
| `activity.serverBatchActivityIDPrefix` | `standalone-activity-cicd-go-server-batch-` |
| `activity.enableServerBatching` | `true` for the server-batched arm |
| `activity.serverBatchMaxSize` | `4` |
| `activity.serverBatchMaxWait` | `50ms` |

Use a run ID outside the reserved prefix for the unbatched arm. Keep the prefix configured until that experiment's last retained activity expires. Turning admission off rejects fresh starts with the reserved prefix and still lets earlier requests retry and read results. Size and wait changes affect newly opened buffers. Keep `activity.disableVisibility=false` and `activity.enableDeferredTaskStarted=false` in both arms. Match driver concurrency, worker capacity, offered rate, tiered-storage delay, and retention. Confirm achieved throughput before comparing costs.

Start with one Frontend and 100 offered starts/sec. Use size 4 and 10, 25, and 50 ms windows for comparisons. A size-1 run keeps the locator path in place and isolates what grouping saves within the PoC. Then test normal Frontend routing with steady traffic and with any matched bursty control the load driver can supply. Use `saa_server_batches_committed` and `saa_server_batches_buffered` grouped by `batch_size` for committed and buffered batch sizes, `saa_server_batch_buffer_wait` for the collection wait, and `saa_server_batch_commit_latency` for the final History RPC. Use public start latency for the entire operation, including locator reservations. Count successful items from the load driver. The History client operations `ReserveActivityBatch`, `GetActivityBatchLocation`, and `DeleteActivityBatchLocator` show locator traffic separately from `CommitActivityBatch`. Capture cleanup when retention runs if it falls outside the load window. The existing collection path shares visibility and tiered storage at the root.

## Scope

The test uses unique Activity IDs and ordinary start and result-poll RPCs. The reservation prevents duplicate dispatch during retries and can finish an interrupted commit for one minute. Individual item operations beyond result polling, ID reuse across executions, and by-ID worker completion are outside this experiment. Worker task tokens remain supported, and collection outcomes are capped at 8 KiB per activity. Each locator is still a separate History execution. The leader retains the proposed batch inputs through retention. Reservations that never join a committed collection need a separate cleanup path outside this PoC.
