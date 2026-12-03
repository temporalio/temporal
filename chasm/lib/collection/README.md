# CHASM Collections

Collections are a prototype for running the same Activity logic over many small items while sharing Temporal's execution, dispatch, and Visibility overhead. The cost target is one billable start Action per chunk. The Hello World comparison below tests a chunk of 100 items against 100 standalone Activity executions (SAAs).

## How it works

1. An internal History caller starts one Collection with a half-open index range and optional Activity arguments. Replaying the same start request returns the same execution.
2. The Collection schedules one embedded Activity through Matching. The Activity receives the range bounds and the caller's arguments. In the benchmark, the caller passes an ordered list of 100 distinct strings, such as `Ada in Lima` and `Maya in São Paulo`. The worker reads the cursor and greets the supplied value at each index.
3. The worker writes successful results to a sink, then reports a checkpoint. The Collection stores the range, the next index, and a sparse list of failed indexes. A successful item below the cursor is implied by its absence from the failure list.
4. A retry resumes at the committed cursor. If a worker stops after a sink write and before the checkpoint commits, it can repeat that write. A durable sink needs idempotent keys such as `(collection ID, item index)`.

The prototype supports one chunk of up to 100 items per Collection through an in-process History entry point. The benchmark uses an in-memory sink and one final checkpoint. A future map API could use external sources and sinks, schedule multiple chunks, and allow operators to redrive failures.

## Measured result

Medians of three fresh-process trials per mode on macOS 26.7.1 arm64 with Go 1.27.4 and SQLite. Each trial produced the same 100 greetings from 100 distinct caller-supplied strings, with retries disabled.

| Per 100 greetings | 100 SAAs | 1 Collection |
| --- | ---: | ---: |
| Execution-store creates | 100 | 1 |
| Execution-store updates | 200 | 3 |
| **Execution-store create + update requests** | **300** | **4** |
| Execution-store reads (`GetWorkflowExecution`) | 100 | 1 |
| Visibility upserts | 70 | 1 |
| Visibility close writes | 100 | 1 |
| **Visibility upsert + close requests** | **170** | **2** |
| Closed Visibility records | 100 | 1 |
| Activity-task starts recorded by History | 100 | 1 |
| Matching `AddActivityTask` requests | 136 | 1 |
| Admission wall time | 126.1 ms | 0.30 ms |
| Wall time to closed Visibility | 510.6 ms | 12.1 ms |
| Process CPU time during measurement | 776.9 ms | 6.5 ms |
| Go heap bytes allocated during measurement | 174.0 MiB | 2.38 MiB |
| Process peak RSS through measurement | 196.3 MiB | 113.8 MiB |

The execution-store create and update requests fell **75×** and Visibility write requests fell **85×**. Each SAA incurred one create, one task-start update, and one completion update. The Collection shared those operations across the range and added one cursor checkpoint. SAA open-state upserts varied from 68 to 75 depending on when the Visibility queue caught up with completion. The Collection had zero or one open-state upsert. All trials observed every close write.

The service request counter recorded a median of 874 RPC handler entries for the SAA batch and eight for the Collection. It recorded 200 `StartActivityExecution` entries for the 100 SAA starts because each start traverses the public frontend and internal Activity service. The Collection prototype uses three in-process History calls for start, cursor read, and checkpoint. Handler counts show the request volume for this job. Measuring sustainable RPS requires driving both modes at the same greeting rate and concurrency.

The timing and memory figures are local observations. The SAA admission path crosses gRPC while Collection admission runs in-process, and the 10 ms Visibility polling interval dominates the Collection wall time. These results support testing the one-Action-per-chunk price. Pricing validation still needs a matched-throughput run with production persistence and transport, plus sensitivity runs for checkpoint frequency, failures, retries, and sink I/O.

## Reproduce the local run

Run from the repository root on macOS or Linux, using the Go version in `go.mod`. The harness starts Temporal and SQLite locally and needs loopback ports. Each invocation warms one worker with one SAA before opening the measurement window.

```sh
run_dir=$(mktemp -d)
go test -tags test_dep ./tests -c -o "$run_dir/temporal-tests"
(
  set -e
  cd tests
  for trial in 1 2 3; do
    for mode in saa collection; do
      log_file="$run_dir/$mode-$trial.log"
      TEMPORAL_COLLECTION_COST=1 TEMPORAL_TEST_LOG_LEVEL=error \
        "$run_dir/temporal-tests" -test.v -test.count=1 \
        -test.run "^TestCollectionHelloCost$/^${mode}$" \
        -persistenceType sql -persistenceDriver sqlite > "$log_file" 2>&1 \
        || { cat "$log_file"; exit 1; }
      grep -E 'cost mode=|^PASS' "$log_file"
    done
  done
)
```

Compare the `cost mode=` lines and check that each run printed `PASS`. Both modes greet the same caller-supplied values with the same greeting logic and sink. Each SAA receives one index and one string. The Collection serializes the ordered list once and delivers it to the embedded Activity. The harness verifies the exact greeting at every sink index and waits for closed Visibility records. The client submits the 100 unary starts sequentially, and the Collection worker processes its range sequentially.

## What the local run measures

- **Execution-store requests** count the History persistence API operations for execution creation and update. Each operation can touch multiple tables or rows.
- **Visibility writes** count upsert and close requests to the Visibility store. A fast execution can close before its open record is indexed. The harness also checks the number of closed records.
- **RPC counts** come from service request metrics. Collection start, the worker's cursor read, and the checkpoint call use the in-process History entry point. Those three calls require a transport allowance when evaluating a public API.
- **Time, CPU, and memory** cover one local process with the client, worker, services, and SQLite. The visibility measurement ends when all records are observed closed. CPU is process user plus system time in that window. Heap allocation is the change in cumulative Go allocation. Peak RSS is a process high-water mark that includes warmup. The `max_rss` log field uses the operating system's units, bytes on macOS and KiB on Linux.

## What a public end-to-end test needs

1. **Start from the SDK.** The Collection library registers its CHASM root in History and exposes an in-process Go `Start` function. It needs a public Frontend contract for the payload list or source reference and request ID, a routed History handler, and a client method that returns a Collection handle.
2. **Let a remote worker read and checkpoint progress.** The harness injects a local History engine into the Worker context. The public design needs a way to read the cursor and report progress across processes, with namespace, run, and worker authorization. A dedicated RPC and an extension of the Activity worker protocol are both possible transports. The benchmark should exercise the chosen production path.
3. **Make completion observable from the SDK.** The normal Activity completion RPC already reaches the embedded Activity. The existing standalone Activity result poll resolves an `Activity` root, while a Collection has its own root lifecycle, progress, and sink output. The SDK needs a way to wait for that Collection lifecycle and retrieve the outcome or result reference. The local harness currently observes closure through Visibility and checks a shared in-memory sink.

Once those surfaces exist, run both paths against the same Frontend and separately time submission acknowledgement and SDK-observed completion. Use the same input list, sink, and Worker capacity. Include bounded-concurrent SAA submissions as well as the sequential baseline.

## Source

- [Collection implementation](collection.go) and [persisted state](proto/v1/collection.proto)
- [Hello World comparison](../../../tests/chasm_collection_cost_test.go)
- [Retry and checkpoint test](../../../tests/chasm_collection_test.go)
