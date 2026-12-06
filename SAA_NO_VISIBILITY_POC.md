# SAA no-visibility PoC

Measure the cost of SAA visibility indexing with a default-off namespace toggle and a matched synthetic SAA workload. The PoC disables indexing for every outcome, including failures. Failure-only indexing is the production direction. Batch, migration, replication, and visibility queue removal are outside this PoC. The separate no-retention experiment covers immediate deletion, tiered storage, and the retention timer. [Cheaper SAA](https://app.notion.com/p/temporalio/Cheaper-SAA-4288fc567738802fb31ad8e70d64f8a7)

## Implementation

- [x] Add namespace dynamic config `activity.disableVisibility`, default `false`. Read it in `handler.StartActivityExecution` and pass it to the package-private constructor. The exported `NewStandaloneActivity` keeps its current signature and uses standard indexing. When the toggle is true, skip calling `chasm.NewVisibilityWithData` and leave the Activity's `Visibility` child unset. The constructor normally queues the initial write. CHASM already skips subsequent index tasks when the child is absent. Setting the toggle back to `false` restores standard indexing for new runs without a restart. Existing runs keep their mode through the presence or absence of the child. See chasm/lib/activity/config.go:17, chasm/lib/activity/handler.go:77, chasm/lib/activity/activity.go:163, chasm/visibility.go:229, and chasm/tree.go:2317.

  ```go
  if visibilityNode == nil {
      return nil
  }
  ```

- [x] Read the optional child with `TryGet` when building the Describe response. A run with visibility disabled still has a directly retrievable status and outcome. It has no indexed entry, and custom search attributes are omitted from Describe for that run. The frontend still validates the request. Validation in the visibility constructor applies when indexing is enabled. Use the PoC build to read opted-in records until they expire because older Describe readers require the child. See chasm/lib/activity/responses.go:215, chasm/lib/activity/validator.go:424, and chasm/visibility.go:201.

- [x] Persist `visibility_never_queued` in execution info for opted-in runs. Clear it in the transaction that enqueues any visibility task. At retention, skip the visibility stage only when the marker is true and there is no recorded close visibility task ID. Unknown records follow normal cleanup. The marker stays with execution info through Cloud tiered storage. Reconstructed replicas start with unknown task history, and an incoming replica update can only clear the marker. Cleanup reads it from the execution info already in memory. See service/history/chasm_engine.go:1071 and service/history/deletemanager/delete_manager.go:184.

- [x] Add one functional test, `TestVisibilityDisabled`, in the standalone activity suite. Complete an opted-in SAA, retrieve its outcome through Describe, and confirm that the persisted state contains the marker and lacks a `Visibility` child. The existing retention test also covers skipping visibility cleanup for runs that never queued it and keeping cleanup for unknown records and records with a close task ID. See tests/activity_standalone_test.go:2191 and service/history/deletemanager/delete_manager_test.go:184.

  Run `go test -tags test_dep ./tests -run '^TestStandaloneActivityTestSuite$/^TestVisibilityDisabled$' -persistenceType=sql -persistenceDriver=sqlite` and `make lint-code-fast`.

## Measurement

- [ ] Reuse Prathyush's SAA-only baseline and the existing synthetic OMES scenario. On a single-cluster cell without Walker, run the same build with standard visibility and with `activity.disableVisibility: true`. Match offered start rate, payload size, worker settings, result polling, and retention. Use the worker-backed pair for start-to-close savings and keep any workerless runs paired separately. Count completions from the workload or by ID so the disabled arm can be measured without List. Record idle levels, keep expiry outside the measurement windows, and allow the visibility queue to drain before tallying writes. [Prior SAA test plan and OMES setup](https://www.notion.so/temporalio/Test-plan-for-SAA-COGS-measurement-3298fc5677388024b4cad49593fb8592)

- [ ] Capture visibility tasks and actual backend upserts and closed writes, visibility index bytes, core persistence and WAL work, and service CPU, memory, and network use. Confirm standard visibility produces writes and the disabled cohort produces zero indexing writes after drain. Report usage per started and completed activity and give both run windows, activity counts, and cell configuration to Cloud Capacity for the PMA estimate against the shared baseline. In a separate expiry window, count visibility delete tasks and backend deletes or tombstones for the two cohorts. Keep result retention and tiered storage settings fixed. Attribute those savings separately from indexing and from the no-retention experiment. See service/history/shard/context_impl.go:1094 and service/history/visibility_queue_task_executor.go:320. [SAA COGS dashboard](https://grafana.tmprl-internal.cloud/d/saacogs/saa-cogs)
