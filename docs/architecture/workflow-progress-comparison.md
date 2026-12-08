# Speculative Activities and Timers vs. Activity-driven Speculative Workflow Tasks

These are two different optimizations. **Activity-driven Speculative Workflow Tasks**
change how the worker resumes Workflow code after an Activity finishes. **Speculative
Activities and Timers** change when Activities and Timers can run relative to what the
Server has recorded. The first can work without changing Workflow code; the second
is a more aggressive optimization that changes when work becomes visible and durable.

## Activity-driven Speculative Workflow Tasks

When a Server-known Activity succeeds, the worker can run the cached Workflow code
before reporting the result. It then uses
[`CommitWorkflowProgress`](https://github.com/mfateev/sdk-core/commit/d2435394) to commit
the result and the commands it produced together, without creating a Server Workflow
Task. If the next Activity is dispatched eagerly, it still starts **after** its
schedule is committed.

- **What users change:** Workflow code can keep using ordinary Activity calls. The
  current implementation requires an opted-in worker, `EVENT_DRIVEN` history, and
  Server and namespace support for progress commits. For unversioned testing,
  use a dedicated queue where every Workflow worker supports `EVENT_DRIVEN` history.
  Workers using versioning still need a pinned deployment.
- **What users see:** Less overhead between Activities, without allowing the next
  ordinary Activity to run before its schedule is durable. This isn't invisible in
  history: successful progress commits omit the Workflow Task events, and the Activity
  result becomes visible when the combined commit succeeds.
- **Where it helps:** Chains of dependent Activities with a warm Workflow cache on
  the same worker. If the cache is cold, the history has advanced, or the result is
  otherwise ineligible, the worker can report the Activity normally and let History
  schedule a Workflow Task.

## Speculative Activities and Timers

Workflow code opts in with `try_execute_locally`. An eligible Activity can start or
a Timer can fire **before** its schedule is durable. Core can feed the result back
into Workflow code and run further eligible work in the same Workflow Task. A checkpoint
records the work in order and can hand unfinished work off to the Server. A
[Workflow Task lease](./workflow-task-lease-renewal.md) can give this work more time
before it needs to checkpoint.

- **What users change:** Choose which Activities and Timers may run before the Server
  records them. This is not the marker-based Local Activity API.
- **What users see:** Short operations can advance without a round trip after each result,
  but history might not yet show an Activity that has already produced an external side
  effect. If the worker dies before the checkpoint, uncommitted work can run again,
  and those side effects are not rolled back.
- **Where it helps:** Bursts of short, eligible Activities and Timers where batching is
  valuable and the application can tolerate work running ahead of durable history.
  Longer waits can use up the task's budget and require a checkpoint or handoff.

## Example: three Activities in series

| Optimization | What happens in `A → B → C` |
| --- | --- |
| **Activity-driven Speculative Workflow Tasks** | A is scheduled normally. A's progress commit records its result and schedules B; B's does the same for C; C's records its result and closes the Workflow. B and C start only after their schedules are committed, even if dispatched eagerly. Each successful result is durable as the chain advances. |
| **Speculative Activities and Timers** | If all three Activities opt in and fit within the task's budget, A, B, and C can run in the same Workflow Task. B can start before A's result is committed, and C can start before B's result is committed. One checkpoint can record all three results; until then, none of them is durable. |

These are separate worker modes: enabling Activity-driven progress disables Workflow
Task leases and speculative Activities and Timers on that worker, even when a result
falls back to ordinary completion. Compare each mode against ordinary execution, and
compare durability boundaries as well as write counts. The
[Activity-driven progress benchmark](https://github.com/mfateev/sdk-core/blob/32aff137/scripts/benchmark_speculative_activity_db.md)
uses ordinary Activity calls and does not measure the tradeoff of running Activities
or Timers before their schedules are durable.

## Per-Activity checkpoints vs. Activity-driven Speculative Workflow Tasks

Both approaches save A's result before B starts. With a **per-Activity checkpoint**,
the worker saves A's result by completing the current Workflow Task, then starts B
speculatively in the next one, before the Server has recorded B's schedule. With
an **Activity-driven Speculative Workflow Task**, the worker saves A's result and
B's schedule together without creating another Server Workflow Task. B starts
only after its schedule is durable.
