# WFA operator interleavings

`WFAOperators.tla` is a bounded model of one CHASM-owned workflow activity. It
explores parent workflow pause/unpause, queued pickup, activity pause/unpause,
reset, retry, completion, option changes, the admission flag and clock advance.
The model checks that old pickups do not start after a workflow pause, an active
worker token survives parent pause, the owner does not change when options are
updated, and an eligible scheduled activity has a dispatch task after resume.
It preserves a retry's scheduled deadline through parent pause/unpause.

The abstraction does not model Go implementation details, handoff phases and
their timeout rules, persistence or transaction rollback, workflow history, the
legacy activity backend, namespace replication, crash recovery, actual timer
handler semantics, or fairness. In
particular, `DispatchAvailable` is a safety check for an available task, not a
proof that Matching or a worker eventually runs it. The model does not prove
that the Go implementation refines these transitions; the server tests are
needed to check the connection.

Run with a Java runtime and the official TLA+ tools jar:

```sh
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 \
  -config WFAOperators.cfg WFAOperators.tla
```

The checked configuration bounds workflow pause epochs to 2, generation to 4,
and logical time to 2. TLC explored 172,022 distinct states without an invariant
violation. As a sensitivity check, changing `WorkflowPause` so it does not bump
the scheduled activity's generation produces a `NoStalePickup` violation: a
pause followed by unpause permits pickup of a pre-pause queued task.

## Mixed-owner bulk unpause

`WFAOwnerRouting.tla` separately models two pending activities, one owned by
legacy WFA and one by CHASM. It enumerates pause and deprecated bulk-unpause
selections, including requests with reset flags. The modeled contract skips
already-unpaused activities and atomically rejects requests that reach a paused
CHASM activity with unsupported reset flags. It checks that successful requests
unpause the selected activities and leave the others unchanged.

The model intentionally assumes transaction rollback on rejection. It does not
prove that the implementation provides that atomicity; the mixed-owner Server
test checks one actual execution and does not exhaust possible iteration orders.
The model also omits current single-activity APIs, retries, handoff, worker
tokens, clocks, failures, and concurrent transactions. The two owners have
explicitly different supported behavior; this is not a proof of full parity.

Run from this directory with:

```sh
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 \
  -config WFAOwnerRouting.cfg WFAOwnerRouting.tla
```

TLC explored 37 distinct states and found no invariant violation. As a
sensitivity check, changing the model so successful bulk unpause skips the
CHASM activity produces a `BulkUnpauseReachesBothOwners` violation.

## Bulk unpause transaction

`WFAUnpauseTransaction.tla` separates the mutable copy from durable state and
models each selected activity being processed in either order, followed by
commit, rejection, or failure before commit. It checks that uncommitted changes
are not durable, aborted operations leave the original state intact, and a
successful commit applies to exactly the selected activities. It explores all
four initial paused combinations and the two activity orders.

The termination property relies on weak fairness for processing or commit: it
assumes those steps eventually run while continuously enabled. It is not a
guarantee about a failed, overloaded, or unavailable production service. The
model assumes one exclusive workflow lease, atomic persistence and cache discard
on an error; it does not model an ambiguous write outcome, replication or
arbitrary Go execution. These assumptions are not proved by TLC. In the Server,
the API acquires the workflow lease, returns before persistence on an action
error, and clears its cached context when releasing with an error. Server tests
cover one mixed-owner rejection, a failure before a write, and a lost response
after a successful write; they do not prove refinement for every execution.

Run from this directory with:

```sh
java -cp /path/to/tla2tools.jar tlc2.TLC -workers 2 \
  -config WFAUnpauseTransaction.cfg WFAUnpauseTransaction.tla
```

TLC explored 144 distinct states and found no invariant or temporal-property
violation. Publishing intermediate state causes an `UncommittedIsInvisible`
violation. Removing the fairness assumption produces a counterexample to the
termination property, as expected.
