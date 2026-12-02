----------------------- MODULE WFAOwnerRouting -----------------------
EXTENDS FiniteSets, TLC

\* Two pending activities in one workflow: one legacy owner and one CHASM owner.
\* This is an abstract API-level model, not a formalization of Go execution.
CONSTANT Legacy, Chasm
Activities == {Legacy, Chasm}
VARIABLES paused, before, selected, resetFlags, result, operation
vars == <<paused, before, selected, resetFlags, result, operation>>

Init ==
  /\ paused = [a \in Activities |-> TRUE]
  /\ before = paused /\ selected = {} /\ resetFlags = FALSE
  /\ result = "none" /\ operation = "none"

\* Deprecated bulk requests skip already-unpaused entries. A request with reset
\* flags fails if it reaches a paused CHASM-owned activity; a failed transaction
\* must not persist earlier mutations to another owner.
BulkUnpause(targets, flags) ==
  /\ targets \subseteq Activities /\ targets # {} /\ flags \in BOOLEAN
  /\ before' = paused /\ selected' = targets /\ resetFlags' = flags
  /\ operation' = "bulk"
  /\ IF flags /\ Chasm \in targets /\ paused[Chasm]
        THEN /\ result' = "rejected" /\ paused' = paused
        ELSE /\ result' = "ok"
             /\ paused' = [a \in Activities |-> IF a \in targets THEN FALSE ELSE paused[a]]

Pause(targets) ==
  /\ targets \subseteq Activities /\ targets # {}
  /\ paused' = [a \in Activities |-> IF a \in targets THEN TRUE ELSE paused[a]]
  /\ before' = paused /\ selected' = targets /\ resetFlags' = FALSE
  /\ result' = "ok" /\ operation' = "pause"

Next == (\E targets \in SUBSET Activities: Pause(targets)) \/
        (\E targets \in SUBSET Activities: \E flags \in BOOLEAN: BulkUnpause(targets, flags))
Spec == Init /\ [][Next]_vars

TypeOK == /\ paused \in [Activities -> BOOLEAN] /\ before \in [Activities -> BOOLEAN]
          /\ selected \subseteq Activities /\ resetFlags \in BOOLEAN
          /\ result \in {"none", "ok", "rejected"} /\ operation \in {"none", "pause", "bulk"}
RejectedIsAtomic == (operation = "bulk" /\ result = "rejected") => paused = before
BulkUnpauseReachesBothOwners == (operation = "bulk" /\ result = "ok") =>
  \A a \in Activities: paused[a] = IF a \in selected THEN FALSE ELSE before[a]
RejectedOnlyForSelectedPausedChasm == (operation = "bulk" /\ result = "rejected") =>
  resetFlags /\ Chasm \in selected /\ before[Chasm]
=============================================================================
