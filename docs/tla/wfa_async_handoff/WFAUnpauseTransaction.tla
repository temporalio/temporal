--------------------- MODULE WFAUnpauseTransaction ---------------------
EXTENDS FiniteSets, TLC

\* A bounded model of a single deprecated bulk-unpause request under one
\* workflow lease. Durable state and the mutable in-memory copy are separate.
CONSTANT Legacy, Chasm
Activities == {Legacy, Chasm}
VARIABLES durable, live, initial, selected, remaining, flags, phase, reason
vars == <<durable, live, initial, selected, remaining, flags, phase, reason>>

Init ==
  /\ durable \in [Activities -> BOOLEAN] /\ live = durable /\ initial = durable
  /\ selected = {} /\ remaining = {} /\ flags = FALSE
  /\ phase = "idle" /\ reason = "none"

Begin(targets, resetFlags) ==
  /\ phase = "idle" /\ targets \subseteq Activities /\ targets # {}
  /\ resetFlags \in BOOLEAN
  /\ initial' = durable /\ live' = durable
  /\ selected' = targets /\ remaining' = targets /\ flags' = resetFlags
  /\ phase' = "processing" /\ reason' = "none"
  /\ UNCHANGED durable

Process(a) ==
  /\ phase = "processing" /\ a \in remaining
  /\ IF live[a] /\ a = Chasm /\ flags
        THEN /\ live' = durable /\ remaining' = {} /\ phase' = "aborted"
             /\ reason' = "unsupported"
        ELSE /\ live' = [live EXCEPT ![a] = FALSE]
             /\ remaining' = remaining \ {a}
             /\ phase' = phase /\ reason' = reason
  /\ UNCHANGED <<durable, initial, selected, flags>>

Commit ==
  /\ phase = "processing" /\ remaining = {}
  /\ durable' = live /\ phase' = "committed" /\ reason' = "success"
  /\ UNCHANGED <<live, initial, selected, remaining, flags>>

\* This models failure before a successful durable write, not an ambiguous
\* write outcome where persistence commits but the response is lost.
CrashBeforeCommit ==
  /\ phase = "processing"
  /\ live' = durable /\ remaining' = {} /\ phase' = "aborted" /\ reason' = "crash"
  /\ UNCHANGED <<durable, initial, selected, flags>>

Finish ==
  /\ phase \in {"committed", "aborted"}
  /\ phase' = "idle" /\ reason' = "none"
  /\ UNCHANGED <<durable, live, initial, selected, remaining, flags>>

Progress == (\E a \in Activities: Process(a)) \/ Commit
Next == (\E targets \in SUBSET Activities: \E f \in BOOLEAN: Begin(targets, f)) \/
        Progress \/ CrashBeforeCommit \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

TypeOK == /\ durable \in [Activities -> BOOLEAN] /\ live \in [Activities -> BOOLEAN]
          /\ initial \in [Activities -> BOOLEAN] /\ selected \subseteq Activities
          /\ remaining \subseteq selected /\ flags \in BOOLEAN
          /\ phase \in {"idle", "processing", "committed", "aborted"}
          /\ reason \in {"none", "unsupported", "crash", "success"}
UncommittedIsInvisible == (phase = "processing") => durable = initial
AbortRollsBack == (phase = "aborted") => durable = initial /\ live = durable
CommittedMatchesSelection == (phase = "committed") =>
  \A a \in Activities: durable[a] = IF a \in selected THEN FALSE ELSE initial[a]
UnsupportedReasonCorrect == (phase = "aborted" /\ reason = "unsupported") =>
  flags /\ Chasm \in selected /\ initial[Chasm]
OperationTerminates == (phase = "processing") ~> (phase # "processing")
=============================================================================
