-------------------------- MODULE W4Failover --------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS RequireCaughtUp, AllowInvalidToken
VARIABLES live, standby, revision, standbyRevision, active, switched,
          handoffAccepted, duplicate, beforeFailover, justFailedOver, invalidTokenAccepted
vars == <<live, standby, revision, standbyRevision, active, switched,
          handoffAccepted, duplicate, beforeFailover, justFailedOver, invalidTokenAccepted>>

Phases == {"new", "scheduled", "running", "handed", "backoff", "completed"}
Owners == {"none", "chasm"}
RecordType == [phase: Phases, owner: Owners, attempt: 1..2,
               generation: 0..2, deadline: 1..2, options: BOOLEAN]
Initial == [phase |-> "new", owner |-> "none", attempt |-> 1,
            generation |-> 0, deadline |-> 2, options |-> TRUE]

Init == /\ live = Initial /\ standby = Initial
        /\ revision = 0 /\ standbyRevision = 0
        /\ active = "A" /\ switched = FALSE
        /\ handoffAccepted = {} /\ duplicate = FALSE
        /\ beforeFailover = Initial /\ justFailedOver = FALSE /\ invalidTokenAccepted = FALSE

Schedule ==
  /\ live.phase = "new" /\ revision < 5
  /\ live' = [live EXCEPT !.phase = "scheduled", !.owner = "chasm", !.generation = 1]
  /\ revision' = revision + 1 /\ justFailedOver' = FALSE
  /\ UNCHANGED <<standby, standbyRevision, active, switched, handoffAccepted, duplicate, beforeFailover, invalidTokenAccepted>>

Pickup ==
  /\ live.phase = "scheduled" /\ revision < 5
  /\ live' = [live EXCEPT !.phase = "running"]
  /\ revision' = revision + 1 /\ justFailedOver' = FALSE
  /\ UNCHANGED <<standby, standbyRevision, active, switched, handoffAccepted, duplicate, beforeFailover, invalidTokenAccepted>>

Handoff ==
  /\ live.phase = "running" /\ revision < 5
  /\ duplicate' = (duplicate \/ live.attempt \in handoffAccepted)
  /\ handoffAccepted' = handoffAccepted \cup {live.attempt}
  /\ live' = [live EXCEPT !.phase = "handed"]
  /\ revision' = revision + 1 /\ justFailedOver' = FALSE
  /\ UNCHANGED <<standby, standbyRevision, active, switched, beforeFailover, invalidTokenAccepted>>

Retry ==
  /\ live.phase = "handed" /\ live.attempt = 1 /\ revision < 5
  /\ live' = [live EXCEPT !.phase = "backoff", !.attempt = 2]
  /\ revision' = revision + 1 /\ justFailedOver' = FALSE
  /\ UNCHANGED <<standby, standbyRevision, active, switched, handoffAccepted, duplicate, beforeFailover, invalidTokenAccepted>>

RetryReady ==
  /\ live.phase = "backoff" /\ live.generation < 2 /\ revision < 5
  /\ live' = [live EXCEPT !.phase = "scheduled", !.generation = @ + 1]
  /\ revision' = revision + 1 /\ justFailedOver' = FALSE
  /\ UNCHANGED <<standby, standbyRevision, active, switched, handoffAccepted, duplicate, beforeFailover, invalidTokenAccepted>>

UpdateOptions ==
  /\ live.owner = "chasm" /\ live.phase # "completed" /\ live.options /\ revision < 5
  /\ live' = [live EXCEPT !.options = FALSE, !.deadline = 1]
  /\ revision' = revision + 1 /\ justFailedOver' = FALSE
  /\ UNCHANGED <<standby, standbyRevision, active, switched, handoffAccepted, duplicate, beforeFailover, invalidTokenAccepted>>

Complete(token) ==
  /\ live.phase \in {"running", "handed"} /\ revision < 5
  /\ token \in 1..2 /\ (token = live.attempt \/ AllowInvalidToken)
  /\ live' = [live EXCEPT !.phase = "completed"]
  /\ invalidTokenAccepted' = (invalidTokenAccepted \/ token # live.attempt)
  /\ revision' = revision + 1 /\ justFailedOver' = FALSE
  /\ UNCHANGED <<standby, standbyRevision, active, switched, handoffAccepted, duplicate, beforeFailover>>

Replicate ==
  /\ ~switched /\ standbyRevision < revision
  /\ standby' = live /\ standbyRevision' = revision /\ justFailedOver' = FALSE
  /\ UNCHANGED <<live, revision, active, switched, handoffAccepted, duplicate, beforeFailover, invalidTokenAccepted>>

Failover ==
  /\ ~switched /\ live.owner = "chasm"
  /\ ~RequireCaughtUp \/ standbyRevision = revision
  /\ beforeFailover' = live /\ live' = standby /\ revision' = standbyRevision
  /\ active' = "B" /\ switched' = TRUE /\ justFailedOver' = TRUE
  /\ UNCHANGED <<standby, standbyRevision, handoffAccepted, duplicate, invalidTokenAccepted>>

Next == Schedule \/ Pickup \/ Handoff \/ Retry \/ RetryReady \/ UpdateOptions \/
        (\E token \in 1..2: Complete(token)) \/ Replicate \/ Failover
Spec == Init /\ [][Next]_vars

TypeOK == /\ live \in RecordType /\ standby \in RecordType /\ beforeFailover \in RecordType
          /\ revision \in 0..5 /\ standbyRevision \in 0..5
          /\ active \in {"A", "B"} /\ switched \in BOOLEAN
          /\ handoffAccepted \subseteq 1..2 /\ duplicate \in BOOLEAN /\ justFailedOver \in BOOLEAN
          /\ invalidTokenAccepted \in BOOLEAN
OwnerMatchesPhase == (live.phase # "new") => live.owner = "chasm"
FailoverPreservesSnapshot == justFailedOver => live = beforeFailover
NoDuplicateHandoff == ~duplicate
StaleTokenRejected == ~invalidTokenAccepted
=============================================================================
