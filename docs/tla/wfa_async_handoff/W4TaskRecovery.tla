------------------------ MODULE W4TaskRecovery ------------------------
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Legacy, Chasm, UnsafeRecovery, AllowStalePickup
Owners == {Legacy, Chasm}
VARIABLES owner, generation, childPresent, tasks, invariantError, lastAction, staleAccepted
vars == <<owner, generation, childPresent, tasks, invariantError, lastAction, staleAccepted>>

Init == \E selected \in Owners:
  /\ owner = selected /\ generation = 0 /\ childPresent = TRUE /\ tasks = {}
  /\ invariantError = FALSE /\ lastAction = "init" /\ staleAccepted = FALSE

Refresh ==
  /\ IF owner = Chasm /\ ~childPresent
        THEN /\ invariantError' = ~UnsafeRecovery
             /\ tasks' = IF UnsafeRecovery THEN tasks \cup {<<Legacy, generation>>} ELSE tasks
        ELSE /\ invariantError' = FALSE
             /\ tasks' = tasks \cup {<<IF UnsafeRecovery /\ owner = Chasm THEN Legacy ELSE owner, generation>>}
  /\ lastAction' = "refresh"
  /\ UNCHANGED <<owner, generation, childPresent, staleAccepted>>

AdvanceGeneration ==
  /\ generation < 2 /\ generation' = generation + 1
  /\ lastAction' = "advance" /\ invariantError' = FALSE
  /\ UNCHANGED <<owner, childPresent, tasks, staleAccepted>>

LoseChild ==
  /\ owner = Chasm /\ childPresent
  /\ childPresent' = FALSE /\ lastAction' = "loss" /\ invariantError' = FALSE
  /\ UNCHANGED <<owner, generation, tasks, staleAccepted>>

Pickup(task) ==
  /\ task \in tasks /\ task[1] = owner
  /\ task[2] = generation \/ AllowStalePickup
  /\ staleAccepted' = (staleAccepted \/ task[2] # generation)
  /\ tasks' = tasks \ {task} /\ lastAction' = "pickup" /\ invariantError' = FALSE
  /\ UNCHANGED <<owner, generation, childPresent>>

Next == Refresh \/ AdvanceGeneration \/ LoseChild \/ (\E task \in tasks: Pickup(task))
Spec == Init /\ [][Next]_vars

TypeOK == /\ owner \in Owners /\ generation \in 0..2 /\ childPresent \in BOOLEAN
          /\ tasks \subseteq (Owners \X (0..2)) /\ invariantError \in BOOLEAN
          /\ lastAction \in {"init", "refresh", "advance", "loss", "pickup"}
          /\ staleAccepted \in BOOLEAN
NoOtherOwnerTasks == \A task \in tasks: task[1] = owner
MissingChildRefused == (owner = Chasm /\ ~childPresent /\ lastAction = "refresh") => invariantError
StalePickupRejected == ~staleAccepted
=============================================================================
