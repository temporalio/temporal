-------------------------- MODULE WFAOperators --------------------------
EXTENDS Integers, FiniteSets, TLC

\* Bounded abstraction of a single CHASM-owned WFA. The history/index, timeout
\* handlers, transaction rollback, and replication are intentionally not modeled.
CONSTANTS MaxEpoch, MaxGeneration, MaxTime
VARIABLES wfPaused, state, pauseRequested, resetPending, generation, epoch,
          queue, token, protectedToken, now, deadline, options, enabled, owner,
          badPickup
vars == <<wfPaused, state, pauseRequested, resetPending, generation, epoch,
          queue, token, protectedToken, now, deadline, options, enabled, owner,
          badPickup>>

Task(e, g, d) == <<e, g, d>>
Init ==
    /\ wfPaused = FALSE /\ state = "scheduled"
    /\ pauseRequested = FALSE /\ resetPending = FALSE
    /\ generation = 0 /\ epoch = 0 /\ now = 0 /\ deadline = 0
    /\ queue = {Task(0, 0, 0)}
    /\ token = -1 /\ protectedToken = -1
    /\ options = TRUE /\ enabled = TRUE /\ owner = "chasm"
    /\ badPickup = FALSE

WorkflowPause ==
    /\ ~wfPaused /\ epoch < MaxEpoch
    /\ state # "scheduled" \/ generation < MaxGeneration
    /\ wfPaused' = TRUE /\ epoch' = epoch + 1
    /\ generation' = IF state = "scheduled" THEN generation + 1 ELSE generation
    /\ protectedToken' = IF state = "running" THEN token ELSE -1
    /\ UNCHANGED <<state, pauseRequested, resetPending, queue, token, now,
                    deadline, options, enabled, owner, badPickup>>

WorkflowUnpause ==
    /\ wfPaused
    /\ wfPaused' = FALSE
    /\ queue' = IF state = "scheduled"
                 THEN queue \cup {Task(epoch, generation, deadline)} ELSE queue
    /\ UNCHANGED <<state, pauseRequested, resetPending, generation, epoch,
                    token, protectedToken, now, deadline, options, enabled,
                    owner, badPickup>>

Pickup(t) ==
    /\ state = "scheduled" /\ ~wfPaused /\ t \in queue
    /\ t[2] = generation /\ t[3] <= now
    /\ state' = "running" /\ token' = generation /\ queue' = queue \ {t}
    /\ badPickup' = (badPickup \/ (t[1] # epoch))
    /\ UNCHANGED <<wfPaused, pauseRequested, resetPending, generation, epoch,
                    protectedToken, now, deadline, options, enabled, owner>>

Drop(t) ==
    /\ t \in queue /\ (wfPaused \/ t[2] # generation \/ t[1] # epoch)
    /\ queue' = queue \ {t}
    /\ UNCHANGED <<wfPaused, state, pauseRequested, resetPending, generation,
                    epoch, token, protectedToken, now, deadline, options,
                    enabled, owner, badPickup>>

ActivityPause ==
    /\ state \in {"scheduled", "running"}
    /\ state # "scheduled" \/ generation < MaxGeneration
    /\ IF state = "scheduled"
          THEN /\ state' = "paused" /\ generation' = generation + 1
               /\ pauseRequested' = FALSE
          ELSE /\ state' = state /\ generation' = generation
               /\ pauseRequested' = TRUE
    /\ UNCHANGED <<wfPaused, resetPending, epoch, queue, token, protectedToken,
                    now, deadline, options, enabled, owner, badPickup>>

ActivityUnpause ==
    /\ (state = "paused" /\ generation < MaxGeneration) \/
       (state = "running" /\ pauseRequested)
    /\ IF state = "paused"
          THEN /\ state' = "scheduled" /\ generation' = generation + 1
               /\ queue' = queue \cup {Task(epoch, generation + 1, deadline)}
          ELSE /\ state' = state /\ generation' = generation /\ queue' = queue
    /\ pauseRequested' = FALSE
    /\ UNCHANGED <<wfPaused, resetPending, epoch, token, protectedToken, now,
                    deadline, options, enabled, owner, badPickup>>

Reset ==
    /\ state \in {"scheduled", "running", "paused"}
    /\ ~resetPending
    /\ state # "scheduled" \/ generation < MaxGeneration
    /\ IF state = "running"
          THEN /\ resetPending' = TRUE /\ generation' = generation
               /\ queue' = queue /\ deadline' = deadline
          ELSE IF state = "scheduled"
          THEN /\ resetPending' = FALSE /\ generation' = generation + 1
               /\ deadline' = now /\ queue' = queue \cup {Task(epoch, generation + 1, now)}
          ELSE /\ resetPending' = FALSE /\ generation' = generation
               /\ queue' = queue /\ deadline' = deadline
    /\ UNCHANGED <<wfPaused, state, pauseRequested, epoch, token, protectedToken,
                    now, options, enabled, owner, badPickup>>

Fail ==
    /\ state = "running" /\ generation < MaxGeneration
    /\ state' = IF pauseRequested THEN "paused" ELSE "scheduled"
    /\ generation' = generation + 1
    /\ deadline' = IF now < MaxTime THEN now + 1 ELSE now
    /\ queue' = IF pauseRequested THEN queue
                ELSE queue \cup {Task(epoch, generation + 1, deadline')}
    /\ token' = -1 /\ protectedToken' = -1
    /\ pauseRequested' = FALSE /\ resetPending' = FALSE
    /\ UNCHANGED <<wfPaused, epoch, now, options, enabled, owner, badPickup>>

Complete ==
    /\ state = "running"
    /\ state' = "done" /\ token' = -1 /\ protectedToken' = -1
    /\ pauseRequested' = FALSE /\ resetPending' = FALSE
    /\ UNCHANGED <<wfPaused, generation, epoch, queue, now, deadline, options,
                    enabled, owner, badPickup>>

UpdateOptions ==
    /\ state # "done" /\ generation < MaxGeneration
    /\ options \/ enabled
    /\ options' = ~options /\ generation' = generation + 1
    /\ queue' = IF state = "scheduled"
                THEN queue \cup {Task(epoch, generation + 1, deadline)} ELSE queue
    /\ UNCHANGED <<wfPaused, state, pauseRequested, resetPending, epoch, token,
                    protectedToken, now, deadline, enabled, owner, badPickup>>

ToggleGate ==
    /\ enabled' = ~enabled
    /\ UNCHANGED <<wfPaused, state, pauseRequested, resetPending, generation,
                    epoch, queue, token, protectedToken, now, deadline, options,
                    owner, badPickup>>

Tick ==
    /\ now < MaxTime /\ now' = now + 1
    /\ UNCHANGED <<wfPaused, state, pauseRequested, resetPending, generation,
                    epoch, queue, token, protectedToken, deadline, options,
                    enabled, owner, badPickup>>

Next == WorkflowPause \/ WorkflowUnpause \/ ActivityPause \/ ActivityUnpause \/
        Reset \/ Fail \/ Complete \/ UpdateOptions \/ ToggleGate \/ Tick \/
        (\E t \in queue: Pickup(t) \/ Drop(t))
Spec == Init /\ [][Next]_vars

TypeOK == /\ wfPaused \in BOOLEAN /\ state \in {"scheduled", "running", "paused", "done"}
          /\ generation \in 0..MaxGeneration /\ epoch \in 0..MaxEpoch
          /\ now \in 0..MaxTime /\ deadline \in 0..MaxTime
          /\ queue \subseteq (0..MaxEpoch) \X (0..MaxGeneration) \X (0..MaxTime)
          /\ token \in {-1} \cup (0..MaxGeneration)
          /\ protectedToken \in {-1} \cup (0..MaxGeneration)
          /\ options \in BOOLEAN /\ enabled \in BOOLEAN /\ owner = "chasm"
          /\ pauseRequested \in BOOLEAN /\ resetPending \in BOOLEAN /\ badPickup \in BOOLEAN
OwnerStable == owner = "chasm"
NoStalePickup == ~badPickup
LiveTokenPreserved == protectedToken # -1 => state = "running" /\ token = protectedToken
DispatchAvailable == (state = "scheduled" /\ ~wfPaused) =>
    Task(epoch, generation, deadline) \in queue
=============================================================================
