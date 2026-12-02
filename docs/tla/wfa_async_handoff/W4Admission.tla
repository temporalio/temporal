-------------------------- MODULE W4Admission --------------------------
EXTENDS TLC

CONSTANTS GuardAdmission, GuardModeChange
VARIABLES namespace, mode, admitted
vars == <<namespace, mode, admitted>>

Init == /\ namespace \in {"local", "replicated"}
        /\ mode \in {"history", "state"} /\ admitted = FALSE

Admit ==
  /\ ~admitted
  /\ ~GuardAdmission \/ namespace = "local" \/ mode = "state"
  /\ admitted' = TRUE
  /\ UNCHANGED <<namespace, mode>>

ChangeMode(nextMode) ==
  /\ nextMode \in {"history", "state"} /\ nextMode # mode
  /\ ~GuardModeChange \/ ~admitted \/ namespace = "local" \/ nextMode = "state"
  /\ mode' = nextMode
  /\ UNCHANGED <<namespace, admitted>>

Next == Admit \/ (\E nextMode \in {"history", "state"}: ChangeMode(nextMode))
Spec == Init /\ [][Next]_vars
TypeOK == /\ namespace \in {"local", "replicated"} /\ mode \in {"history", "state"}
          /\ admitted \in BOOLEAN
ReplicatedWorkHasStateReplication == (admitted /\ namespace = "replicated") => mode = "state"
=============================================================================
