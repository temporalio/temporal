-------------------------- MODULE W4Replication --------------------------
EXTENDS Naturals, TLC

CONSTANT AtomicApply
VARIABLES source, target, sourceRevision, targetChildRevision,
          targetProjectionRevision, active, badActivation
vars == <<source, target, sourceRevision, targetChildRevision,
          targetProjectionRevision, active, badActivation>>

Snapshot == [child: BOOLEAN, projection: BOOLEAN, attempt: 0..2]
Init == /\ source = [child |-> FALSE, projection |-> FALSE, attempt |-> 0]
        /\ target = source
        /\ sourceRevision = 0 /\ targetChildRevision = 0
        /\ targetProjectionRevision = 0 /\ active = "source"
        /\ badActivation = FALSE

Schedule == /\ active = "source" /\ sourceRevision = 0
            /\ source' = [child |-> TRUE, projection |-> TRUE, attempt |-> 1]
            /\ sourceRevision' = 1
            /\ UNCHANGED <<target, targetChildRevision, targetProjectionRevision, active, badActivation>>

Retry == /\ active = "source" /\ sourceRevision = 1
         /\ source' = [source EXCEPT !.attempt = 2]
         /\ sourceRevision' = 2
         /\ UNCHANGED <<target, targetChildRevision, targetProjectionRevision, active, badActivation>>

Close == /\ active = "source" /\ sourceRevision = 2
         /\ source' = [child |-> FALSE, projection |-> FALSE, attempt |-> 0]
         /\ sourceRevision' = 3
         /\ UNCHANGED <<target, targetChildRevision, targetProjectionRevision, active, badActivation>>

ApplySnapshot == /\ active = "source" /\ AtomicApply
                 /\ targetChildRevision < sourceRevision
                 /\ target' = source
                 /\ targetChildRevision' = sourceRevision
                 /\ targetProjectionRevision' = sourceRevision
                 /\ UNCHANGED <<source, sourceRevision, active, badActivation>>

ApplyChild == /\ active = "source" /\ ~AtomicApply
              /\ targetChildRevision < sourceRevision
              /\ target' = [target EXCEPT !.child = source.child, !.attempt = source.attempt]
              /\ targetChildRevision' = sourceRevision
              /\ UNCHANGED <<source, sourceRevision, targetProjectionRevision, active, badActivation>>

ApplyProjection == /\ active = "source" /\ ~AtomicApply
                   /\ targetProjectionRevision < sourceRevision
                   /\ target' = [target EXCEPT !.projection = source.projection]
                   /\ targetProjectionRevision' = sourceRevision
                   /\ UNCHANGED <<source, sourceRevision, targetChildRevision, active, badActivation>>

Failover == /\ active = "source"
            /\ targetChildRevision = sourceRevision
            /\ targetProjectionRevision = sourceRevision
            /\ active' = "target"
            /\ UNCHANGED <<source, target, sourceRevision, targetChildRevision, targetProjectionRevision, badActivation>>

Refresh == /\ active = "target"
           /\ badActivation' = (badActivation \/ (target.projection /\ ~target.child))
           /\ UNCHANGED <<source, target, sourceRevision, targetChildRevision, targetProjectionRevision, active>>

Next == Schedule \/ Retry \/ Close \/ ApplySnapshot \/ ApplyChild \/ ApplyProjection \/ Failover \/ Refresh
Spec == Init /\ [][Next]_vars
TypeOK == /\ source \in Snapshot /\ target \in Snapshot
          /\ sourceRevision \in 0..3 /\ targetChildRevision \in 0..3
          /\ targetProjectionRevision \in 0..3 /\ active \in {"source", "target"}
          /\ badActivation \in BOOLEAN
ConsistentAppliedState == target.child = target.projection
NoWrongActivation == ~badActivation
=============================================================================
