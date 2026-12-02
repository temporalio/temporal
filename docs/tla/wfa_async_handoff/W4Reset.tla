--------------------------- MODULE W4Reset ---------------------------
EXTENDS Naturals, TLC

CONSTANT AcceptOldToken
VARIABLES run, phase, owner, history, resetCut, oldToken, staleApplied, justReset
vars == <<run, phase, owner, history, resetCut, oldToken, staleApplied, justReset>>

Phases == {"absent", "scheduled", "running", "handed", "failed", "completed"}
Owners == {"none", "chasm", "legacy"}

Init == /\ run = 0 /\ phase = "absent" /\ owner = "none" /\ history = 0
        /\ resetCut = 0 /\ oldToken = FALSE /\ staleApplied = FALSE /\ justReset = FALSE

Schedule ==
  /\ run = 0 /\ history = 0 /\ phase = "absent"
  /\ phase' = "scheduled" /\ owner' = "chasm" /\ history' = 1 /\ justReset' = FALSE
  /\ UNCHANGED <<run, resetCut, oldToken, staleApplied>>

Pickup ==
  /\ run = 0 /\ phase = "scheduled"
  /\ phase' = "running" /\ oldToken' = TRUE /\ justReset' = FALSE
  /\ UNCHANGED <<run, owner, history, resetCut, staleApplied>>

RecordStart ==
  /\ run = 0 /\ history = 1 /\ phase \in {"running", "handed"}
  /\ history' = 2 /\ justReset' = FALSE
  /\ UNCHANGED <<run, phase, owner, resetCut, oldToken, staleApplied>>

Handoff ==
  /\ run = 0 /\ phase = "running"
  /\ phase' = "handed" /\ justReset' = FALSE
  /\ UNCHANGED <<run, owner, history, resetCut, oldToken, staleApplied>>

Complete ==
  /\ run = 0 /\ phase \in {"running", "handed"}
  /\ phase' = "completed" /\ owner' = "none" /\ history' = 3 /\ justReset' = FALSE
  /\ UNCHANGED <<run, resetCut, oldToken, staleApplied>>

Reset(cut) ==
  /\ run = 0 /\ cut \in 0..history
  /\ run' = 1 /\ resetCut' = cut /\ history' = cut /\ justReset' = TRUE
  /\ phase' = CASE cut = 0 -> "absent" [] cut = 1 -> "scheduled"
                   [] cut = 2 -> "failed" [] OTHER -> "completed"
  /\ owner' = IF cut = 1 THEN "chasm" ELSE "none"
  /\ UNCHANGED <<oldToken, staleApplied>>

ReuseID ==
  /\ run = 1 /\ phase \in {"absent", "failed", "completed"}
  /\ phase' = "scheduled" /\ owner' = "legacy" /\ justReset' = FALSE
  /\ UNCHANGED <<run, history, resetCut, oldToken, staleApplied>>

OldCompletion ==
  /\ run = 1 /\ oldToken /\ ~staleApplied
  /\ staleApplied' = AcceptOldToken
  /\ justReset' = FALSE
  /\ UNCHANGED <<run, phase, owner, history, resetCut, oldToken>>

Next == Schedule \/ Pickup \/ RecordStart \/ Handoff \/ Complete \/
        (\E cut \in 0..3: Reset(cut)) \/ ReuseID \/ OldCompletion
Spec == Init /\ [][Next]_vars

TypeOK == /\ run \in 0..1 /\ phase \in Phases /\ owner \in Owners
          /\ history \in 0..3 /\ resetCut \in 0..3
          /\ oldToken \in BOOLEAN /\ staleApplied \in BOOLEAN /\ justReset \in BOOLEAN
ResetUsesHistory == justReset =>
  /\ (resetCut = 0 => phase = "absent" /\ owner = "none")
  /\ (resetCut = 1 => phase = "scheduled" /\ owner = "chasm")
  /\ (resetCut = 2 => phase = "failed" /\ owner = "none")
  /\ (resetCut = 3 => phase = "completed" /\ owner = "none")
NoHandoffSnapshotInReset == justReset => phase # "handed"
OldRunTokenRejected == ~staleApplied
=============================================================================
