// Package syncreplication implements synchronous ("sync + hold") replication in the history service.
//
// A replicated write commits locally as usual and records a ReplicationBarrier in mutable state
// (ExecutionInfo.replication_barriers) for the transition it creates. The consumers of that
// transition -- the client response and the dispatch of the tasks it created -- are held until the
// passive cluster confirms, through EnsureReplicated, that it has the transition. The passive pulls
// whatever it is missing from the requester (SyncWorkflowState) and applies it with the normal
// replication rules. Nothing is ever rolled back: an unconfirmed write stays held until it is
// confirmed, released by its ASYNC fallback, or loses a failover.
package syncreplication

import commonsr "go.temporal.io/server/common/syncreplication"

// Aliases of the mutable-state barrier helpers, which live in common/syncreplication so that
// service/history/workflow can use them without an import cycle.
type (
	Spec          = commonsr.Spec
	Pending       = commonsr.Pending
	ReleaseReason = commonsr.ReleaseReason
)

const (
	KeyStart             = commonsr.KeyStart
	KeyClose             = commonsr.KeyClose
	NotReleased          = commonsr.NotReleased
	ReleasedConfirmed    = commonsr.ReleasedConfirmed
	ReleasedAsync        = commonsr.ReleasedAsync
	ReleasedDeadline     = commonsr.ReleasedDeadline
	ReleasedReceiverSide = commonsr.ReleasedReceiverSide
)

var (
	ActDispatchKey       = commonsr.ActDispatchKey
	CloseBarriers        = commonsr.CloseBarriers
	SpecFromRun          = commonsr.SpecFromRun
	ChildDispatchKey     = commonsr.ChildDispatchKey
	ChildCompleteKey     = commonsr.ChildCompleteKey
	ChildTaskBarriers    = commonsr.ChildTaskBarriers
	OnChildClosed        = commonsr.OnChildClosed
	ActCompleteKey       = commonsr.ActCompleteKey
	AddBarrier           = commonsr.AddBarrier
	OnActivityClosed     = commonsr.OnActivityClosed
	WorkflowTaskBarriers = commonsr.WorkflowTaskBarriers
	ActivityTaskBarriers = commonsr.ActivityTaskBarriers
	LocalRelease         = commonsr.LocalRelease
	LocalReleaseByAuthor = commonsr.LocalReleaseByAuthor
	HasTransition        = commonsr.HasTransition
	FormatVT             = commonsr.FormatVT
	KeyKind              = commonsr.KeyKind
)
