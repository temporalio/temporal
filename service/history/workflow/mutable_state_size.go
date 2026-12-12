package workflow

// The cache charges each workflow context for the heap it retains, so the size must reflect
// Go's in-memory representation rather than the protobuf wire size. A protobuf message kept in
// a pending-state map costs substantially more on the heap than its serialized form: the Go
// struct occupies a size class, its pointer fields point at separately allocated nested
// messages and strings, and the forward and reverse maps each contribute a slot. The extra
// cost is roughly constant per message and dominated by the number of messages, not their
// payload bytes. These values were calibrated against GC-settled live heap for the shapes in
// context_approximate_size_test.go (many small activities, many timers, and one large payload).
const (
	// A pending activity is a 512 B ActivityInfo struct with about eight populated pointer
	// fields (timestamps, durations, activity type, IDs) plus slots in pendingActivityInfoIDs
	// and pendingActivityIDToEventID.
	activityInfoHeapOverhead = 1000

	// A pending timer is a 96 B TimerInfo struct with a timestamp pointer and a timer ID
	// string, plus slots in pendingTimerInfoIDs and pendingTimerEventIDToID.
	timerInfoHeapOverhead = 240

	// Child executions, cancellation requests and external signals have the same shape:
	// a protobuf struct with a few nested fields held in two maps.
	childExecutionInfoHeapOverhead = 500
	requestCancelInfoHeapOverhead  = 250
	signalInfoHeapOverhead         = 250
	signalRequestedIDHeapOverhead  = 48

	// Fixed overhead of the workflow context itself: ContextImpl and MutableStateImpl
	// structs, the history builder, task generator, and their empty maps.
	contextHeapOverhead = 8000
)

// GetApproximateInMemorySize returns the estimated number of heap bytes retained by the
// mutable state. GetApproximatePersistedSize counts only protobuf wire bytes, which has no
// term for the Go object overhead described above and therefore undercounts a workflow with
// many small pending messages by roughly an order of magnitude. This method adds a fixed
// cost for each pending message; the work is O(1) and uses no reflection, so it is safe to
// call from ContextImpl.ApproximateSize on every cache release.
func (ms *MutableStateImpl) GetApproximateInMemorySize() int {
	size := ms.GetApproximatePersistedSize() + contextHeapOverhead
	size += activityInfoHeapOverhead * len(ms.pendingActivityInfoIDs)
	size += timerInfoHeapOverhead * len(ms.pendingTimerInfoIDs)
	size += childExecutionInfoHeapOverhead * len(ms.pendingChildExecutionInfoIDs)
	size += requestCancelInfoHeapOverhead * len(ms.pendingRequestCancelInfoIDs)
	size += signalInfoHeapOverhead * len(ms.pendingSignalInfoIDs)
	size += signalRequestedIDHeapOverhead * len(ms.pendingSignalRequestedIDs)
	return size
}
