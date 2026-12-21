package replication

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/shard"
	"go.temporal.io/server/service/history/tasks"
)

// Indexes of the scopes in a replication reader's QueueReaderState. The tiered stack saves the
// overall, HIGH and LOW scopes. While lanes exist, a lane stream sender saves the default HIGH
// lane's own position after them, and then one scope per lane.
const (
	laneReaderOverallScopeIndex     = 0
	laneReaderHighScopeIndex        = 1
	laneReaderDefaultLaneScopeIndex = 3
	laneReaderFirstLaneScopeIndex   = 4
)

// restoredLaneKeyPrefix starts the provisional key of a lane restored from the reader state. Policy
// lane keys must not start with it.
const restoredLaneKeyPrefix = "restored:"

// senderLaneSnapshot is a copy of one lane's state, taken under the registry mutex so that the
// sender can use it without holding the lock. It can be out of date as soon as it is returned.
// Its namespace IDs and scope predicate are shared with the registry, so callers must not modify
// them.
type senderLaneSnapshot struct {
	id         string
	logicalKey string
	filter     LaneFilter
	scope      queues.Scope
	// cursor is the exclusive end of the tasks the lane has sent.
	cursor int64
	// acked is the receiver's acknowledged position on the lane, which never passes the lane's
	// boundary, and ackedTime the time of the task at that position.
	acked     int64
	ackedTime time.Time
	// retiring is set once the lane's retirement is requested, and on a lane restored with a
	// fixed boundary. The boundary is the scope's exclusive end, math.MaxInt64 until it is fixed.
	retiring bool
	// paused is whether the receiver's last ack paused the lane.
	paused bool
}

// senderLane is the registry's state of one lane. Only the registry reads or changes it, under
// its mutex.
type senderLane struct {
	senderLaneSnapshot
	// leases is 1 while the lane's send loop holds the lane's send lease, and 0 otherwise.
	leases int
	// pending is set on a lane created while the default lane had a range in flight or owed a
	// recovery pass. A pending lane is saved with the reader state, but cannot send until the
	// default lane has neither.
	pending bool
	// restored is set on a lane restored from the reader state until a lane in the policy's
	// answer claims it. Until then, its key is provisional.
	restored bool
}

// lanePauseChange is a change, reported by a receiver ack, to whether a lane is paused.
type lanePauseChange struct {
	logicalKey string
	paused     bool
}

// retirementReady reports whether the lane can retire: its retirement was requested, its boundary
// is fixed and acknowledged by the receiver, and no send of the lane is in flight. The caller
// holds the registry mutex.
func (lane *senderLane) retirementReady() bool {
	return lane.retiring && !lane.pending && lane.leases == 0 &&
		lane.scope.Range.ExclusiveMax.TaskID != math.MaxInt64 && lane.acked >= lane.scope.Range.ExclusiveMax.TaskID
}

// senderLaneRegistry tracks the lanes of one lane stream sender. It decides, for every HIGH
// priority task, whether a lane or the default HIGH lane sends it, so that each task is sent by
// exactly one of them.
//
// A lane owns the tasks its scope selects: the tasks of its namespaces from the scope's start,
// and, once the lane's boundary is fixed, before the boundary. The default lane skips those tasks.
// Tasks pass between the default lane and a lane by these rules:
//   - A new lane starts sending where the default lane has finished. The default lane may be
//     sending a range when the lane is created, so the lane stays pending, and cannot send,
//     until every range in flight has completed. If a default range fails, the next one is a
//     recovery pass that also sends the pending lanes' tasks, and the lanes start after it.
//   - A retiring lane keeps sending until it has caught up with every range the default lane has
//     reserved. Its boundary, the scope's exclusive end, is then fixed at the position it has
//     sent through, and the default lane sends the lane's namespaces from there on. Once the
//     receiver acknowledges the boundary, the sender sends the lane's retirement marker and
//     removes the lane.
//   - A lane's send loop holds the lane's send lease while it sends a range, and the default lane
//     reserves each range it sends. A boundary is only fixed, and a lane only removed, while no
//     send of the lane is in flight.
//   - The receiver can pause a lane in its acks. While a lane is paused, it does not send,
//     its retirement cannot be requested, its boundary is not fixed, and its retirement
//     marker is not sent.
//
// Each lane's scope is saved with the shard's queue reader state, so that lanes resume after the
// shard moves. A lane's key and ID are not saved. A restored lane gets a new ID and a provisional
// key, until the lane in the policy's answer with the same filter claims it.
//
// The registry logs one event for each lane transition. Every event carries the lane's whole
// state and the default lane's cursors, so that a split or a retirement handoff can be
// checked from that one record.
type senderLaneRegistry struct {
	mu sync.Mutex
	// defaultReservedCursor is the end of the furthest range the default lane has reserved, and
	// defaultCompletedCursor the end of the furthest range it has finished sending.
	defaultReservedCursor  int64
	defaultCompletedCursor int64
	// defaultLeases counts the default lane's ranges in flight.
	defaultLeases int
	// defaultRecoveryPending is set when a default range fails or the default lane must replay
	// from an earlier position. The next default range then also sends the pending lanes' tasks.
	defaultRecoveryPending bool
	byKey                  map[string]*senderLane
	byID                   map[string]*senderLane
	generateLaneID         func() string
	// changed is the channel that Changed returns. notifyChanged closes and replaces it.
	changed chan struct{}
	logger  log.Logger
}

// newSenderLaneRegistry creates a registry whose default lane has sent everything before
// persistedDefaultCursor, and restores a lane from each of the persisted lane scopes.
func newSenderLaneRegistry(persistedDefaultCursor int64, persisted []*persistencespb.QueueSliceScope, logger log.Logger) (*senderLaneRegistry, error) {
	r := &senderLaneRegistry{
		defaultReservedCursor:  persistedDefaultCursor,
		defaultCompletedCursor: persistedDefaultCursor,
		byKey:                  make(map[string]*senderLane, len(persisted)),
		byID:                   make(map[string]*senderLane, len(persisted)),
		generateLaneID:         uuid.NewString,
		changed:                make(chan struct{}),
		logger:                 logger,
	}
	owners := make(map[namespace.ID]int)
	for i, persistenceScope := range persisted {
		if persistenceScope.GetPredicate().GetPredicateType() != enumsspb.PREDICATE_TYPE_NAMESPACE_ID {
			return nil, fmt.Errorf("persisted replication lane %d: scope is not a namespace filter", i)
		}
		rangeState := persistenceScope.GetRange()
		if rangeState.GetInclusiveMin() == nil || rangeState.GetExclusiveMax() == nil {
			return nil, fmt.Errorf("persisted replication lane %d is missing its range", i)
		}
		if queues.FromPersistenceTaskKey(rangeState.GetInclusiveMin()).CompareTo(queues.FromPersistenceTaskKey(rangeState.GetExclusiveMax())) > 0 {
			return nil, fmt.Errorf("persisted replication lane %d has an inverted range", i)
		}
		// Lanes are saved without a namespace ID table, so their namespace IDs are always strings.
		scope, unresolved := queues.FromPersistenceScope(persistenceScope, nil)
		if unresolved {
			return nil, fmt.Errorf("persisted replication lane %d has unresolvable namespace indexes", i)
		}
		filter, err := laneFilterFromScope(scope)
		if err != nil {
			return nil, fmt.Errorf("persisted replication lane %d: %w", i, err)
		}
		for _, namespaceID := range filter.NamespaceIDs {
			if other, ok := owners[namespaceID]; ok {
				return nil, fmt.Errorf("persisted replication lanes %d and %d both own namespace %q", other, i, namespaceID)
			}
			owners[namespaceID] = i
		}
		// Filters are disjoint, so a lane's first namespace ID is unique among restored lanes.
		lane := r.newLane(restoredLaneKeyPrefix+filter.NamespaceIDs[0].String(), filter, scope)
		lane.restored = true
		r.byKey[lane.logicalKey] = lane
		r.byID[lane.id] = lane
	}
	for _, lane := range r.byKey {
		r.logger.Info("Restored a replication lane.", r.laneEventTags(lane)...)
	}
	return r, nil
}

// Changed returns a channel that is closed the next time the registry changes in a way a sender
// may be waiting for: a lane is created or removed, a lane's retirement is requested, a pending
// lane can start sending, a retiring lane's boundary is fixed or it becomes ready to retire, a
// lane's acknowledged position advances, the receiver pauses or resumes a lane, or the default
// lane must make a recovery pass. To wait without missing a change, take the channel before
// checking the registry, and wait on it only if the check fails. A closed channel stays closed,
// so take a new one for every wait.
func (r *senderLaneRegistry) Changed() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.changed
}

// notifyChanged closes the channel that Changed returns, which wakes every waiter, and installs
// a new one for later waits. The caller holds mu, so each channel is closed exactly once.
func (r *senderLaneRegistry) notifyChanged() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *senderLaneRegistry) newLane(logicalKey string, filter LaneFilter, scope queues.Scope) *senderLane {
	laneID := r.generateLaneID()
	for {
		if _, exists := r.byID[laneID]; !exists {
			break
		}
		laneID = r.generateLaneID()
	}
	return &senderLane{senderLaneSnapshot: senderLaneSnapshot{
		id:         laneID,
		logicalKey: logicalKey,
		filter:     LaneFilter{NamespaceIDs: slices.Clone(filter.NamespaceIDs)},
		scope:      scope,
		cursor:     scope.Range.InclusiveMin.TaskID,
		retiring:   scope.Range.ExclusiveMax.TaskID != math.MaxInt64,
	}}
}

// Create adds a lane for logicalKey if none exists, owning the tasks that filter selects from
// floor. The lane cannot send until every default range in flight has completed, so that the
// default lane and the new lane never both own a task.
func (r *senderLaneRegistry) Create(logicalKey string, filter LaneFilter, floor int64) (senderLaneSnapshot, bool, error) {
	if logicalKey == "" {
		return senderLaneSnapshot{}, false, errors.New("replication lane logical key is empty")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if lane, ok := r.byKey[logicalKey]; ok {
		return lane.senderLaneSnapshot, false, nil
	}
	lane := r.newLane(logicalKey, filter, laneScope(filter, floor))
	if r.defaultLeases == 0 && !r.defaultRecoveryPending {
		lane.cursor = max(lane.cursor, r.defaultCompletedCursor)
	} else {
		lane.pending = true
	}
	r.byKey[logicalKey] = lane
	r.byID[lane.id] = lane
	r.notifyChanged()
	r.logger.Info("Created a replication lane.", r.laneEventTags(lane)...)
	return lane.senderLaneSnapshot, true, nil
}

// SnapshotByID returns a snapshot of the lane with ID laneID.
func (r *senderLaneRegistry) SnapshotByID(laneID string) (senderLaneSnapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byID[laneID]
	if !ok {
		return senderLaneSnapshot{}, false
	}
	return lane.senderLaneSnapshot, true
}

// SnapshotByKey returns a snapshot of the lane with logicalKey.
func (r *senderLaneRegistry) SnapshotByKey(logicalKey string) (senderLaneSnapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byKey[logicalKey]
	if !ok {
		return senderLaneSnapshot{}, false
	}
	return lane.senderLaneSnapshot, true
}

// Snapshots returns a snapshot of every lane, in no particular order.
func (r *senderLaneRegistry) Snapshots() []senderLaneSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]senderLaneSnapshot, 0, len(r.byKey))
	for _, lane := range r.byKey {
		out = append(out, lane.senderLaneSnapshot)
	}
	return out
}

// ObserveAcks records the lane positions and pauses from a receiver ack, and returns the lanes
// whose pause changed. A lane's acknowledged position never moves backwards, and never past its
// boundary. A lane missing from the ack keeps its pause. When a position or a pause changes, or
// a resumed lane's boundary can now be fixed, ObserveAcks wakes the waiters on Changed.
func (r *senderLaneRegistry) ObserveAcks(states map[string]*replicationspb.ReplicationState) []lanePauseChange {
	r.mu.Lock()
	defer r.mu.Unlock()
	changed := false
	var pauseChanges []lanePauseChange
	for laneID, state := range states {
		lane, ok := r.byID[laneID]
		if !ok {
			continue
		}
		if acked := min(state.GetInclusiveLowWatermark(), lane.scope.Range.ExclusiveMax.TaskID); acked > lane.acked {
			lane.acked = acked
			lane.ackedTime = state.GetInclusiveLowWatermarkTime().AsTime()
			changed = true
		}
		if paused := state.GetFlowControlCommand() == enumsspb.REPLICATION_FLOW_CONTROL_COMMAND_PAUSE; paused != lane.paused {
			lane.paused = paused
			changed = true
			pauseChanges = append(pauseChanges, lanePauseChange{logicalKey: lane.logicalKey, paused: paused})
			if paused {
				r.logger.Info("Receiver paused a replication lane.", r.laneEventTags(lane)...)
			} else {
				r.logger.Info("Receiver resumed a replication lane.", r.laneEventTags(lane)...)
			}
		}
		if r.boundRetiringLane(lane) {
			changed = true
		}
	}
	if changed {
		r.notifyChanged()
	}
	return pauseChanges
}

// Paused reports whether the receiver has paused a lane.
func (r *senderLaneRegistry) Paused(logicalKey string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byKey[logicalKey]
	return ok && lane.paused
}

// RequestRetirement starts retiring a lane. It returns false if the lane does not exist, is
// already retiring, or is paused: a paused lane keeps its open-ended ownership until it resumes.
// The lane keeps sending until it has caught up with every range the default lane has reserved.
// Its boundary is then fixed at the position it has sent through, and the default lane sends the
// lane's namespaces from there on. Once fixed, the boundary never moves, because the default
// lane may already have reserved tasks after it. The lane stays registered until the receiver
// acknowledges its boundary.
func (r *senderLaneRegistry) RequestRetirement(logicalKey string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byKey[logicalKey]
	if !ok || lane.retiring || lane.paused {
		return false
	}
	lane.retiring = true
	r.logger.Info("Requested retirement of a replication lane.", r.laneEventTags(lane)...)
	r.boundRetiringLane(lane)
	r.notifyChanged()
	return true
}

// boundRetiringLane fixes a retiring lane's boundary at its cursor, and reports whether it did.
// It does so only once the lane is neither pending nor paused, holds no send lease, and has
// caught up with every range the default lane has reserved. While new default ranges stay ahead
// of the lane, its boundary stays open. Once fixed, the boundary is saved and never moves. The
// caller holds mu.
func (r *senderLaneRegistry) boundRetiringLane(lane *senderLane) bool {
	if !lane.retiring || lane.pending || lane.paused || lane.leases != 0 || lane.scope.Range.ExclusiveMax.TaskID != math.MaxInt64 || lane.cursor < r.defaultReservedCursor {
		return false
	}
	lane.scope.Range.ExclusiveMax = tasks.NewImmediateKey(lane.cursor)
	r.logger.Info("Fixed the retirement boundary of a replication lane.", r.laneEventTags(lane)...)
	return true
}

// ClaimRestored gives logicalKey to the restored lane with filter's namespaces, if no lane has
// the key yet and that lane is not retiring, and reports whether it did. The sender calls it for
// each lane in the policy's answer, so that a restored lane continues under the policy's key. An
// empty key or a provisional one never claims a lane.
func (r *senderLaneRegistry) ClaimRestored(logicalKey string, filter LaneFilter) bool {
	if logicalKey == "" || strings.HasPrefix(logicalKey, restoredLaneKeyPrefix) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.byKey[logicalKey]; ok {
		return false
	}
	for provisionalKey, lane := range r.byKey {
		if lane.restored && !lane.retiring && sameLaneFilter(lane.filter, filter) {
			delete(r.byKey, provisionalKey)
			lane.logicalKey = logicalKey
			lane.restored = false
			r.byKey[logicalKey] = lane
			r.logger.Info("A policy lane claimed a restored replication lane.", r.laneEventTags(lane)...)
			return true
		}
	}
	return false
}

// ReadyRetirements returns the lanes that can retire: their boundary is fixed and acknowledged,
// no send of theirs is in flight, and the receiver has not paused them. The sender then sends
// each one's retirement marker and calls CompleteRetirement. The default lane keeps sending
// meanwhile.
func (r *senderLaneRegistry) ReadyRetirements() []senderLaneSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []senderLaneSnapshot
	for _, lane := range r.byKey {
		if lane.retirementReady() && !lane.paused {
			out = append(out, lane.senderLaneSnapshot)
		}
	}
	return out
}

// CompleteRetirement removes a retiring lane after its retirement marker was sent.
// A pause arriving after ReadyRetirements cannot recall a marker already in flight.
// Completion remains safe because the entire finite prefix was acknowledged before send.
func (r *senderLaneRegistry) CompleteRetirement(laneID string) (senderLaneSnapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byID[laneID]
	if !ok || !lane.retirementReady() {
		return senderLaneSnapshot{}, false
	}
	delete(r.byID, laneID)
	delete(r.byKey, lane.logicalKey)
	r.notifyChanged()
	r.logger.Info("Retired a replication lane.", r.laneEventTags(lane)...)
	return lane.senderLaneSnapshot, true
}

// Acquire takes the lane's send lease, which its send loop holds while it sends one range. While
// the lease is held, the lane's cursor can still move, so the registry neither fixes the lane's
// boundary nor removes the lane. Acquire fails if the lease is held, if the lane is pending or
// paused, or if the lane is retiring and the receiver has acknowledged its boundary, so that
// nothing is left to send.
func (r *senderLaneRegistry) Acquire(laneID string) (senderLaneSnapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byID[laneID]
	if !ok || lane.pending || lane.paused || lane.leases != 0 {
		return senderLaneSnapshot{}, false
	}
	if lane.retiring && lane.scope.Range.ExclusiveMax.TaskID != math.MaxInt64 && lane.acked >= lane.scope.Range.ExclusiveMax.TaskID {
		return senderLaneSnapshot{}, false
	}
	lane.leases++
	return lane.senderLaneSnapshot, true
}

// Release ends the send lease that Acquire took. For a retiring lane, it then fixes the boundary
// if it can, and wakes the waiters on Changed when the boundary is fixed or the lane can retire.
func (r *senderLaneRegistry) Release(laneID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byID[laneID]
	if !ok || lane.leases == 0 {
		return
	}
	lane.leases--
	if lane.leases == 0 && lane.retiring {
		if r.boundRetiringLane(lane) || lane.retirementReady() {
			r.notifyChanged()
		}
	}
}

// AdvanceLaneCursor records that the lane has sent every task before to. Only the holder of the
// lane's send lease calls it, after a send succeeds.
func (r *senderLaneRegistry) AdvanceLaneCursor(laneID string, to int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if lane, ok := r.byID[laneID]; ok && to > lane.cursor {
		lane.cursor = to
	}
}

// AcquireDefault reserves a range ending at endExclusive for the default lane to send. It returns
// a function that names the lane that owns a task, or "" for a task the default lane sends. The
// function is nil when no lane owns tasks, because there are no lanes or all of them are pending.
// AcquireDefault returns false while a new lane is pending, unless this range is the recovery
// pass that also sends the pending lanes' tasks. A retiring lane with a fixed boundary owns only
// the tasks before it, so the default lane sends the rest.
func (r *senderLaneRegistry) AcquireDefault(endExclusive int64) (func(tasks.Task) string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	recovering := r.defaultLeases == 0 && r.defaultRecoveryPending
	for _, lane := range r.byKey {
		if lane.pending && !recovering {
			return nil, false
		}
	}
	if recovering {
		r.defaultRecoveryPending = false
	}
	r.defaultLeases++
	if endExclusive > r.defaultReservedCursor {
		r.defaultReservedCursor = endExclusive
	}
	type ownedScope struct {
		logicalKey string
		scope      queues.Scope
	}
	scopes := make([]ownedScope, 0, len(r.byKey))
	for _, lane := range r.byKey {
		if lane.pending {
			// Recovery must re-cover pending scopes on the default lane before handoff.
			continue
		}
		scopes = append(scopes, ownedScope{logicalKey: lane.logicalKey, scope: lane.scope})
	}
	if len(scopes) == 0 {
		return nil, true
	}
	return func(task tasks.Task) string {
		for i := range scopes {
			if scopes[i].scope.Contains(task) {
				return scopes[i].logicalKey
			}
		}
		return ""
	}, true
}

// ReleaseDefault ends a default range reserved by AcquireDefault. A range that did not
// complete forces a recovery pass before any pending lane can start. Once no default range is
// in flight and no recovery pass is owed, pending lanes start sending where the default lane has
// finished.
func (r *senderLaneRegistry) ReleaseDefault(endExclusive int64, completed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if completed {
		r.defaultCompletedCursor = max(r.defaultCompletedCursor, endExclusive)
	} else {
		r.defaultRecoveryPending = true
	}
	if r.defaultLeases > 0 {
		r.defaultLeases--
	}
	if r.defaultLeases != 0 || r.defaultRecoveryPending {
		return
	}
	changed := false
	for _, lane := range r.byKey {
		if lane.pending {
			lane.cursor = max(lane.cursor, r.defaultCompletedCursor)
			lane.pending = false
			r.logger.Info("Completed the default lane handoff to a replication lane.", r.laneEventTags(lane)...)
			r.boundRetiringLane(lane)
			changed = true
		}
	}
	if changed {
		r.notifyChanged()
	}
}

// DefaultReservedCursor returns the end of the furthest range the default lane has reserved.
func (r *senderLaneRegistry) DefaultReservedCursor() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.defaultReservedCursor
}

// RequireDefaultRecovery makes the default lane replay from floor before any new lane can start.
// It moves the default lane's completed position back to floor, so that a new lane cannot start
// past tasks the default lane must send again, and keeps new lanes pending until the replay
// completes.
func (r *senderLaneRegistry) RequireDefaultRecovery(floor int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logger.Info("Required a default lane replay before any lane handoff.",
		tag.NewInt64("default-replay-floor", floor),
		tag.NewInt64("default-completed-cursor", r.defaultCompletedCursor))
	r.defaultCompletedCursor = min(r.defaultCompletedCursor, floor)
	r.defaultRecoveryPending = true
	r.notifyChanged()
}

// ResumeFloor returns the lowest resume point across lanes, with the ack time of the lane
// that sets it. The time is zero when that lane has never been acked: its resume point is
// its scope floor, which has no ack time.
func (r *senderLaneRegistry) ResumeFloor() (int64, time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.byKey) == 0 {
		return 0, time.Time{}, false
	}
	floor := int64(math.MaxInt64)
	var floorTime time.Time
	for _, lane := range r.byKey {
		if resume := max(lane.scope.Range.InclusiveMin.TaskID, lane.acked); resume < floor {
			floor = resume
			floorTime = lane.ackedTime
		}
	}
	return floor, floorTime, true
}

// Forget drops a lane without retiring it. The sender calls it only for a lane restored from
// the reader state that has not sent on this stream, and re-sends the lane's tasks on the
// default lane.
func (r *senderLaneRegistry) Forget(logicalKey string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lane, ok := r.byKey[logicalKey]
	if !ok {
		return
	}
	delete(r.byKey, logicalKey)
	delete(r.byID, lane.id)
	r.notifyChanged()
	r.logger.Info("Dropped a restored replication lane.", r.laneEventTags(lane)...)
}

// ClearLanes drops all lane state. The sender calls it when the receiver does not support
// lanes. The default lane then re-covers the lane ranges from their resume floor.
func (r *senderLaneRegistry) ClearLanes() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, lane := range r.byKey {
		r.logger.Info("Cleared a replication lane.", r.laneEventTags(lane)...)
	}
	clear(r.byKey)
	clear(r.byID)
	r.notifyChanged()
}

// BuildReaderState returns the reader state to persist for a receiver ack. While lanes exist, it
// adds the default HIGH lane's position after the overall, HIGH and LOW scopes, and then each
// lane's scope from its resume point. The overall and HIGH scopes start no later than any lane's
// resume point, so a sender that ignores lanes still re-sends every lane's tasks.
func (r *senderLaneRegistry) BuildReaderState(attr *replicationspb.SyncReplicationState) *persistencespb.QueueReaderState {
	r.mu.Lock()
	defer r.mu.Unlock()

	state := buildTieredReaderState(attr)
	if len(r.byKey) == 0 {
		return state
	}
	state.Scopes = append(state.Scopes, universalReaderScope(attr.GetHighPriorityState().GetInclusiveLowWatermark()))
	lanes := slices.Collect(maps.Values(r.byKey))
	slices.SortFunc(lanes, func(a, b *senderLane) int {
		return cmp.Compare(a.filter.NamespaceIDs[0], b.filter.NamespaceIDs[0])
	})
	for _, lane := range lanes {
		resume := min(max(lane.scope.Range.InclusiveMin.TaskID, lane.acked), lane.scope.Range.ExclusiveMax.TaskID)
		scope := lane.scope
		scope.Range.InclusiveMin = tasks.NewImmediateKey(resume)
		state.Scopes = append(state.Scopes, queues.ToPersistenceScope(scope, nil))
		state.Scopes[laneReaderOverallScopeIndex].Range.InclusiveMin.TaskId = min(
			state.Scopes[laneReaderOverallScopeIndex].Range.InclusiveMin.TaskId,
			resume,
		)
		state.Scopes[laneReaderHighScopeIndex].Range.InclusiveMin.TaskId = min(
			state.Scopes[laneReaderHighScopeIndex].Range.InclusiveMin.TaskId,
			resume,
		)
	}
	return state
}

// laneEventTags describes a lane and the default lane's cursors for a lane event. A scope end
// of math.MaxInt64 means the lane's range is open. It is called with the registry mutex held.
func (r *senderLaneRegistry) laneEventTags(lane *senderLane) []tag.Tag {
	namespaceIDs := make([]string, len(lane.filter.NamespaceIDs))
	for i, namespaceID := range lane.filter.NamespaceIDs {
		namespaceIDs[i] = namespaceID.String()
	}
	return []tag.Tag{
		tag.NewStringTag("lane", lane.id),
		tag.NewStringTag("lane-key", lane.logicalKey),
		tag.NewStringsTag("lane-namespace-ids", namespaceIDs),
		tag.NewInt64("lane-scope-min", lane.scope.Range.InclusiveMin.TaskID),
		tag.NewInt64("lane-scope-end", lane.scope.Range.ExclusiveMax.TaskID),
		tag.NewInt64("lane-cursor", lane.cursor),
		tag.NewInt64("lane-acked", lane.acked),
		tag.NewBoolTag("lane-pending", lane.pending),
		tag.NewBoolTag("lane-retiring", lane.retiring),
		tag.NewBoolTag("lane-paused", lane.paused),
		tag.NewBoolTag("lane-restored", lane.restored),
		tag.NewInt64("default-reserved-cursor", r.defaultReservedCursor),
		tag.NewInt64("default-completed-cursor", r.defaultCompletedCursor),
	}
}

// universalReaderScope is a persisted scope over every task from inclusiveMin.
func universalReaderScope(inclusiveMin int64) *persistencespb.QueueSliceScope {
	return &persistencespb.QueueSliceScope{
		Range: &persistencespb.QueueSliceRange{
			InclusiveMin: shard.ConvertToPersistenceTaskKey(tasks.NewImmediateKey(inclusiveMin)),
			ExclusiveMax: shard.ConvertToPersistenceTaskKey(tasks.NewImmediateKey(math.MaxInt64)),
		},
		Predicate: &persistencespb.Predicate{
			PredicateType: enumsspb.PREDICATE_TYPE_UNIVERSAL,
			Attributes:    &persistencespb.Predicate_UniversalPredicateAttributes{},
		},
	}
}

// laneScope is the scope of a lane that owns the tasks filter selects from floor.
func laneScope(filter LaneFilter, floor int64) queues.Scope {
	namespaceIDs := make([]string, len(filter.NamespaceIDs))
	for i, namespaceID := range filter.NamespaceIDs {
		namespaceIDs[i] = namespaceID.String()
	}
	return queues.NewScope(
		queues.NewRange(tasks.NewImmediateKey(floor), tasks.NewImmediateKey(math.MaxInt64)),
		tasks.NewNamespacePredicate(namespaceIDs),
	)
}

// laneFilterFromScope returns the filter of a lane restored with scope.
func laneFilterFromScope(scope queues.Scope) (LaneFilter, error) {
	predicate, ok := scope.Predicate.(*tasks.NamespacePredicate)
	if !ok || len(predicate.NamespaceIDs) == 0 {
		return LaneFilter{}, errors.New("lane scope is not a namespace filter")
	}
	namespaceIDs := make([]namespace.ID, 0, len(predicate.NamespaceIDs))
	for namespaceID := range predicate.NamespaceIDs {
		namespaceIDs = append(namespaceIDs, namespace.ID(namespaceID))
	}
	slices.Sort(namespaceIDs)
	return LaneFilter{NamespaceIDs: namespaceIDs}, nil
}

// laneDefaultCursor returns the persisted position of the default HIGH lane: its own scope when
// lanes were persisted, otherwise the HIGH scope.
func laneDefaultCursor(readerState *persistencespb.QueueReaderState) int64 {
	if scopes := readerState.GetScopes(); len(scopes) > laneReaderDefaultLaneScopeIndex {
		return scopes[laneReaderDefaultLaneScopeIndex].GetRange().GetInclusiveMin().GetTaskId()
	}
	return readerState.Scopes[laneReaderHighScopeIndex].GetRange().GetInclusiveMin().GetTaskId()
}

// persistedLaneScopes returns the lane scopes saved in readerState after the default HIGH lane's
// scope. It fails if that scope is not the universal scope a lane stream sender saves.
func persistedLaneScopes(readerState *persistencespb.QueueReaderState) ([]*persistencespb.QueueSliceScope, error) {
	scopes := readerState.GetScopes()
	if len(scopes) <= laneReaderDefaultLaneScopeIndex {
		return nil, nil
	}
	if scopes[laneReaderDefaultLaneScopeIndex].GetPredicate().GetPredicateType() != enumsspb.PREDICATE_TYPE_UNIVERSAL {
		return nil, errors.New("the persisted scope of the default replication lane is not universal")
	}
	return scopes[laneReaderFirstLaneScopeIndex:], nil
}

// sameLaneFilter reports whether two filters select the same namespaces.
func sameLaneFilter(a, b LaneFilter) bool {
	if slices.Equal(a.NamespaceIDs, b.NamespaceIDs) {
		return true
	}
	aIDs, bIDs := slices.Clone(a.NamespaceIDs), slices.Clone(b.NamespaceIDs)
	slices.Sort(aIDs)
	slices.Sort(bIDs)
	return slices.Equal(aIDs, bIDs)
}
