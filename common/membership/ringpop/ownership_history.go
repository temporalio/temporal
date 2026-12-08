package ringpop

import (
	"maps"
	"slices"
	"time"

	"go.temporal.io/server/common/membership"
)

const maxOwnershipSnapshots = 64

type ownershipSnapshot struct {
	at   time.Time
	ring ringAndHosts
}

var _ membership.OwnershipHistory = (*serviceResolver)(nil)

// publishRing runs under refreshLock. Keep the ring active at the start of the
// window, so an unrelated membership update cannot look like a new owner.
func (r *serviceResolver) publishRing(now time.Time, next ringAndHosts) {
	previous := r.loadRingAndHosts()
	r.ringAndHosts.Store(next)
	if r.ownershipHistoryWindow <= 0 {
		return
	}
	// Labels unrelated to routing can cause the resolver to rebuild an identical ring.
	sameMembers := previous.ring == next.ring || maps.EqualFunc(previous.hosts, next.hosts, func(_, _ *hostInfo) bool { return true })
	if sameMembers && maps.EqualFunc(previous.presence, next.presence, func(a, b *presence) bool { return *a == *b }) {
		return
	}
	if len(r.ownershipHistory) == 0 {
		r.ownershipHistory = append(r.ownershipHistory, ownershipSnapshot{ring: previous})
	}
	r.ownershipHistory = append(r.ownershipHistory, ownershipSnapshot{at: now, ring: next})
	cutoff := now.Add(-r.ownershipHistoryWindow)
	first := 0
	for first+1 < len(r.ownershipHistory) && !r.ownershipHistory[first+1].at.After(cutoff) {
		first++
	}
	first = max(first, len(r.ownershipHistory)-maxOwnershipSnapshots)
	clear(r.ownershipHistory[:first])
	r.ownershipHistory = r.ownershipHistory[first:]
}

func (r *serviceResolver) LookupOwnershipChange(key string, since, now time.Time) (string, time.Time) {
	r.refreshLock.Lock()
	history := slices.Clone(r.ownershipHistory)
	r.refreshLock.Unlock()

	keyHash := gradualKeyHash(key)
	var owner string
	var changedAt time.Time
	var haveBaseline bool
	for i, snapshot := range history {
		if snapshot.at.After(now) {
			break
		}
		var nextSnapshotAt time.Time
		if i+1 < len(history) {
			nextSnapshotAt = history[i+1].at
			if !nextSnapshotAt.After(since) {
				continue
			}
		}
		from := since
		if snapshot.at.After(from) {
			from = snapshot.at
		}
		points := []time.Time{from}
		for _, p := range snapshot.ring.presence {
			for _, window := range [][2]time.Time{{p.joinStart, p.joinEnd}, {p.leaveStart, p.leaveEnd}} {
				at := switchTime(window[0], window[1], keyHash)
				if at.After(from) && !at.After(now) && (nextSnapshotAt.IsZero() || at.Before(nextSnapshotAt)) {
					points = append(points, at)
				}
			}
		}
		slices.SortFunc(points, time.Time.Compare)
		for _, at := range points {
			addrs := snapshot.ring.lookupN(key, 1, at)
			var nextOwner string
			if len(addrs) != 0 {
				nextOwner = addrs[0]
			}
			if nextOwner != owner {
				owner = nextOwner
				// With truncated history, the oldest snapshot establishes a baseline, not a move.
				if haveBaseline && at.After(since) {
					changedAt = at
				}
			}
			haveBaseline = true
		}
	}
	return owner, changedAt
}
