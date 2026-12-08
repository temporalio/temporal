package ringpop

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
)

func TestLookupOwnershipChangeTracksTheKeyNotTheRing(t *testing.T) {
	t.Parallel()
	resolver := newServiceResolver(primitives.MatchingService, 0, nil, 100, log.NewNoopLogger())
	resolver.ownershipHistoryWindow = time.Minute
	start := time.Unix(1000, 0)
	moved := start.Add(10 * time.Second)
	unrelated := start.Add(20 * time.Second)
	ringWithExtraHost := ownershipTestRing("b", "c")
	key := ownershipTestKey(t, ringWithExtraHost, "b", start)

	resolver.publishRing(start, ownershipTestRing("a"))
	resolver.publishRing(moved, ownershipTestRing("b"))
	resolver.publishRing(unrelated, ringWithExtraHost)

	owner, changedAt := resolver.LookupOwnershipChange(key, start, unrelated)
	require.Equal(t, "b", owner)
	require.Equal(t, moved, changedAt)

	owner, changedAt = resolver.LookupOwnershipChange(key, moved, unrelated.Add(time.Second))
	require.Equal(t, "b", owner)
	require.Zero(t, changedAt, "an unrelated membership update must not restart grace")
}

func TestLookupOwnershipChangeTracksGradualDrain(t *testing.T) {
	t.Parallel()
	resolver := newServiceResolver(primitives.MatchingService, 0, nil, 100, log.NewNoopLogger())
	resolver.ownershipHistoryWindow = time.Minute
	start := time.Unix(1000, 0)
	drainStart := start.Add(10 * time.Second)
	drainEnd := drainStart.Add(30 * time.Second)
	initial := ownershipTestRing("a", "b")
	key := ownershipTestKey(t, initial, "a", start)
	moved := switchTime(drainStart, drainEnd, gradualKeyHash(key))

	resolver.publishRing(start, initial)
	draining := initial
	draining.presence = map[string]*presence{"a": {leaveStart: drainStart, leaveEnd: drainEnd}}
	resolver.publishRing(drainStart, draining)

	owner, changedAt := resolver.LookupOwnershipChange(key, start, moved.Add(-time.Nanosecond))
	require.Equal(t, "a", owner)
	require.Zero(t, changedAt, "publishing a planned drain does not move the key")
	owner, changedAt = resolver.LookupOwnershipChange(key, start, moved)
	require.Equal(t, "b", owner)
	require.Equal(t, moved, changedAt, "ownership moves even without a new ring publication")

	resolver.publishRing(drainEnd, ownershipTestRing("b"))
	owner, changedAt = resolver.LookupOwnershipChange(key, start, drainEnd)
	require.Equal(t, "b", owner)
	require.Equal(t, moved, changedAt, "removing the drained host does not restart grace")
}

func TestLookupOwnershipChangeDoesNotTreatTruncatedHistoryAsAMove(t *testing.T) {
	t.Parallel()
	resolver := newServiceResolver(primitives.MatchingService, 0, nil, 100, log.NewNoopLogger())
	resolver.ownershipHistoryWindow = time.Hour
	start := time.Unix(1000, 0)
	single := ownershipTestRing("b")
	withExtraHost := ownershipTestRing("b", "c")
	key := ownershipTestKey(t, withExtraHost, "b", start)
	resolver.publishRing(start, single)
	for i := 1; i <= maxOwnershipSnapshots+2; i++ {
		rh := single
		if i%2 == 1 {
			rh = withExtraHost
		}
		resolver.publishRing(start.Add(time.Duration(i)*time.Second), rh)
	}
	require.Len(t, resolver.ownershipHistory, maxOwnershipSnapshots)

	now := start.Add(time.Duration(maxOwnershipSnapshots+3) * time.Second)
	owner, changedAt := resolver.LookupOwnershipChange(key, start, now)
	require.Equal(t, "b", owner)
	require.Zero(t, changedAt)

	resolver.publishRing(now, ownershipTestRing("a"))
	owner, changedAt = resolver.LookupOwnershipChange(key, start, now)
	require.Equal(t, "a", owner)
	require.Equal(t, now, changedAt)
}

func ownershipTestRing(addresses ...string) ringAndHosts {
	rh := ringAndHosts{ring: newHashRing(100), hosts: make(map[string]*hostInfo, len(addresses))}
	for _, addr := range addresses {
		host := newHostInfo(addr, nil)
		rh.ring.AddMembers(host)
		rh.hosts[addr] = host
	}
	return rh
}

func ownershipTestKey(t *testing.T, rh ringAndHosts, owner string, now time.Time) string {
	t.Helper()
	for i := range 100 {
		key := fmt.Sprintf("namespace-%d:not-applicable:0", i)
		if rh.lookupN(key, 1, now)[0] == owner {
			return key
		}
	}
	t.Fatalf("no test key owned by %s", owner)
	return ""
}
