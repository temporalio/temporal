package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func withHeldClock(t *testing.T) *time.Time {
	heldConsumers.Lock()
	savedRuns, savedN, savedNow := heldConsumers.runs, heldConsumers.n, heldConsumers.now
	clock := time.Unix(1_000_000, 0)
	heldConsumers.runs = make(map[string]map[string]time.Time)
	heldConsumers.n = 0
	heldConsumers.now = func() time.Time { return clock }
	heldConsumers.lastSweep = time.Time{}
	heldConsumers.Unlock()
	t.Cleanup(func() {
		heldConsumers.Lock()
		heldConsumers.runs, heldConsumers.n, heldConsumers.now = savedRuns, savedN, savedNow
		heldConsumers.Unlock()
	})
	return &clock
}

// RT-2 root cause: a task leaving the queue on any non-held path untracks its consumer.
func TestHeldTrackingUntrackOnTaskExit(t *testing.T) {
	withHeldClock(t)
	n, _ := trackHeldKey("A|ns|r1", "start", true)
	require.Equal(t, 1, n)
	n, _ = trackHeldKey("A|ns|r1", "act-dispatch/5", true)
	require.Equal(t, 2, n)
	n, _ = trackHeldKey("A|ns|r1", "close", true)
	require.Equal(t, 3, n)
	n, removed := untrackHeldKeys("A|ns|r1", IsWorkflowTaskConsumerKey) // WFT dropped: run timed out
	require.Equal(t, 1, removed)
	require.Equal(t, 2, n)
	n, removed = untrackHeldKeys("A|ns|r1", IsKey("act-dispatch/5")) // activity task dropped
	require.Equal(t, 1, removed)
	require.Equal(t, 1, n, "close consumer still held")
	n, removed = untrackHeldKeys("A|ns|r1", AnyKey) // run deleted
	require.Equal(t, 1, removed)
	require.Equal(t, 0, n)
	_, removed = untrackHeldKeys("A|ns|missing", AnyKey)
	require.Equal(t, 0, removed)
}

// RT-2 safety net: an entry whose task left without being untracked is swept and counted.
func TestHeldTrackingSweepsEntriesNeverReleased(t *testing.T) {
	clock := withHeldClock(t)
	trackHeldKey("A|ns|dropped", "start", true)
	trackHeldKey("A|ns|live", "start", true)
	total := 0
	for i := 0; i < 5; i++ { // the live one keeps re-entering the gate (backoff <= 3m)
		*clock = clock.Add(3 * time.Minute)
		_, swept := trackHeldKey("A|ns|live", "start", true)
		total += swept
	}
	n, _ := trackHeldKey("A|ns|live", "start", true)
	require.Equal(t, 1, n, "the dropped entry was swept, the live one kept")
	require.Equal(t, 1, total, "swept entries are counted (sync_replication_held_swept)")
	n, _ = trackHeldKey("A|ns|live", "start", false)
	require.Equal(t, 0, n)
}

func TestWorkflowTaskConsumerKeys(t *testing.T) {
	for _, k := range []string{"start", "act-complete/5", "child-complete/7", "signal"} {
		require.True(t, IsWorkflowTaskConsumerKey(k), k)
	}
	for _, k := range []string{"act-dispatch/5", "child-dispatch/7", "close"} {
		require.False(t, IsWorkflowTaskConsumerKey(k), k)
	}
}
