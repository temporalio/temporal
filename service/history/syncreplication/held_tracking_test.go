package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// RT-2: a held consumer whose task left the queue without passing the gate again (run closed and the
// task dropped, failover, shard moved) must not stay in the held gauge forever.
func TestHeldTrackingSweepsEntriesNeverReleased(t *testing.T) {
	heldConsumers.Lock()
	saved, savedNow := heldConsumers.m, heldConsumers.now
	clock := time.Unix(1_000_000, 0)
	heldConsumers.m = make(map[string]time.Time)
	heldConsumers.now = func() time.Time { return clock }
	heldConsumers.lastSweep = time.Time{}
	heldConsumers.Unlock()
	defer func() {
		heldConsumers.Lock()
		heldConsumers.m, heldConsumers.now = saved, savedNow
		heldConsumers.Unlock()
	}()

	require.Equal(t, 1, trackHeldKey("A|ns|dropped|start", true)) // held, then its task is dropped (never released)
	require.Equal(t, 2, trackHeldKey("A|ns|live|start", true))
	for i := 0; i < 5; i++ { // the live one keeps re-entering the gate (backoff <= 3m)
		clock = clock.Add(3 * time.Minute)
		require.GreaterOrEqual(t, trackHeldKey("A|ns|live|start", true), 1)
	}
	require.Equal(t, 1, trackHeldKey("A|ns|live|start", true), "the dropped entry was swept, the live one kept")
	require.Equal(t, 0, trackHeldKey("A|ns|live|start", false), "release removes it")
}
