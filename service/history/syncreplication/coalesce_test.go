package syncreplication

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/log"
)

// PERF-4 requirement 2: barriers for the same run from the same requester share ONE pull, and every
// coalesced waiter re-checks ITS OWN target afterwards. A waiter for VT n+1 that joined a pull which
// brought the run only to VT n gets "not yet" (never OK).
func TestCoalescedPullWaiterRechecksItsOwnTarget(t *testing.T) {
	w := &passiveWorld{activeIn: "A", current: "r1",
		runs:        map[string]*runState{"r1": {history: []*persistencespb.VersionedTransition{vt(1, 3)}}},
		source:      map[string]*runState{"r1": {history: []*persistencespb.VersionedTransition{vt(1, 5)}}}, // source at n=5
		syncEntered: make(chan struct{}, 4),
		syncGate:    make(chan struct{}),
	}
	shard, wcc, rep := w.setup(t)
	handleAsync := func(target int64) <-chan enumsspb.EnsureReplicatedResult {
		out := make(chan enumsspb.EnsureReplicatedResult, 1)
		go func() {
			resp, err := HandleEnsureReplicated(context.Background(), ensureReq("r1", vt(1, target), ""), shard, wcc, rep, nil, log.NewNoopLogger())
			require.NoError(t, err)
			out <- resp.GetResult()
		}()
		return out
	}
	first := handleAsync(5) // starts the pull (source at VT 5)
	<-w.syncEntered
	second := handleAsync(6) // VT n+1 = 6: joins the in-flight pull
	time.Sleep(100 * time.Millisecond)
	close(w.syncGate)
	require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, <-first)
	got := <-second
	require.NotEqual(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, got, "the joined waiter's own VT (6) is not on the run: never OK")
	require.Len(t, w.pulled, 1, "one shared pull for both waiters")
}
