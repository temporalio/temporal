package syncreplication

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/log"
)

// SRV-12: a re-mark hint is never answered OK, never pulls, and only the active acts on it.
func TestRemarkHintIsNeverAnsweredOK(t *testing.T) {
	for _, activeIn := range []string{"A", "B"} {
		w := &passiveWorld{activeIn: activeIn, current: "r1",
			runs: map[string]*runState{"r1": {history: []*persistencespb.VersionedTransition{vt(1, 5)}}}}
		shard, wcc, rep := w.setup(t)
		r := ensureReq("r1", vt(1, 5), "")
		r.Remark = true
		resp, err := HandleEnsureReplicated(t.Context(), r, shard, wcc, rep, nil, log.NewNoopLogger())
		require.NoError(t, err)
		require.NotEqual(t, enumsspb.ENSURE_REPLICATED_RESULT_OK, resp.GetResult(), "active=%s", activeIn)
		require.Empty(t, w.pulled, "a hint never pulls")
		if activeIn == "A" {
			require.Equal(t, enumsspb.ENSURE_REPLICATED_RESULT_NOT_ACTIVE, resp.GetResult(), "a non-active receiver ignores hints")
		} else {
			require.Contains(t, resp.GetMessage(), "remark:")
		}
	}
}
