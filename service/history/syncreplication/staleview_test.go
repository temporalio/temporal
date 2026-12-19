package syncreplication

import (
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
)

// dispatchVersionCheck: a cluster whose namespace view is older than the run's last write never
// releases (TLA+ NoOrphanEffects split-brain trace).
func TestStaleView(t *testing.T) {
	t.Parallel()
	repl := &persistencespb.NamespaceReplicationConfig{ActiveClusterName: "A", Clusters: []string{"A", "B"}}
	nsAt := func(v int64) *namespace.Namespace {
		return namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "id", Name: "ns"}, nil, repl, v)
	}
	info := func(versions ...int64) *persistencespb.WorkflowExecutionInfo {
		i := &persistencespb.WorkflowExecutionInfo{}
		for n, v := range versions {
			i.TransitionHistory = append(i.TransitionHistory, &persistencespb.VersionedTransition{NamespaceFailoverVersion: v, TransitionCount: int64(n + 1)})
		}
		return i
	}
	stale, nsV, runV := StaleView(nsAt(1), "w", info(1, 2))
	require.True(t, stale, "run written by the new active (v2) while this view is still v1")
	require.Equal(t, int64(1), nsV)
	require.Equal(t, int64(2), runV)
	stale, _, _ = StaleView(nsAt(2), "w", info(1, 2))
	require.False(t, stale, "view caught up")
	stale, _, _ = StaleView(nsAt(2), "w", info(1))
	require.False(t, stale, "old writes are fine")
	stale, _, _ = StaleView(nsAt(1), "w", info())
	require.False(t, stale, "no transition history: nothing to compare")
	local := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "id", Name: "ns"}, nil, "A")
	stale, _, _ = StaleView(local, "w", info(5))
	require.False(t, stale, "local namespaces are not replicated")
}
