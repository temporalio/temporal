package syncreplication

import (
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
)

func nsAt(active string, failoverVersion int64) *namespace.Namespace {
	rc := &persistencespb.NamespaceReplicationConfig{ActiveClusterName: active, Clusters: []string{"A", "B"}}
	return namespace.NewGlobalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, rc, failoverVersion)
}

// dispatchVersionCheck (TLA): an effect released by a gate fires only on a cluster whose own view
// is active at a failover version >= the run's last write version.
func TestDispatchVersionOK(t *testing.T) {
	t.Parallel()
	// Normal active: A active at v1, run last written at v1.
	require.True(t, DispatchVersionOK(nsAt("A", 1), "A", "wf", 1))
	// Active after failback: A active at v11, run last written by B at v2.
	require.True(t, DispatchVersionOK(nsAt("A", 11), "A", "wf", 2))
	// Split brain: stale ex-active A (view: A active at v1) holds B's transition written at v2 (B was
	// promoted by a forced failover). A must not fire the effect.
	require.False(t, DispatchVersionOK(nsAt("A", 1), "A", "wf", 2), "stale ex-active must not fire B's effects")
	// A view that says another cluster is active never fires.
	require.False(t, DispatchVersionOK(nsAt("B", 2), "A", "wf", 1))
	// Local (non-global) namespaces are never checked.
	local := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "ns-id", Name: "ns"}, nil, "A")
	require.True(t, DispatchVersionOK(local, "A", "wf", 99))
	require.True(t, DispatchVersionOK(nil, "A", "wf", 99))
}
