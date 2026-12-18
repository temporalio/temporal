package nsregistry

import (
	"sync"

	"go.temporal.io/testx/failpoint"
)

// RefreshPause fires at the start of every namespace registry refresh (polling) and before every
// watch-delivered namespace update of a cluster. Block or Pause it to keep one cluster's namespace
// view stale (e.g. a promoted cluster that has not noticed yet, or an old active that still thinks
// it is active). An error fails a polling refresh; it is ignored for watch events.
var RefreshPause = failpoint.NewFaultKey("syncrepl.namespace.refreshPause",
	"Fires at the start of a namespace registry refresh; Block/Pause keeps the cluster's namespace view stale.")

// StaleRecord makes on-demand refreshes (RefreshNamespaceById, used by the replication stack when it
// sees a newer failover version) return the cached entry: it models a cluster whose own namespace
// record has not received the failover yet (e.g. a partitioned old active), so its view stays stale
// even when newer-version replication arrives. Use together with RefreshPause.
var StaleRecord = failpoint.NewSwitch("syncrepl.namespace.staleRecord",
	"On-demand namespace refreshes return the cached (stale) entry.")

// failpointRegistries holds one failpoint registry per cluster name (in-process multi-cluster tests
// run several clusters in one process). Nil unless failpoints are enabled.
var failpointRegistries sync.Map

// SetFailpointRegistry is called once per cluster with its failpoint registry.
func SetFailpointRegistry(cluster string, registry *failpoint.Registry) {
	if registry == nil {
		failpointRegistries.Delete(cluster)
		return
	}
	failpointRegistries.Store(cluster, registry)
}

func failpointRegistry(cluster string) *failpoint.Registry {
	if r, ok := failpointRegistries.Load(cluster); ok {
		return r.(*failpoint.Registry)
	}
	return nil
}
