package mixedbrain

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

type portSet struct {
	frontendGRPC       int
	frontendMembership int
	frontendHTTP       int
	historyGRPC        int
	historyMembership  int
	matchingGRPC       int
	matchingMembership int
	workerGRPC         int
	workerMembership   int
}

func (p portSet) frontendAddr() string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(p.frontendGRPC))
}

func allocateServerPorts(t *testing.T) (portSet, portSet) {
	t.Helper()

	// PostgreSQL stores membership RPC ports in a SMALLINT column.
	const minPort, maxPort = 10000, 30000
	var listeners []net.Listener
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()

	allocate := func() portSet {
		var p portSet
		for _, value := range []*int{
			&p.frontendGRPC, &p.frontendMembership, &p.frontendHTTP,
			&p.historyGRPC, &p.historyMembership, &p.matchingGRPC,
			&p.matchingMembership, &p.workerGRPC, &p.workerMembership,
		} {
			for range 50 {
				port := minPort + rand.IntN(maxPort-minPort)
				listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
				if err == nil {
					*value = port
					listeners = append(listeners, listener)
					break
				}
			}
			require.NotZero(t, *value, "allocate a free server port in [%d, %d)", minPort, maxPort)
		}
		return p
	}
	return allocate(), allocate()
}

func serverEnvironment(t *testing.T, ports, active portSet, driver string, overrides map[string]any) []string {
	t.Helper()

	config := map[string]any{
		"history.persistenceMaxQPS":                            45000,
		"frontend.persistenceMaxQPS":                           10000,
		"frontend.enableServerVersionCheck":                    false,
		"component.nexusoperations.callback.endpoint.template": fmt.Sprintf("http://127.0.0.1:%d/namespaces/{{.NamespaceName}}/nexus/callback", ports.frontendHTTP),
		"component.nexusoperations.useSystemCallbackURL":       true,
		"system.forceSearchAttributesCacheRefreshOnRead":       true,
		"system.forceNexusEndpointRefreshOnRead":               true,
	}
	maps.Copy(config, overrides)
	type entry struct {
		Value any `yaml:"value"`
	}
	entries := make(map[string][]entry, len(config))
	for key, value := range config {
		entries[key] = []entry{{Value: value}}
	}
	data, err := yaml.Marshal(entries)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "dynamicconfig.yaml")
	require.NoError(t, os.WriteFile(path, data, 0600))

	env := append(os.Environ(),
		"BIND_ON_IP=127.0.0.1",
		"NUM_HISTORY_SHARDS=4",
		"LOG_LEVEL=info",
		"DYNAMIC_CONFIG_FILE_PATH="+path,
		"FRONTEND_GRPC_PORT="+strconv.Itoa(ports.frontendGRPC),
		"FRONTEND_MEMBERSHIP_PORT="+strconv.Itoa(ports.frontendMembership),
		"FRONTEND_HTTP_PORT="+strconv.Itoa(ports.frontendHTTP),
		"HISTORY_GRPC_PORT="+strconv.Itoa(ports.historyGRPC),
		"HISTORY_MEMBERSHIP_PORT="+strconv.Itoa(ports.historyMembership),
		"MATCHING_GRPC_PORT="+strconv.Itoa(ports.matchingGRPC),
		"MATCHING_MEMBERSHIP_PORT="+strconv.Itoa(ports.matchingMembership),
		"WORKER_GRPC_PORT="+strconv.Itoa(ports.workerGRPC),
		"WORKER_MEMBERSHIP_PORT="+strconv.Itoa(ports.workerMembership),
		"CLUSTER_RPC_ADDRESS="+active.frontendAddr(),
		"DB="+driver,
	)
	if driver == "sqlite" {
		env = append(env, "SQLITE_MODE=rwc", "SQLITE_CACHE=private")
	}
	return env
}
