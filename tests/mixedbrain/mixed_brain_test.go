package mixedbrain

import (
	"bytes"
	"cmp"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/omes/devserver"
	"go.temporal.io/server/common/headers"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func testDuration() time.Duration {
	if v := os.Getenv("MIXED_BRAIN_TEST_DURATION"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			panic(fmt.Sprintf("invalid MIXED_BRAIN_TEST_DURATION %q: %v", v, err))
		}
		return d
	}
	return 30 * time.Second // locally we want only a smoke test to ensure it works
}

func logDir(t *testing.T) string {
	t.Helper()
	dir := os.Getenv("TEST_OUTPUT_ROOT")
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "temporal-test-output")
	}
	require.NoError(t, os.MkdirAll(dir, 0755))
	return dir
}

func setDefaultEnv(t *testing.T, key, value string) {
	t.Helper()
	if os.Getenv(key) == "" {
		t.Setenv(key, value)
	}
}

// nexusEndpoint is created in the throughput_stress namespace before Omes runs.
const nexusEndpoint = "mixed-brain-nexus"

// omesScenario describes a single Omes scenario invocation for the mixed brain test.
type omesScenario struct {
	name      string
	namespace string
	// options are extra "key=value" pairs passed as --option flags.
	options []string
}

// scenarios are the Omes scenarios run concurrently against the mixed cluster,
// each in its own namespace (and, at runtime, its own run ID / task queue) so
// their load stays isolated while both exercise the mixed-version cluster.
var scenarios = []omesScenario{
	{
		name:      "throughput_stress",
		namespace: "throughput-stress",
		options: []string{
			"internal-iterations=10",
			"nexus-enabled=true",
			"nexus-endpoint=" + nexusEndpoint,
		},
	},
	{
		// scheduler_stress needs no Nexus endpoint or search attributes;
		// chasm-scheduler is left at its scenario default (on).
		name:      "scheduler_stress",
		namespace: "scheduler-stress",
	},
}

// TestMixedBrain starts two servers in parallel, one using the current branch's source
// and the other using the latest release tag. It then runs the Omes
// throughput_stress and scheduler_stress scenarios to ensure that the mixed
// brain works correctly.
// Uses shared SQLite files by default so both server processes access the same persistence stores.
func TestMixedBrain(t *testing.T) {
	tmpDir := t.TempDir()
	logRoot := logDir(t)

	omesBinary := filepath.Join(tmpDir, "omes-bin")

	currentLog := filepath.Join(logRoot, "mixedbrain_process-current.log")
	releaseLog := filepath.Join(logRoot, "mixedbrain_process-release.log")

	var releaseTag string
	t.Run("setup", func(t *testing.T) {
		t.Run("resolve release tag", func(t *testing.T) {
			t.Parallel()
			releaseTag = fetchPreviousMinorTag(t)
			t.Logf("Release tag: %s (current server version: %s)", releaseTag, headers.ServerVersion)
		})
		t.Run("download and build Omes", func(t *testing.T) {
			t.Parallel()
			downloadAndBuildOmes(t, tmpDir, omesBinary)
		})
	})
	if t.Failed() {
		return
	}

	persistenceDriver := cmp.Or(os.Getenv("PERSISTENCE_DRIVER"), "sqlite")
	switch persistenceDriver {
	case "sqlite":
		configureSharedSQLite(t)
	case "postgres12", "postgres12_pgx":
		setDefaultEnv(t, "POSTGRES_SEEDS", "127.0.0.1")
		setDefaultEnv(t, "POSTGRES_USER", "temporal")
		setDefaultEnv(t, "POSTGRES_PWD", "temporal")
	default:
		t.Fatalf("unsupported mixedbrain persistence driver %q", persistenceDriver)
	}
	persistence := devserver.PersistenceOptions{Driver: persistenceDriver}

	var currentSrv, releaseSrv *devserver.Server
	var currentLogFile, releaseLogFile *os.File
	var conn *grpc.ClientConn
	var proxy *frontendProxy
	runID := fmt.Sprintf("mixed-brain-%d", time.Now().Unix())

	pollShutdownConfig := map[string]any{
		// TODO: remove this override once Mixed Brain uses v1.33 as its release server. This is the current main default
		"frontend.enableCancelWorkerPollsOnShutdown": true,
		// TODO: remove this override once Mixed Brain uses v1.33 as its release server. This is the current main default
		"frontend.enableMatchingFanOutForPollCancellation": false,
	}

	t.Run("start current server", func(st *testing.T) {
		currentDynamicConfig := map[string]any{
			// TODO: remove this override once v1.32.4 is tagged. Mixed Brain pairs main with the
			// latest v1.32.* tag, and v1.32.3 predates the CreateSchedule cross-path sentinel fix
			// (#13735), so main's default V2 (CHASM) schedule creation fails cross-version retries
			// against it. Pin main to V1 creation so both servers use the same create path.
			"history.enableCHASMSchedulerCreation": false,
		}
		maps.Copy(currentDynamicConfig, pollShutdownConfig)
		// Server processes use the parent t so their context survives this sub-test.
		currentSrv, currentLogFile = startDevServer(t, "current", currentLog, devserver.Options{
			SourceDir:           sourceRoot(),
			Persistence:         persistence,
			DynamicConfigValues: currentDynamicConfig,
		})

		var err error
		conn, err = grpc.NewClient(currentSrv.FrontendHostPort(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(st, err)

		// This ensures the current server is fully booted before starting the release
		// server. Registering every scenario's namespace here gives them the full
		// cluster-formation window to propagate to all services before Omes connects.
		for _, s := range scenarios {
			registerNamespace(st, conn, s.namespace)
		}
	})
	if t.Failed() {
		return
	}
	defer func() { _ = conn.Close() }()

	t.Run("start release server", func(_ *testing.T) {
		releaseDynamicConfig := map[string]any{
			// TODO: remove this override once the release server defaults to standalone activities on. Currently the downgrade version of 1.31 has SAA defaulted to off.
			"activity.enableStandalone": true,
			// TODO: remove this override once the release server defaults to standalone nexus operations on. Currently the downgrade version of 1.32 has SANO defaulted to off.
			"nexusoperation.enableStandalone": true,
		}
		maps.Copy(releaseDynamicConfig, pollShutdownConfig)
		releaseSrv, releaseLogFile = startDevServer(t, "release", releaseLog, devserver.Options{
			Ref:         releaseTag,
			Persistence: persistence,
			ClusterEndpoint: devserver.ClusterEndpoint{
				RPCAddress: currentSrv.FrontendHostPort(),
			},
			DynamicConfigValues: releaseDynamicConfig,
		})
	})
	if t.Failed() {
		return
	}

	t.Run("form cluster", func(st *testing.T) {
		waitForClusterFormation(st, conn, 90*time.Second, currentSrv.Ports(), releaseSrv.Ports())
	})
	if t.Failed() {
		return
	}

	t.Run("run omes", func(st *testing.T) {
		// The scenario's run ID determines its task queue (omes-<run ID>).
		// throughput_stress owns the Nexus endpoint, so target its task queue.
		throughput := scenarios[0]
		createNexusEndpoint(st, conn, nexusEndpoint, throughput.namespace, "omes-"+runID+"-"+throughput.name)

		proxy = startFrontendProxy(st, currentSrv.FrontendHostPort(), releaseSrv.FrontendHostPort())
		st.Cleanup(proxy.stop)

		for _, scenario := range scenarios {
			st.Run(scenario.name, func(sst *testing.T) {
				sst.Parallel()
				logPath := filepath.Join(logRoot, "mixedbrain_omes_"+scenario.name+".log")
				runOmes(sst, omesBinary, proxy.addr(), logPath, testDuration(), scenario, runID+"-"+scenario.name)
			})
		}
	})
	if t.Failed() {
		return
	}

	t.Run("verify", func(st *testing.T) {
		requireServerAlive(st, "current", currentSrv.FrontendHostPort())
		requireServerAlive(st, "release", releaseSrv.FrontendHostPort())

		for i, backend := range []string{"current", "release"} {
			count := proxy.callCount[i].Load()
			st.Logf("Proxy RPCs to %s: %d", backend, count)
			require.Positive(st, count, "expected proxy to route RPCs to %s server", backend)
		}
	})

	// Stop the servers so their logs are fully flushed, then scan them for
	// panics, soft-assertion failures, and other problems that don't surface as
	// a process exit. Runs regardless of whether "verify" failed, since a crashed
	// server's log is exactly what we want to inspect.
	_ = currentSrv.Stop()
	_ = releaseSrv.Stop()
	_ = currentLogFile.Close()
	_ = releaseLogFile.Close()

	t.Run("scan server logs", func(st *testing.T) {
		problems, err := scanServerLogs(serverLogValidators, currentLog, releaseLog)
		require.NoError(st, err)
		for _, p := range problems {
			st.Error(p)
		}
	})
}

// runOmes runs the given Omes scenario against serverAddr under the given run ID.
// Retries if Omes fails due to search attribute not being ready yet.
// Deducts elapsed time from duration on retry so total wall time stays bounded.
func runOmes(t *testing.T, binary, serverAddr, logPath string, duration time.Duration, scenario omesScenario, runID string) {
	t.Helper()
	t.Logf("Running Omes %s for %v against %s", scenario.name, duration, serverAddr)

	started := time.Now()
	for {
		remaining := duration - time.Since(started)
		require.Greater(t, remaining, 10*time.Second, "Omes never started successfully, check %s", logPath)

		logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		require.NoError(t, err)

		args := []string{
			"run-scenario-with-worker",
			"--scenario", scenario.name,
			"--language", "go",
			"--server-address", serverAddr,
			"--namespace", scenario.namespace,
			"--duration", remaining.String(),
			"--timeout", (remaining + 2*time.Minute).String(), // with grace period to complete
			"--run-id", runID,
			"--max-concurrent", "5",
		}
		for _, opt := range scenario.options {
			args = append(args, "--option", opt)
		}

		var buf bytes.Buffer
		cmd := exec.CommandContext(t.Context(), binary, args...)
		cmd.Env = append(os.Environ(), "GOTOOLCHAIN=auto") // Omes workers may require a newer toolchain
		cmd.Stdout = logFile
		cmd.Stderr = io.MultiWriter(logFile, &buf)
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		cmd.WaitDelay = 15 * time.Second

		err = cmd.Run()
		_ = logFile.Close()
		if err != nil && strings.Contains(buf.String(), "no mapping defined for search attribute") {
			t.Log("Omes failed due to search attributes not ready, retrying...")
			continue
		}
		require.NoError(t, err, "Omes scenario failed, check %s", logPath)
		return
	}
}
