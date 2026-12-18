package mixedbrain

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	defaultProcessChaosInterval = time.Minute
	processChaosIntervalEnv     = "MIXED_BRAIN_PROCESS_CHAOS_INTERVAL"
)

type processChaosTarget struct {
	proc *serverProcess
	addr string
}

func processChaosInterval(t *testing.T) time.Duration {
	t.Helper()
	raw := os.Getenv(processChaosIntervalEnv)
	if raw == "" {
		return defaultProcessChaosInterval
	}
	interval, err := time.ParseDuration(raw)
	require.NoError(t, err, "invalid %s", processChaosIntervalEnv)
	require.Greater(t, interval, time.Duration(0), "%s must be positive", processChaosIntervalEnv)
	return interval
}

func startProcessChaos(
	t *testing.T,
	ctx context.Context,
	interval time.Duration,
	ports []portSet,
	targets ...processChaosTarget,
) {
	t.Helper()
	require.NotEmpty(t, targets, "process chaos needs at least one target")

	stop := make(chan struct{})
	done := make(chan error, 1)
	t.Cleanup(func() {
		// Let a restart already in progress finish its recovery check.
		close(stop)
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	go func() {
		timer := time.NewTimer(interval)
		defer timer.Stop()

		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-timer.C:
			}
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			target := targets[rand.IntN(len(targets))]
			t.Logf("Restarting %s server", target.proc.name)
			if err := target.restartAndWait(ctx, ports); err != nil {
				done <- err
				return
			}
			timer.Reset(interval)
		}
	}()
}

func (target processChaosTarget) restartAndWait(ctx context.Context, ports []portSet) error {
	if err := target.proc.restart(); err != nil {
		return fmt.Errorf("restart %s server: %w", target.proc.name, err)
	}
	conn, err := grpc.NewClient(target.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect to restarted %s server: %w", target.proc.name, err)
	}
	defer func() { _ = conn.Close() }()
	if err := waitForClusterFormationErr(ctx, conn, 90*time.Second, ports...); err != nil {
		return fmt.Errorf("wait after restarting %s server: %w", target.proc.name, err)
	}
	return nil
}
