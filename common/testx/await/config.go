package await

import (
	"os"
	"testing"
	"time"
)

const attemptTimeoutEnvVar = "AWAIT_ATTEMPT_TIMEOUT"

type config struct {
	totalTimeout   time.Duration
	pollInterval   time.Duration
	attemptTimeout time.Duration
	timeoutMsg     string
}

func newConfig() config {
	return config{
		attemptTimeout: envDuration(attemptTimeoutEnvVar, 10*time.Second),
	}
}

func legacyConfig(timeout, pollInterval time.Duration, timeoutMsg string) config {
	cfg := newConfig()
	cfg.totalTimeout = timeout
	cfg.pollInterval = pollInterval
	cfg.timeoutMsg = timeoutMsg
	return cfg
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if s := os.Getenv(name); s != "" {
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

// durationEnvVars lists the environment variables that hold durations.
var durationEnvVars = []string{attemptTimeoutEnvVar, softDeadlockTimeoutEnvVar, hardDeadlockTimeoutEnvVar}

// checkEnv fails the test if a duration environment variable is set to
// anything other than a positive Go duration, instead of ignoring it.
func checkEnv(tb testing.TB) {
	tb.Helper()
	for _, name := range durationEnvVars {
		s := os.Getenv(name)
		if s == "" {
			continue
		}
		if d, err := time.ParseDuration(s); err != nil || d <= 0 {
			tb.Fatalf("await: invalid %s %q: want a positive duration such as \"100ms\"", name, s)
		}
	}
}
