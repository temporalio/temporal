package await

import (
	"fmt"
	"os"
	"testing"
	"time"
)

const (
	attemptTimeoutEnvVar  = "AWAIT_ATTEMPT_TIMEOUT"
	pollIntervalEnvVar    = "AWAIT_POLL_INTERVAL"
	maxPollIntervalEnvVar = "AWAIT_MAX_POLL_INTERVAL"
)

// defaultPollInterval is where polling starts when a call does not choose.
// The pollIntervalEnvVar environment variable overrides it.
const defaultPollInterval = 100 * time.Millisecond

// defaultMaxPollInterval is the longest interval that backoff grows to, unless
// the starting interval is already longer. The maxPollIntervalEnvVar environment
// variable overrides it.
const defaultMaxPollInterval = 2 * time.Second

type config struct {
	totalTimeout time.Duration
	// pollInterval is the wait after the first attempt. With pollFixed it is
	// the wait after every attempt; otherwise it doubles after each attempt up
	// to the maximum poll interval.
	pollInterval   time.Duration
	pollFixed      bool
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
	cfg.pollInterval = checkPollInterval(pollInterval)
	if cfg.pollInterval == 0 {
		cfg.pollInterval = envDuration(pollIntervalEnvVar, defaultPollInterval)
	} else {
		// A positional interval predates backoff and stays constant: conditions
		// that act on every attempt depend on how often they are polled.
		cfg.pollFixed = true
	}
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

// Option customizes how [Require] and [RequireTrue] poll.
type Option func(*config)

// PollBackoff sets the wait after the first attempt. The wait doubles after each
// attempt, up to the maximum poll interval; an initial interval at or above the
// maximum does not grow. Zero selects the default. It panics if initial is
// negative. Use [PollFixed] for a constant interval.
func PollBackoff(initial time.Duration) Option {
	checkPollInterval(initial)
	return func(c *config) {
		if initial > 0 {
			c.pollInterval = initial
			c.pollFixed = false
		}
	}
}

// PollFixed sets exactly how long to wait after every attempt, without backoff.
// It panics if interval is not positive.
func PollFixed(interval time.Duration) Option {
	if interval <= 0 {
		panic(fmt.Sprintf("await: non-positive fixed poll interval %v", interval)) //nolint:forbidigo // a non-positive interval is a programming error
	}
	return func(c *config) {
		c.pollInterval = interval
		c.pollFixed = true
	}
}

// pollAfter returns how long to wait after the given attempt, counting from one.
func (c config) pollAfter(attempt int) time.Duration {
	if c.pollFixed {
		return c.pollInterval
	}
	limit := max(maxPollInterval(), c.pollInterval)
	interval := c.pollInterval
	for range attempt - 1 {
		if interval >= limit {
			return limit
		}
		interval *= 2
	}
	return min(interval, limit)
}

func checkPollInterval(interval time.Duration) time.Duration {
	if interval < 0 {
		panic(fmt.Sprintf("await: negative poll interval %v", interval)) //nolint:forbidigo // a negative interval is a programming error
	}
	return interval
}

// with returns the config with opts applied.
func (c config) with(opts []Option) config {
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	return c
}

// durationEnvVars lists the environment variables that hold durations.
var durationEnvVars = []string{attemptTimeoutEnvVar, pollIntervalEnvVar, maxPollIntervalEnvVar, softDeadlockTimeoutEnvVar, hardDeadlockTimeoutEnvVar}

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

// maxPollInterval returns the longest interval between attempts.
func maxPollInterval() time.Duration {
	return envDuration(maxPollIntervalEnvVar, defaultMaxPollInterval)
}
