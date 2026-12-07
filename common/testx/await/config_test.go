package await_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/parallelsuite"
)

const (
	defaultPollInterval    = 100 * time.Millisecond
	defaultMaxPollInterval = 2 * time.Second
)

// pollFunc waits on attempt with some await call.
type pollFunc func(ctx context.Context, tb *recordingTB, attempt func() bool)

// pollGaps returns the waits between the first five attempts of poll, which fails
// the first four. It runs in a synctest bubble, so the gaps are exact.
func pollGaps(t *testing.T, poll pollFunc) []time.Duration {
	t.Helper()
	var gaps []time.Duration
	synctest.Test(t, func(t *testing.T) {
		var times []time.Time
		attempt := func() bool {
			times = append(times, time.Now())
			return len(times) == 5
		}
		tb := newRecordingTB()
		tb.run(func() { poll(t.Context(), tb, attempt) })
		require.False(t, tb.Failed())
		for i := 1; i < len(times); i++ {
			gaps = append(gaps, times[i].Sub(times[i-1]))
		}
	})
	return gaps
}

func requireTrue(opts ...await.Option) pollFunc {
	return func(_ context.Context, tb *recordingTB, attempt func() bool) {
		await.RequireTrue(tb, attempt, append([]await.Option{await.Timeout(time.Hour)}, opts...)...)
	}
}

type pollCase struct {
	name   string
	env    string
	maxEnv string
	poll   pollFunc
	want   []time.Duration
}

func runPollCases(t *testing.T, cases []pollCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv("AWAIT_POLL_INTERVAL", tc.env)
			}
			if tc.maxEnv != "" {
				t.Setenv("AWAIT_MAX_POLL_INTERVAL", tc.maxEnv)
			}
			require.Equal(t, tc.want, pollGaps(t, tc.poll))
		})
	}
}

// gaps lists durations in milliseconds.
func gaps(milliseconds ...int) []time.Duration {
	out := make([]time.Duration, len(milliseconds))
	for i, ms := range milliseconds {
		out[i] = time.Duration(ms) * time.Millisecond
	}
	return out
}

func TestConfig_PollInterval(t *testing.T) { //nolint:parallelsuitelint // t.Setenv forbids parallel tests
	t.Run("default", func(t *testing.T) {
		runPollCases(t, []pollCase{
			{
				name: "Require backs off from 100ms to the maximum",
				poll: func(ctx context.Context, tb *recordingTB, attempt func() bool) {
					await.Require(ctx, tb, func(at *await.T) {
						if !attempt() {
							at.Fail()
						}
					}, await.Timeout(time.Hour))
				},
				want: gaps(100, 200, 400, 800),
			},
			{name: "RequireTrue", poll: requireTrue(), want: gaps(100, 200, 400, 800)},
			{
				name: "zero interval in a formatted variant",
				poll: func(_ context.Context, tb *recordingTB, attempt func() bool) {
					await.RequireTruef(tb, attempt, time.Hour, 0, "waiting")
				},
				want: gaps(100, 200, 400, 800),
			},
		})
	})

	t.Run("PollBackoff", func(t *testing.T) {
		runPollCases(t, []pollCase{
			{name: "starts at the interval", poll: requireTrue(await.PollBackoff(250 * time.Millisecond)), want: gaps(250, 500, 1000, 2000)},
			{name: "zero selects the default", poll: requireTrue(await.PollBackoff(0)), want: gaps(100, 200, 400, 800)},
			{name: "stops growing at the maximum", poll: requireTrue(await.PollBackoff(time.Second)), want: gaps(1000, 2000, 2000, 2000)},
			{name: "above the maximum does not grow or shrink", poll: requireTrue(await.PollBackoff(10 * time.Second)), want: gaps(10000, 10000, 10000, 10000)},
		})
	})

	t.Run("PollFixed", func(t *testing.T) {
		runPollCases(t, []pollCase{
			{name: "does not back off", poll: requireTrue(await.PollFixed(70 * time.Millisecond)), want: gaps(70, 70, 70, 70)},
			{name: "is not capped", maxEnv: "20ms", poll: requireTrue(await.PollFixed(time.Second)), want: gaps(1000, 1000, 1000, 1000)},
			{
				name: "a set of options applies together",
				poll: requireTrue(await.Options(await.Timeout(time.Minute), await.PollFixed(30*time.Millisecond))),
				want: gaps(30, 30, 30, 30),
			},
			{
				name: "the last option wins",
				poll: requireTrue(await.PollBackoff(time.Second), nil, await.PollFixed(40*time.Millisecond)),
				want: gaps(40, 40, 40, 40),
			},
			{
				name: "a positional interval is fixed",
				poll: func(_ context.Context, tb *recordingTB, attempt func() bool) {
					await.RequireTruef(tb, attempt, time.Hour, 500*time.Millisecond, "waiting")
				},
				want: gaps(500, 500, 500, 500),
			},
		})
	})

	t.Run("AWAIT_POLL_INTERVAL", func(t *testing.T) {
		runPollCases(t, []pollCase{
			{name: "moves where the default starts", env: "30ms", poll: requireTrue(), want: gaps(30, 60, 120, 240)},
			{name: "loses to PollFixed", env: "30ms", poll: requireTrue(await.PollFixed(70 * time.Millisecond)), want: gaps(70, 70, 70, 70)},
			{name: "loses to PollBackoff", env: "30ms", poll: requireTrue(await.PollBackoff(250 * time.Millisecond)), want: gaps(250, 500, 1000, 2000)},
		})
	})

	t.Run("AWAIT_MAX_POLL_INTERVAL", func(t *testing.T) {
		runPollCases(t, []pollCase{
			{name: "caps the default", maxEnv: "300ms", poll: requireTrue(), want: gaps(100, 200, 300, 300)},
			{name: "caps an explicit PollBackoff", maxEnv: "1s", poll: requireTrue(await.PollBackoff(400 * time.Millisecond)), want: gaps(400, 800, 1000, 1000)},
			{name: "raises the cap", maxEnv: "10s", poll: requireTrue(await.PollBackoff(time.Second)), want: gaps(1000, 2000, 4000, 8000)},
			{name: "does not shorten a start above it", maxEnv: "200ms", env: "1s", poll: requireTrue(), want: gaps(1000, 1000, 1000, 1000)},
		})
	})

	t.Run("invalid intervals panic", func(t *testing.T) {
		t.Run("negative PollBackoff", func(t *testing.T) {
			require.PanicsWithValue(t, "await: negative poll interval -1ms", func() { await.PollBackoff(-time.Millisecond) })
		})
		t.Run("non-positive PollFixed", func(t *testing.T) {
			require.PanicsWithValue(t, "await: non-positive fixed poll interval 0s", func() { await.PollFixed(0) })
		})
		t.Run("negative formatted variant", func(t *testing.T) {
			require.PanicsWithValue(t, "await: negative poll interval -1ms", func() {
				await.RequireTruef(newRecordingTB(), func() bool { return true }, time.Second, -time.Millisecond, "waiting")
			})
		})
	})
}

type timeoutSuite struct {
	parallelsuite.Suite[*timeoutSuite]
}

func TestConfig_Timeout(t *testing.T) {
	parallelsuite.Run(t, &timeoutSuite{})
}

// giveUpAfter returns how long RequireTrue polls an always-false condition before it fails.
func (s *timeoutSuite) giveUpAfter(opts ...await.Option) time.Duration {
	var elapsed time.Duration
	s.Synctest(func(s *timeoutSuite) {
		start := time.Now()
		tb := newRecordingTB()
		tb.run(func() { await.RequireTrue(tb, func() bool { return false }, opts...) })
		s.True(tb.Failed())
		s.Contains(tb.fatals(), "not satisfied after")
		elapsed = time.Since(start)
	})
	return elapsed
}

func (s *timeoutSuite) TestTimeoutSetsHowLongToPoll() {
	s.Equal(5*time.Second, s.giveUpAfter(await.Timeout(5*time.Second)))
}

func (s *timeoutSuite) TestTheLastTimeoutWins() {
	s.Equal(3*time.Second, s.giveUpAfter(await.Timeout(time.Minute), nil, await.Timeout(3*time.Second)))
}

func (s *timeoutSuite) TestTheDefaultIsTenSeconds() {
	s.Equal(10*time.Second, s.giveUpAfter())
}

func (s *timeoutSuite) TestOptionsApplyInOrder() {
	set := await.Options(await.Timeout(time.Minute), await.Timeout(4*time.Second))
	s.Equal(4*time.Second, s.giveUpAfter(set), "within a set, the last option wins")
	s.Equal(2*time.Second, s.giveUpAfter(set, await.Timeout(2*time.Second)), "a later option overrides the set")
	s.Equal(4*time.Second, s.giveUpAfter(await.Timeout(2*time.Second), set), "a set overrides an earlier option")
	s.Equal(5*time.Second, s.giveUpAfter(await.Options(await.Options(await.Timeout(5*time.Second)))), "sets nest")
}

func (s *timeoutSuite) TestANonPositiveTimeoutPanics() {
	s.PanicsWithValue("await: non-positive timeout 0s", func() { await.Timeout(0) })
	s.PanicsWithValue("await: non-positive timeout -1s", func() { await.Timeout(-time.Second) })
}

func TestConfig_TimeoutEnvVar(t *testing.T) { //nolint:parallelsuitelint // t.Setenv forbids parallel tests
	t.Setenv("AWAIT_TIMEOUT", "3s")
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		tb := newRecordingTB()
		tb.run(func() { await.RequireTrue(tb, func() bool { return false }) })
		require.True(t, tb.Failed())
		require.Equal(t, 3*time.Second, time.Since(start), "AWAIT_TIMEOUT moves the default")
	})
	t.Run("loses to Timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			tb := newRecordingTB()
			tb.run(func() { await.RequireTrue(tb, func() bool { return false }, await.Timeout(7*time.Second)) })
			require.True(t, tb.Failed())
			require.Equal(t, 7*time.Second, time.Since(start))
		})
	})
}
