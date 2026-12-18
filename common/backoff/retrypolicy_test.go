package backoff

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/server/common/clock"
)

type (
	RetryPolicySuite struct {
		*require.Assertions // override suite.Suite.Assertions with require.Assertions; this means that s.NotNil(nil) will stop the test, not merely log an error
		suite.Suite
	}
)

// ExampleExponentialRetryPolicy_WithMaximumInterval demonstrates example delays with a backoff coefficient of 2 and a
// maximum interval of 10 seconds. Keep in mind that there is a random jitter in these times, so they are not exactly
// what you'd expect.
func ExampleExponentialRetryPolicy_WithMaximumInterval() {
	jitterRand.Store(rand.New(rand.NewSource(42)))

	p1 := NewExponentialRetryPolicy(time.Second).
		WithBackoffCoefficient(2.0).
		WithMaximumInterval(0).
		WithMaximumAttempts(0).
		WithExpirationInterval(0)
	p1copy := *p1
	p2 := &p1copy
	p2 = p2.WithMaximumInterval(time.Second * 10)
	var e1, e2 time.Duration
	fmt.Printf("%-10s| %15s| %15s\n", "Attempt", "Delay", "Capped Delay")
	for attempts := range 10 {
		d1 := p1.ComputeNextDelay(e1, attempts, nil)
		d2 := p2.ComputeNextDelay(e2, attempts, nil)
		e1 += d1
		e2 += d2
		_, _ = fmt.Printf(
			"%-10d| %14.1fs| %14.1fs\n",
			attempts,
			d1.Round(100*time.Millisecond).Seconds(),
			d2.Round(100*time.Millisecond).Seconds(),
		)
	}
	// Output:
	// Attempt   |           Delay|    Capped Delay
	// 0         |            0.0s|            0.0s
	// 1         |            0.8s|            0.9s
	// 2         |            1.7s|            1.6s
	// 3         |            3.3s|            3.2s
	// 4         |            7.2s|            7.2s
	// 5         |           15.1s|            9.6s
	// 6         |           26.2s|            8.8s
	// 7         |           62.8s|            9.4s
	// 8         |          112.8s|            9.5s
	// 9         |          219.7s|            8.3s
}

func TestRetryPolicySuite(t *testing.T) {
	suite.Run(t, new(RetryPolicySuite))
}

func (s *RetryPolicySuite) SetupTest() {
	s.Assertions = require.New(s.T()) // Have to define our overridden assertions in the test setup. If we did it earlier, s.T() will return nil
}

func (s *RetryPolicySuite) TestExponentialBackoff() {
	policy := createPolicy(time.Second).
		WithMaximumInterval(10 * time.Second)

	expectedResult := []time.Duration{1, 2, 4, 8, 10}
	for i, d := range expectedResult {
		expectedResult[i] = d * time.Second
	}

	r, _ := createRetrier(policy)
	for _, expected := range expectedResult {
		min, max := getNextBackoffRange(expected)
		next := r.NextBackOff(nil)
		s.GreaterOrEqual(next, min, "NextBackoff too low")
		s.Less(next, max, "NextBackoff too high")
	}
}

func (s *RetryPolicySuite) TestNumberOfAttempts() {
	maxAttempts := 5
	policy := createPolicy(time.Second).
		WithMaximumAttempts(maxAttempts)

	r, _ := createRetrier(policy)
	var next time.Duration
	for i := 0; i < maxAttempts-1; i++ {
		next = r.NextBackOff(nil)
		s.NotEqual(done, next)
	}

	s.Equal(done, r.NextBackOff(nil))
}

// Test to make sure relative maximum interval for each retry is honoured
func (s *RetryPolicySuite) TestMaximumInterval() {
	policy := createPolicy(time.Second).
		WithMaximumInterval(10 * time.Second)

	expectedResult := []time.Duration{1, 2, 4, 8, 10, 10, 10, 10, 10, 10}
	for i, d := range expectedResult {
		expectedResult[i] = d * time.Second
	}

	r, _ := createRetrier(policy)
	for _, expected := range expectedResult {
		min, max := getNextBackoffRange(expected)
		next := r.NextBackOff(nil)
		s.GreaterOrEqual(next, min, "NextBackoff too low")
		s.Less(next, max, "NextBackoff too high")
	}
}

func (s *RetryPolicySuite) TestBackoffCoefficient() {
	policy := createPolicy(2 * time.Second).
		WithBackoffCoefficient(1.0)

	r, _ := createRetrier(policy)
	min, max := getNextBackoffRange(2 * time.Second)
	for range 10 {
		next := r.NextBackOff(nil)
		s.GreaterOrEqual(next, min, "NextBackoff too low")
		s.Less(next, max, "NextBackoff too high")
	}
}

func (s *RetryPolicySuite) TestExpirationInterval() {
	policy := createPolicy(2 * time.Second).
		WithExpirationInterval(5 * time.Minute)

	r, ts := createRetrier(policy)
	ts.Advance(6 * time.Minute)
	next := r.NextBackOff(nil)

	s.Equal(done, next)
}

func (s *RetryPolicySuite) TestExpirationOverflow() {
	policy := createPolicy(2 * time.Second).
		WithExpirationInterval(5 * time.Second)

	r, ts := createRetrier(policy)
	next := r.NextBackOff(nil)
	min, max := getNextBackoffRange(2 * time.Second)
	s.GreaterOrEqual(next, min, "NextBackoff too low")
	s.Less(next, max, "NextBackoff too high")

	ts.Advance(2 * time.Second)

	next = r.NextBackOff(nil)
	min, max = getNextBackoffRange(3 * time.Second)
	s.GreaterOrEqual(next, min, "NextBackoff too low")
	s.Less(next, max, "NextBackoff too high")
}

func (s *RetryPolicySuite) TestDefaultPublishRetryPolicy() {
	policy := NewExponentialRetryPolicy(50 * time.Millisecond).
		WithExpirationInterval(time.Minute).
		WithMaximumInterval(10 * time.Second)

	r, ts := createRetrier(policy)
	expectedResult := []time.Duration{
		50 * time.Millisecond,
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
		3200 * time.Millisecond,
		6400 * time.Millisecond,
		10000 * time.Millisecond,
		10000 * time.Millisecond,
		10000 * time.Millisecond,
		10000 * time.Millisecond,
		7250 * time.Millisecond,
		done,
	}

	for _, expected := range expectedResult {
		next := r.NextBackOff(nil)
		if expected == done {
			s.Equal(done, next, "backoff not done yet!!!")
		} else {
			min, max := getNextBackoffRange(expected)
			s.GreaterOrEqual(next, min, "NextBackoff too low: actual: %v, min: %v", next, min)
			s.Less(next, max, "NextBackoff too high: actual: %v, max: %v", next, max)
			ts.Advance(expected)
		}
	}
}

func (s *RetryPolicySuite) TestNoMaxAttempts() {
	policy := createPolicy(50 * time.Millisecond).
		WithExpirationInterval(time.Minute).
		WithMaximumInterval(10 * time.Second)

	r, ts := createRetrier(policy)
	for range 100 {
		next := r.NextBackOff(nil)
		s.True(next > 0 || next == done, "Unexpected value for next retry duration: %v", next)
		ts.Advance(next)
	}
}

func (s *RetryPolicySuite) TestUnbounded() {
	policy := createPolicy(50 * time.Millisecond)

	r, ts := createRetrier(policy)
	for range 100 {
		next := r.NextBackOff(nil)
		s.True(next > 0 || next == done, "Unexpected value for next retry duration: %v", next)
		ts.Advance(next)
	}
}

// Validate that a policy without maximum interval and expiration interval stops retrying once
// the computed interval overflows time.Duration. The conversion of an out-of-range float64 to
// int64 is platform-dependent (it saturates to MaxInt64 on arm64 but wraps negative on amd64),
// so without an explicit overflow check the policy returns a ~292-year backoff on arm64.
func (s *RetryPolicySuite) TestUnboundedOverflowReturnsDone() {
	policy := createPolicy(time.Second)

	// initialInterval * 2^(100-1) overflows int64 nanoseconds by a wide margin
	s.Equal(done, policy.ComputeNextDelay(0, 100, nil))
}

// Validate that a policy with a maximum interval keeps retrying at the capped interval even
// after the raw exponential computation overflows.
func (s *RetryPolicySuite) TestOverflowWithMaximumIntervalStillRetries() {
	policy := createPolicy(time.Second).WithMaximumInterval(10 * time.Second)

	next := policy.ComputeNextDelay(0, 100, nil)
	s.NotEqual(done, next)
	s.Greater(next, time.Duration(0))
	s.LessOrEqual(next, 10*time.Second)
}

// Validate that ErrorDependentRetryPolicy returns the expected delay for a given error, with and without jitter
func (s *RetryPolicySuite) TestErrorDependentPolicy() {
	var twoSecondError = fmt.Errorf("two seconds")
	var threeSecondError = fmt.Errorf("two seconds")

	delayForError := func(err error) time.Duration {
		switch {
		case errors.Is(err, twoSecondError):
			return 2 * time.Second
		case errors.Is(err, threeSecondError):
			return 3 * time.Second
		default:
			return 1 * time.Second
		}
	}

	policy := NewErrorDependentRetryPolicy(delayForError).WithMaximumAttempts(4)
	retrier, ts := createRetrier(policy)

	delay := retrier.NextBackOff(fmt.Errorf("other error"))
	s.Equal(1*time.Second, delay)
	ts.Advance(delay)

	delay = retrier.NextBackOff(twoSecondError)
	s.Equal(2*time.Second, delay)
	ts.Advance(delay)

	delay = retrier.NextBackOff(threeSecondError)
	s.Equal(3*time.Second, delay)
	ts.Advance(delay)

	delay = retrier.NextBackOff(threeSecondError)
	s.Equal(done, delay)

	// Test with jitter. Sample many times and require at least one delay strictly above
	// the base: a single sample can't distinguish working jitter from jitter pinned to the
	// base value. ComputeNextDelay is called directly so the attempt counter doesn't
	// exhaust WithMaximumAttempts.
	jitterPolicy := NewErrorDependentRetryPolicy(delayForError).WithMaximumAttempts(4).WithJitter(0.1)
	sawJitter := false
	for range 1000 {
		delay = jitterPolicy.ComputeNextDelay(0, 1, errors.New("other error"))
		s.GreaterOrEqual(delay, 1*time.Second)
		s.Less(delay, 1100*time.Millisecond)
		if delay > 1*time.Second {
			sawJitter = true
		}
	}
	s.True(sawJitter, "jitter was never applied; delay stayed at the base value")
}

func (s *RetryPolicySuite) TestConstantDelayPolicy() {
	policy := NewConstantDelayRetryPolicy(2 * time.Second).WithMaximumAttempts(4)
	retrier, ts := createRetrier(policy)

	delay := retrier.NextBackOff(nil)
	s.Equal(2*time.Second, delay)
	ts.Advance(delay)

	delay = retrier.NextBackOff(nil)
	s.Equal(2*time.Second, delay)
	ts.Advance(delay)

	delay = retrier.NextBackOff(nil)
	s.Equal(2*time.Second, delay)
	ts.Advance(delay)

	delay = retrier.NextBackOff(nil)
	s.Equal(done, delay)

	// Test with jitter. See TestErrorDependentPolicy for why this samples repeatedly
	// and asserts that some delay exceeds the base value.
	jitterPolicy := NewConstantDelayRetryPolicy(2 * time.Second).WithMaximumAttempts(4).WithJitter(0.1)
	sawJitter := false
	for range 1000 {
		delay = jitterPolicy.ComputeNextDelay(0, 1, nil)
		s.GreaterOrEqual(delay, 2*time.Second)
		s.Less(delay, 2200*time.Millisecond)
		if delay > 2*time.Second {
			sawJitter = true
		}
	}
	s.True(sawJitter, "jitter was never applied; delay stayed at the base value")
}

func (s *RetryPolicySuite) TestConditionalRetryPolicy() {
	sentinel := errors.New("sentinel")
	whenTrue := NewConstantDelayRetryPolicy(time.Second)
	whenFalse := NewConstantDelayRetryPolicy(2 * time.Second).WithMaximumAttempts(2)
	policy := NewConditionalRetryPolicy(
		func(err error) bool { return errors.Is(err, sentinel) },
		whenTrue,
		whenFalse,
	)

	// Non-matching error follows the whenFalse policy.
	s.Equal(2*time.Second, policy.ComputeNextDelay(0, 1, errors.New("other")))
	s.Equal(done, policy.ComputeNextDelay(0, 2, errors.New("other")))

	// Matching error follows the whenTrue policy regardless of attempt count.
	s.Equal(time.Second, policy.ComputeNextDelay(0, 100, sentinel))
}

// Validate jitter computation
func (s *RetryPolicySuite) TestAddJitter() {
	delay := 1 * time.Second
	jitter := 0.5
	sawJitter := false
	for range 1000 {
		jitteredDelay := addJitter(delay, jitter)
		s.GreaterOrEqual(jitteredDelay, 1*time.Second)
		s.Less(jitteredDelay, 1500*time.Millisecond)
		if jitteredDelay > delay {
			sawJitter = true
		}
	}
	// The bound above admits the un-jittered base value, so assert the jitter is actually
	// applied rather than truncated away.
	s.True(sawJitter, "jitter was never applied; delay stayed at the base value")

	// A zero jitter percentage must return the base delay exactly.
	s.Equal(delay, addJitter(delay, 0))
}

func createPolicy(initialInterval time.Duration) *ExponentialRetryPolicy {
	policy := NewExponentialRetryPolicy(initialInterval).
		WithBackoffCoefficient(2).
		WithMaximumInterval(NoInterval).
		WithExpirationInterval(NoInterval).
		WithMaximumAttempts(noMaximumAttempts)

	return policy
}

func createRetrier(policy RetryPolicy) (Retrier, *clock.EventTimeSource) {
	ts := clock.NewEventTimeSource()
	ts.Update(time.Time{})
	return NewRetrier(policy, ts), ts
}

func getNextBackoffRange(duration time.Duration) (time.Duration, time.Duration) {
	rangeMin := time.Duration(0.8 * float64(duration))
	return rangeMin, duration
}

func (s *RetryPolicySuite) TestRetrierRealClockKeepsMonotonicReading() {
	source := clock.NewRealTimeSource()
	for _, realSource := range []clock.TimeSource{source, &source} {
		r := NewRetrier(NewConstantDelayRetryPolicy(time.Second), realSource).(*retrierImpl)
		s.NotEqual(r.startTime.Round(0), r.startTime)
		r.Reset()
		s.NotEqual(r.startTime.Round(0), r.startTime)
	}

	r, eventSource := createRetrier(NewConstantDelayRetryPolicy(time.Second))
	eventSource.Advance(3 * time.Second)
	s.Equal(3*time.Second, r.(*retrierImpl).getElapsedTime())
	r.Reset()
	s.Zero(r.(*retrierImpl).getElapsedTime())
}
