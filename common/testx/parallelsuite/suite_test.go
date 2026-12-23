package parallelsuite

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/nursery"
	"go.temporal.io/testx/testcontext"
)

type validSuite struct{ Suite[*validSuite] }

func (s *validSuite) TestA() {
	s.NotNil(s.T())

	ch := make(chan int, 1)
	s.Snd(ch, 42)
	s.Equal(42, s.Rcv(ch))
}

type synctestSuite struct{ Suite[*synctestSuite] }

func (s *synctestSuite) TestBubbleScope() {
	parent := s
	s.Synctest(func(s *synctestSuite) {
		synctest.Wait()
		s.NotSame(parent, s)
		s.NotSame(parent.T(), s.T())
	})
}

func TestSynctest(t *testing.T) {
	Run(t, &synctestSuite{})
}

type isolatedSuite struct{ Suite[*isolatedSuite] }

func (s *isolatedSuite) TestFirst(instances chan<- *isolatedSuite) {
	s.Snd(instances, s)
}

func (s *isolatedSuite) TestSecond(instances chan<- *isolatedSuite) {
	s.Snd(instances, s)
}

func TestRunIsolatesMethods(t *testing.T) {
	instances := make(chan *isolatedSuite, 2)
	t.Cleanup(func() {
		require.Len(t, instances, 2)
		first, second := <-instances, <-instances
		require.NotSame(t, first, second)
		require.NotSame(t, first.T(), second.T())
	})
	Run(t, &isolatedSuite{}, instances)
}

type validWithArgsSuite struct{ Suite[*validWithArgsSuite] }

func (s *validWithArgsSuite) TestA(name string, count int) {
	s.Equal("hello", name)
	s.Equal(42, count)
}

type noTestMethodsSuite struct{ Suite[*noTestMethodsSuite] }

type wrongSigSuite struct{ Suite[*wrongSigSuite] }

func (s *wrongSigSuite) TestBad(t *testing.T) {} //nolint:unused

type badNameTests struct{ Suite[*badNameTests] }

func (s *badNameTests) TestA() {} //nolint:unused

type exportedNonTestSuite struct{ Suite[*exportedNonTestSuite] }

func (s *exportedNonTestSuite) TestA()  {}
func (s *exportedNonTestSuite) Helper() {} //nolint:unused

type hasExtraFieldsSuite struct {
	Suite[*hasExtraFieldsSuite]
	x int //nolint:unused
}

func (s *hasExtraFieldsSuite) TestA() {} //nolint:unused

type setupTestSuite struct{ Suite[*setupTestSuite] }

func (s *setupTestSuite) TestA()     {}
func (s *setupTestSuite) SetupTest() {} //nolint:unused

type awaitTrueSuite struct{ Suite[*awaitTrueSuite] }

func (s *awaitTrueSuite) TestAwaitTrue() {
	var attempts atomic.Int32
	s.AwaitTrue(func() bool {
		attempts.Add(1)
		return true
	}, await.Timeout(time.Second), await.PollFixed(time.Millisecond))
	s.Equal(int32(1), attempts.Load())
}

func (s *awaitTrueSuite) TestAwaitTrueFalseRetry() {
	for name, opts := range map[string][]await.Option{
		"explicit interval": {await.PollFixed(time.Millisecond)},
		"default interval":  nil,
	} {
		s.Run(name, func(s *awaitTrueSuite) {
			var attempts atomic.Int32
			s.AwaitTrue(func() bool {
				return attempts.Add(1) == 2
			}, append([]await.Option{await.Timeout(time.Second)}, opts...)...)
			s.Equal(int32(2), attempts.Load())
		})
	}
}

type awaitMessageSuite struct{ Suite[*awaitMessageSuite] }

const awaitMessageChildEnv = "PARALLELSUITE_AWAIT_MESSAGE_CHILD"

func TestAwaitMessage(t *testing.T) {
	Run(t, &awaitMessageSuite{}, os.Getenv(awaitMessageChildEnv) == "1")
}

func (s *awaitMessageSuite) TestAwait(child bool) {
	if !child {
		s.checkTimeoutOutput("TestAwait")
		return
	}
	for name, opts := range awaitMessageOptions() {
		s.Run(name, func(s *awaitMessageSuite) {
			s.Synctest(func(s *awaitMessageSuite) {
				s.Await(func(s *awaitMessageSuite) {
					s.Fail("not ready")
				}, opts...)
			})
		})
	}
}

func (s *awaitMessageSuite) TestAwaitTrue(child bool) {
	if !child {
		s.checkTimeoutOutput("TestAwaitTrue")
		return
	}
	for name, opts := range awaitMessageOptions() {
		s.Run(name, func(s *awaitMessageSuite) {
			s.Synctest(func(s *awaitMessageSuite) {
				s.AwaitTrue(func() bool { return false }, opts...)
			})
		})
	}
}

func awaitMessageOptions() map[string][]await.Option {
	timeout := await.Timeout(7 * time.Millisecond)
	return map[string][]await.Option{
		"fixed":   {await.Messagef("%s condition %d", "fixed", 42), timeout, await.PollFixed(2 * time.Millisecond)},
		"backoff": {await.PollBackoff(2 * time.Millisecond), await.Messagef("overridden"), timeout, await.Messagef("%s condition %d", "backoff", 42)},
	}
}

// checkTimeoutOutput runs the failing suite method in a subprocess because the suite uses a real *testing.T.
func (s *awaitMessageSuite) checkTimeoutOutput(method string) {
	exe, err := os.Executable()
	s.NoError(err)
	cmd := exec.CommandContext(s.Context(), exe, "-test.run=^TestAwaitMessage$/^"+method+"$")
	cmd.Env = append(os.Environ(), awaitMessageChildEnv+"=1")
	output, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	s.ErrorAs(err, &exitErr, "%s", output)
	s.Equal(1, exitErr.ExitCode(), "%s", output)
	s.Regexp(`fixed condition 42 \(not satisfied after 7ms\)\n\s+details:\n\s+attempts\s+= 5\b`, string(output))
	s.Regexp(`backoff condition 42 \(not satisfied after 7ms\)\n\s+details:\n\s+attempts\s+= 4\b`, string(output))
	s.NotContains(string(output), "overridden")
}

type contextSuite struct{ Suite[*contextSuite] }

func (s *contextSuite) TestContextHasDeadline() {
	deadline, ok := s.Context().Deadline()
	s.True(ok)
	s.Positive(time.Until(deadline))
}

func (s *contextSuite) TestAwaitUsesSuiteContext() {
	type key struct{}

	for name, opts := range map[string][]await.Option{
		"explicit interval": {await.PollFixed(time.Millisecond)},
		"default interval":  nil,
	} {
		s.Run(name, func(s *contextSuite) {
			testcontext.AttachDecorator(s.T(), key{}, func(ctx context.Context) context.Context {
				return context.WithValue(ctx, key{}, "decorated")
			})

			s.Await(func(s *contextSuite) {
				s.Equal("decorated", s.Context().Value(key{}))
				deadline, ok := s.Context().Deadline()
				s.True(ok)
				s.Less(time.Until(deadline), 200*time.Millisecond)
			}, append([]await.Option{await.Timeout(100 * time.Millisecond)}, opts...)...)
		})
	}
}

type sealAfterRunSuite struct{ Suite[*sealAfterRunSuite] }

func (s *sealAfterRunSuite) TestAssertionAfterRun() {
	// Calling Run seals the parent's assertions and T().
	s.Run("subtest", func(s *sealAfterRunSuite) {
		s.NotNil(s.T()) // subtest assertions work fine
	})

	t := s.guardT.T

	// After Run: even passing assertions panic.
	require.Panics(t, func() { s.NotNil(t) })

	// T() also panics after Run.
	require.Panics(t, func() { s.T() })

	// Context() resolves through T() and also panics after Run.
	require.Panics(t, func() { s.Context() })

	// Channel helpers resolve through T() and also panic after Run.
	ch := make(chan int, 1)
	require.Panics(t, func() { s.Snd(ch, 42) })
	require.Panics(t, func() { s.Rcv(ch) })

	var wg sync.WaitGroup
	require.Panics(t, func() { s.Join(&wg) })
}

func TestRun_AcceptsSuite(t *testing.T) {
	t.Run("no args", func(t *testing.T) {
		require.NotPanics(t, func() { Run(t, &validSuite{}) })
	})
	t.Run("with args", func(t *testing.T) {
		require.NotPanics(t, func() { Run(t, &validWithArgsSuite{}, "hello", 42) })
	})
	t.Run("legacy", func(t *testing.T) {
		require.NotPanics(t, func() { RunLegacySequential(t, &validSuite{}) }) //nolint:staticcheck // SA1019: validating deprecated legacy runner
	})
	t.Run("await true", func(t *testing.T) {
		require.NotPanics(t, func() { Run(t, &awaitTrueSuite{}) })
	})
	t.Run("context", func(t *testing.T) {
		require.NotPanics(t, func() { Run(t, &contextSuite{}) })
	})
}

func TestRun_RejectsSuite(t *testing.T) {
	t.Run("no Test methods", func(t *testing.T) {
		require.Panics(t, func() { Run(t, &noTestMethodsSuite{}) })
	})
	t.Run("wrong method signature", func(t *testing.T) {
		require.Panics(t, func() { Run(t, &wrongSigSuite{}) })
	})
	t.Run("extra fields", func(t *testing.T) {
		require.Panics(t, func() { Run(t, &hasExtraFieldsSuite{}) })
	})
	t.Run("name not ending in Suite", func(t *testing.T) {
		require.Panics(t, func() { Run(t, &badNameTests{}) })
	})
	t.Run("non-Test exported method", func(t *testing.T) {
		require.Panics(t, func() { Run(t, &exportedNonTestSuite{}) })
	})
	t.Run("SetupTest forbidden", func(t *testing.T) {
		require.Panics(t, func() { Run(t, &setupTestSuite{}) })
	})
}

type multiMethodSuite struct{ Suite[*multiMethodSuite] }

func (s *multiMethodSuite) TestFoo() {}
func (s *multiMethodSuite) TestBar() {}
func (s *multiMethodSuite) TestBaz() {}

func TestApplyTestifyMFilter(t *testing.T) {
	typ := reflect.TypeFor[*multiMethodSuite]()
	methods := discoverTestMethods(typ, typ.Elem(), nil)

	setFlag := func(t *testing.T, pattern string) {
		t.Helper()
		require.NoError(t, flag.Set("testify.m", pattern))
		t.Cleanup(func() { _ = flag.Set("testify.m", "") })
	}

	t.Run("no filter", func(t *testing.T) {
		require.Equal(t, methods, applyTestifyMFilter(methods))
	})
	t.Run("exact match", func(t *testing.T) {
		setFlag(t, "^TestBar$")
		filtered := applyTestifyMFilter(methods)
		require.Len(t, filtered, 1)
		require.Equal(t, "TestBar", filtered[0].Name)
	})
	t.Run("prefix match", func(t *testing.T) {
		setFlag(t, "^TestBa")
		filtered := applyTestifyMFilter(methods)
		require.Len(t, filtered, 2)
	})
	t.Run("no match", func(t *testing.T) {
		setFlag(t, "^TestNope$")
		require.Empty(t, applyTestifyMFilter(methods))
	})
}

func TestGuardSeal(t *testing.T) {
	t.Run("assertion after Run", func(t *testing.T) {
		Run(t, &sealAfterRunSuite{})
	})
}

type sequentialSuite struct{ Suite[*sequentialSuite] }

// TestParallel sorts before TestSequentialEnv, so it would run first if the methods were
// serialized. It runs only after the sequential method has finished and undone its Setenv.
func (s *sequentialSuite) TestParallel(name string, done *atomic.Bool, baseline string) {
	s.True(done.Load(), "the sequential method has finished")
	s.Equal(baseline, os.Getenv(name), "its Setenv has been undone")
}

func (s *sequentialSuite) TestSequentialEnv(_ Sequential, name string, done *atomic.Bool, _ string) {
	s.T().Setenv(name, "set")
	s.Equal("set", os.Getenv(name))
	done.Store(true)
}

type sequentialMethodsSuite struct{ Suite[*sequentialMethodsSuite] }

func TestSequential(t *testing.T) {
	Run(t, &sequentialMethodsSuite{})
}

func (s *sequentialMethodsSuite) TestSequentialMethods(_ Sequential) {
	const name = "PARALLELSUITE_SEQUENTIAL"
	var done atomic.Bool
	Run(s.T(), &sequentialSuite{}, name, &done, os.Getenv(name))
}

// TestSequentialMethodSubtests checks that subtests of a Sequential method are sequential
// too, whether they come from Run or RunSequential, so they can use t.Setenv.
func (s *sequentialSuite) TestSequentialSubtests(_ Sequential, name string, _ *atomic.Bool, _ string) {
	s.Run("Run", func(s *sequentialSuite) { //nolint:parallelsuitelint // Run is the API under test here.
		s.T().Setenv(name+"_RUN", "set")
	})
	s.RunSequential("RunSequential", func(s *sequentialSuite) {
		s.T().Setenv(name+"_RUN_SEQUENTIAL", "set")
	})
}

type misplacedSequentialSuite struct {
	Suite[*misplacedSequentialSuite]
}

func (s *misplacedSequentialSuite) TestBad(_ string, _ Sequential) {} //nolint:unused

func (s *sequentialMethodsSuite) TestRun_RejectsMisplacedSequential() {
	const want = "parallelsuite.Run: method misplacedSequentialSuite.TestBad declares parallelsuite.Sequential as parameter 2; " +
		"it must be the first parameter (func(*parallelsuite.misplacedSequentialSuite, string, parallelsuite.Sequential))"
	s.PanicsWithValue(want, func() { Run(s.T(), &misplacedSequentialSuite{}) })
	s.PanicsWithValue(want, func() { Run(s.T(), &misplacedSequentialSuite{}, "name", Sequential{}) })
}

type markedSuite struct{ Suite[*markedSuite] }

func (s *markedSuite) TestMarked(_ Sequential, name string, count int) {} //nolint:unused
func (s *markedSuite) TestUnmarked(name string, count int)             {} //nolint:unused

type plainSuite struct{ Suite[*plainSuite] }

func (s *plainSuite) TestUnmarked(name string, count int) {} //nolint:unused

func (s *sequentialMethodsSuite) TestDiscoverSequentialMethods() {
	discover := func(suite any, args ...any) []reflect.Method {
		typ := reflect.TypeOf(suite)
		return discoverTestMethods(typ, typ.Elem(), args)
	}

	s.Run("the marker is not an argument", func(s *sequentialMethodsSuite) {
		methods := discover(&markedSuite{}, "name", 1)
		s.Len(methods, 2)
		marked := map[string]bool{}
		for _, method := range methods {
			marked[method.Name] = sequentialMethod(method)
		}
		s.Equal(map[string]bool{"TestMarked": true, "TestUnmarked": false}, marked)
	})

	s.Run("arguments after the marker are checked", func(s *sequentialMethodsSuite) {
		s.PanicsWithValue(
			"parallelsuite.Run: method markedSuite.TestMarked parameter 3 has type int but Run arg has type string",
			func() { discover(&markedSuite{}, "name", "not a count") })
	})

	s.Run("the marker is counted in the number of parameters", func(s *sequentialMethodsSuite) {
		s.PanicsWithValue(
			"parallelsuite.Run: method markedSuite.TestMarked has wrong number of parameters: expected 5, got 4 (func(*parallelsuite.markedSuite, parallelsuite.Sequential, string, int))",
			func() { discover(&markedSuite{}, "name", 1, "extra") })
	})

	s.Run("the marker cannot be a Run argument", func(s *sequentialMethodsSuite) {
		s.Panics(func() { discover(&markedSuite{}, Sequential{}, 1) })
	})

}

type overlapSuite struct{ Suite[*overlapSuite] }

func (s *overlapSuite) TestSequential(_ Sequential, _, _ chan struct{}) {}

// TestParallel waits for the other suite's parallel method, so it only passes if the two
// suites run alongside each other.
func (s *overlapSuite) TestParallel(mine, theirs chan struct{}) {
	close(mine)
	select {
	case <-theirs:
	case <-time.After(10 * time.Second):
		s.Fail("the other suite's parallel method never ran alongside this one")
	}
}

func (s *sequentialMethodsSuite) TestSequentialMethodsDoNotHoldBackOtherSuites(_ Sequential) {
	a, b := make(chan struct{}), make(chan struct{})
	s.RunSequential("A", func(s *sequentialMethodsSuite) { Run(s.T(), &overlapSuite{}, a, b) })
	s.RunSequential("B", func(s *sequentialMethodsSuite) { Run(s.T(), &overlapSuite{}, b, a) })
}

type goSuite struct{ Suite[*goSuite] }

func TestGoSuite(t *testing.T) {
	Run(t, &goSuite{})
}

func (s *goSuite) TestWorkerContextUsesTestContext() {
	type key struct{}

	tb := s.T()
	name := tb.Name()
	deadline, ok := s.Context().Deadline()
	s.True(ok)

	started, attached := make(chan struct{}), make(chan struct{})
	s.Go(func(s *goSuite) {
		before := s.Context()
		close(started)
		s.Rcv(attached)

		s.Equal(name, testcontext.Name(before))
		got, ok := before.Deadline()
		s.True(ok)
		s.Equal(deadline, got)
		s.Nil(before.Value(key{}))
		s.Equal("decorated", s.Context().Value(key{}))
	})

	s.Rcv(started)
	testcontext.AttachDecorator(tb, key{}, func(ctx context.Context) context.Context {
		return context.WithValue(ctx, key{}, "decorated")
	})
	close(attached)
}

func (s *goSuite) TestWorkerLoopAndPollStopWhenMethodReturns() {
	ready := make(chan context.Context, 2)
	s.Go(func(s *goSuite) {
		s.Snd(ready, s.Context())
		watchdog := time.After(time.Second)
		for s.Context().Err() == nil {
			select {
			case <-watchdog:
				s.FailNow("worker loop did not stop")
			default:
				runtime.Gosched()
			}
		}
		s.ErrorContains(context.Cause(s.Context()), "test body returned")
	})
	s.Go(func(s *goSuite) {
		ctx := s.Context()
		s.Snd(ready, ctx)
		select {
		case <-ctx.Done():
			s.ErrorContains(context.Cause(ctx), "test body returned")
		case <-time.After(time.Second):
			s.FailNow("worker poll did not stop")
		}
	})

	s.NoError(s.Rcv(ready).Err())
	s.NoError(s.Rcv(ready).Err())
}

func (s *goSuite) TestWorkerContextWithoutCancelStaysLiveDuringJoin() {
	s.Run("subtest", func(s *goSuite) {
		ready := make(chan struct{})
		s.Go(func(s *goSuite) {
			ctx := s.Context()
			detached := context.WithoutCancel(ctx)
			close(ready)
			select {
			case <-ctx.Done():
				s.ErrorContains(context.Cause(ctx), "test body returned")
				s.NoError(detached.Err())
			case <-time.After(time.Second):
				s.FailNow("subtest worker context did not stop")
			}
		})
		s.Rcv(ready)
	})
}

func (s *goSuite) TestReadersFinishAfterBodyReleasesBarrier() {
	s.Synctest(func(s *goSuite) {
		const readers = 1024
		var barrier sync.WaitGroup
		barrier.Add(1)
		value := make(chan struct{})
		finished := make(chan struct{}, readers)
		for range readers {
			s.Go(func(s *goSuite) {
				s.Join(&barrier)
				s.Rcv(value)
				s.Snd(finished, struct{}{})
			})
		}
		s.Go(func(s *goSuite) {
			s.Join(&barrier)
			<-time.After(time.Millisecond)
			close(value)
		})
		s.T().Cleanup(func() {
			s.Len(finished, readers)
		})
		synctest.Wait()
		barrier.Done()
	})
}

func (s *goSuite) TestWorkerSendsAfterContextBoundCall() {
	for _, tc := range []struct {
		name    string
		receive bool
	}{
		{name: "BodyReceives", receive: true},
		{name: "BodyReturns"},
	} {
		s.Run(tc.name, func(s *goSuite) {
			s.Synctest(func(s *goSuite) {
				results := make(chan error, 1)
				s.Go(func(s *goSuite) {
					ctx := s.Context()
					select {
					case <-time.After(time.Second):
					case <-ctx.Done():
					}
					s.Snd(results, context.Cause(ctx))
				})
				if tc.receive {
					s.NoError(s.Rcv(results))
				} else {
					s.T().Cleanup(func() {
						select {
						case cause := <-results:
							s.ErrorContains(cause, "test body returned")
						default:
							s.FailNow("worker did not send its result")
						}
					})
					synctest.Wait()
				}
			})
		})
	}
}

func (s *goSuite) TestFailedBodyUnblocksWorkerSend() {
	s.Synctest(func(s *goSuite) {
		tb := &goRecordingTB{TB: s.T()}
		s.testState.tb = tb
		afterSend := false
		s.Go(func(s *goSuite) {
			s.Snd(make(chan int), 1)
			afterSend = true
		})
		synctest.Wait()

		tb.Fail()
		start := time.Now()
		s.waitForGoroutines()
		s.Equal(start, time.Now())
		s.False(afterSend)
		s.Equal([]string{"context ended while waiting to send to channel: context canceled"}, tb.errors)
	})
}

func (s *goSuite) TestCapturedOuterContextCanCauseJoinTimeout() {
	s.Synctest(func(s *goSuite) {
		tb := &goRecordingTB{TB: s.T()}
		s.testState.tb = tb
		outer := s.Context()
		release := make(chan struct{})
		defer close(release)

		_, file, line, _ := runtime.Caller(0)
		s.Go(func(*goSuite) {
			select {
			case <-outer.Done(): //nolint:parallelsuitelint // The test captures the outer context on purpose to show the join timeout.
			case <-release:
			}
		})
		synctest.Wait()
		start := time.Now()
		s.waitForGoroutines()
		s.Equal(10*time.Second, time.Since(start))
		s.NoError(outer.Err())
		s.Equal([]string{fmt.Sprintf("nursery: goroutine started at %s:%d did not finish within 10s after the test body returned; use the goroutine's own context, which stops with the body, not a context captured outside", file, line+1)}, tb.errors)
	})
}

func (s *goSuite) TestWorkerAssertionReportsAtCallSite() {
	s.Synctest(func(s *goSuite) {
		tb := &goRecordingTB{TB: s.T()}
		s.testState.tb = tb
		location := make(chan string, 1)
		continued := false
		s.Go(func(s *goSuite) {
			_, file, line, _ := runtime.Caller(0)
			s.Snd(location, fmt.Sprintf("%s:%d", filepath.Base(file), line+2))
			s.Equal("want", "got")
			continued = true
		})

		s.waitForGoroutines()
		s.False(continued)
		s.Len(tb.errors, 1)
		s.Contains(tb.errors[0], s.Rcv(location))
		s.Contains(tb.errors[0], "Not equal")
	})
}

func (s *goSuite) TestJoinBeforeMethodCleanup() {
	checkJoinedBeforeCleanup(&s.Suite)
}

func (s *goSuite) TestDirectNurseryGoJoinsBeforeMethodCleanup() {
	tb := s.T()
	finished := make(chan error, 1)
	tb.Cleanup(func() {
		select {
		case err := <-finished:
			s.NoError(err, "the worker finished after cleanup began")
		default:
			s.FailNow("the worker did not finish before cleanup")
		}
	})
	startNurseryWorker(&s.Suite, func(t *nursery.T) {
		<-t.Context().Done()
		finished <- tb.Context().Err()
	})
}

func startNurseryWorker[T TestingSuite](s *Suite[T], fn func(*nursery.T)) {
	nursery.Go(s.T(), fn)
}

func (s *goSuite) TestJoinBeforeSubtestCleanup() {
	s.Run("Run", func(s *goSuite) {
		checkJoinedBeforeCleanup(&s.Suite)
	})
	s.RunSequential("RunSequential", func(s *goSuite) {
		checkJoinedBeforeCleanup(&s.Suite)
	})
}

func (s *goSuite) TestBlockingHelpersWakeOnFatalFailure() {
	for _, tc := range []struct {
		name string
		wait func(*goSuite)
		want string
	}{
		{
			name: "Rcv",
			wait: func(s *goSuite) { s.Rcv(make(chan int)) },
			want: "context ended while waiting to receive from channel: context canceled",
		},
		{
			name: "Snd",
			wait: func(s *goSuite) { s.Snd(make(chan int), 1) },
			want: "context ended while waiting to send to channel: context canceled",
		},
		{
			name: "Join",
			wait: func(s *goSuite) {
				var wg sync.WaitGroup
				wg.Add(1)
				defer wg.Done()
				s.Join(&wg)
			},
			want: "context ended while waiting for wait group: context canceled",
		},
	} {
		s.Run(tc.name, func(s *goSuite) {
			s.Synctest(func(s *goSuite) {
				tb := &goRecordingTB{TB: s.T()}
				s.testState.tb = tb

				start := time.Now()
				s.Go(func(s *goSuite) {
					<-time.After(time.Second)
					s.FailNow("worker failed")
				})
				tc.wait(s)

				s.Equal(time.Second, time.Since(start))
				s.Equal([]string{tc.want}, tb.fatals)
			})
		})
	}
}

func (s *goSuite) TestAwaitSucceedsInWorker() {
	s.Synctest(func(s *goSuite) {
		finished := make(chan struct{})
		s.Go(func(s *goSuite) {
			start := time.Now()
			opts := []await.Option{await.Timeout(time.Second), await.PollFixed(time.Millisecond)}
			s.Await(func(s *goSuite) {
				s.Equal(time.Millisecond, time.Since(start))
			}, opts...)
			s.AwaitTrue(func() bool {
				return time.Since(start) == 2*time.Millisecond
			}, opts...)
			close(finished)
		})
		s.Rcv(finished)
	})
}

func (s *goSuite) TestAwaitTimeoutInWorkerWakesBody() {
	for _, tc := range []struct {
		name   string
		await  func(*goSuite, await.Option)
		report string
	}{
		{
			name: "Await",
			await: func(s *goSuite, timeout await.Option) {
				s.Await(func(s *goSuite) { s.Fail("not ready") }, timeout)
			},
			report: "Require",
		},
		{
			name: "AwaitTrue",
			await: func(s *goSuite, timeout await.Option) {
				s.AwaitTrue(func() bool { return false }, timeout)
			},
			report: "RequireTrue",
		},
	} {
		s.Run(tc.name, func(s *goSuite) {
			s.Synctest(func(s *goSuite) {
				tb := &goRecordingTB{TB: s.T()}
				s.testState.tb = tb
				continued := false
				start := time.Now()
				s.Go(func(s *goSuite) {
					tc.await(s, await.Timeout(time.Second))
					continued = true
				})

				s.Rcv(make(chan int))
				elapsed := time.Since(start)
				s.waitForGoroutines()
				s.Equal(time.Second, elapsed)
				s.False(continued)
				s.True(tb.Failed())
				s.NotEmpty(tb.errors)
				s.Contains(tb.errors[len(tb.errors)-1], tc.report+": condition not satisfied after 1s")
				s.Equal([]string{"context ended while waiting to receive from channel: context canceled"}, tb.fatals)
			})
		})
	}
}

func (s *goSuite) TestWorkerRejectsSubtestsAndSynctest() {
	for _, tc := range []struct {
		name        string
		call        func(*goSuite, func(*goSuite))
		instruction string
	}{
		{
			name:        "Run",
			call:        func(s *goSuite, fn func(*goSuite)) { s.Run("child", fn) },
			instruction: "start subtests in the test body",
		},
		{
			name:        "RunSequential",
			call:        func(s *goSuite, fn func(*goSuite)) { s.RunSequential("child", fn) },
			instruction: "start subtests in the test body",
		},
		{
			name:        "Synctest",
			call:        (*goSuite).Synctest,
			instruction: "start the bubble in the test body",
		},
	} {
		s.Run(tc.name, func(s *goSuite) {
			s.Synctest(func(s *goSuite) {
				tb := &goRecordingTB{TB: s.T()}
				s.testState.tb = tb
				called, continued := false, false
				start := time.Now()
				s.Go(func(s *goSuite) {
					tc.call(s, func(*goSuite) { called = true })
					continued = true
				})

				s.Rcv(make(chan int))
				elapsed := time.Since(start)
				s.waitForGoroutines()
				s.Zero(elapsed)
				s.False(called)
				s.False(continued)
				s.True(tb.Failed())
				s.Equal([]string{fmt.Sprintf("parallelsuite: s.%s cannot be used inside a Go callback; %s", tc.name, tc.instruction)}, tb.errors)
				s.Equal([]string{"context ended while waiting to receive from channel: context canceled"}, tb.fatals)
			})
		})
	}
}

type goFailureSuite struct{ Suite[*goFailureSuite] }

const goFailureChildEnv = "PARALLELSUITE_GO_FAILURE_CHILD"

func TestGoFailures(t *testing.T) {
	Run(t, &goFailureSuite{}, os.Getenv(goFailureChildEnv) == "1")
}

func (s *goFailureSuite) TestDirectNurseryGoWakesBody(child bool) {
	if !child {
		output := s.failureOutput("TestDirectNurseryGoWakesBody")
		s.Contains(output, "direct worker failed")
		s.Contains(output, "context ended while waiting to receive from channel: context canceled")
		return
	}
	s.Synctest(func(s *goFailureSuite) {
		startNurseryWorker(&s.Suite, func(t *nursery.T) {
			<-time.After(time.Second)
			t.Fatal("direct worker failed")
		})
		s.Rcv(make(chan int))
	})
}

func (s *goFailureSuite) TestGoRejectedInAwait(child bool) {
	if !child {
		output := s.failureOutput("TestGoRejectedInAwait")
		s.Equal(2, strings.Count(output, "parallelsuite: s.Go cannot be used inside an Await callback; start the goroutine before Await and wait for it in the body"))
		s.Equal(2, strings.Count(output, "Require: the test was marked failed directly"))
		s.Contains(output, "RequireTrue: the test was marked failed directly")
		s.NotContains(output, "second attempt")
		s.NotContains(output, "attempt continued after s.Go")
		s.NotContains(output, "worker started")
		return
	}
	for _, name := range []string{"Await", "AwaitTrueWithAttemptSuite"} {
		s.Run(name, func(s *goFailureSuite) {
			s.Synctest(func(s *goFailureSuite) {
				tb := s.T()
				attempts := 0
				s.Await(func(s *goFailureSuite) {
					startWorker := func() {
						attempts++
						if attempts > 1 {
							tb.Error("second attempt")
						}
						s.Go(func(*goFailureSuite) { tb.Error("worker started") }) //nolint:parallelsuitelint // Exercise the runtime rejection.
						tb.Error("attempt continued after s.Go")
					}
					if name == "Await" {
						startWorker()
						return
					}
					s.AwaitTrue(func() bool {
						startWorker()
						return true
					}, await.Timeout(time.Second))
				}, await.Timeout(time.Second))
			})
		})
	}
}

func (s *goFailureSuite) failureOutput(method string) string {
	s.T().Helper()
	exe, err := os.Executable()
	s.NoError(err)
	cmd := exec.CommandContext(s.Context(), exe, "-test.run=^TestGoFailures$/^"+method+"$")
	cmd.Env = append(os.Environ(), goFailureChildEnv+"=1")
	output, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	s.ErrorAs(err, &exitErr, "%s", output)
	s.Equal(1, exitErr.ExitCode(), "%s", output)
	return string(output)
}

type goTopLevelSuite struct{ Suite[*goTopLevelSuite] }

func TestGoJoinsTopLevel(t *testing.T) {
	runGoTopLevelSuite(t, &goTopLevelSuite{})
}

func runGoTopLevelSuite(t *testing.T, root *goTopLevelSuite) {
	Run(t, root, root)
}

func (s *goTopLevelSuite) TestJoinBeforeTopLevelCleanup(_ Sequential, root *goTopLevelSuite) {
	checkJoinedBeforeCleanup(&root.Suite)
}

func checkJoinedBeforeCleanup[T interface {
	TestingSuite
	Context() context.Context
}](s *Suite[T]) {
	tb := s.T()
	tb.Helper()
	type contextErrors struct {
		callback error
		test     error
	}
	finished := make(chan contextErrors, 1)
	tb.Cleanup(func() {
		select {
		case errs := <-finished:
			require.Equal(tb, contextErrors{callback: context.Canceled}, errs)
		default:
			require.FailNow(tb, "cleanup ran before the goroutine finished")
		}
	})
	s.Go(func(s T) {
		ctx := s.Context()
		<-ctx.Done()
		finished <- contextErrors{callback: ctx.Err(), test: tb.Context().Err()} //nolint:parallelsuitelint // T is a type parameter without Snd.
	})
}

type goRecordingTB struct {
	testing.TB
	errors []string
	fatals []string
	failed atomic.Bool
}

func (*goRecordingTB) Helper() {}

func (r *goRecordingTB) Fail() { r.failed.Store(true) }

func (r *goRecordingTB) Failed() bool { return r.failed.Load() }

func (r *goRecordingTB) Errorf(format string, args ...any) {
	r.Fail()
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *goRecordingTB) Fatalf(format string, args ...any) {
	r.fatals = append(r.fatals, fmt.Sprintf(format, args...))
}
