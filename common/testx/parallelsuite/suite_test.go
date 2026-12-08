package parallelsuite

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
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
	instances <- s
}

func (s *isolatedSuite) TestSecond(instances chan<- *isolatedSuite) {
	instances <- s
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

func (s *awaitTrueSuite) TestAwaitTruef() {
	s.AwaitTruef(func() bool {
		return true
	}, time.Second, time.Millisecond, "condition should pass")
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

type shardingSuite struct{ Suite[*shardingSuite] }

func (s *shardingSuite) TestA(ran chan string) {
	s.Snd(ran, "TestA")
	s.Run("nested", func(s *shardingSuite) { s.Snd(ran, "nested") })
}
func (s *shardingSuite) TestB(_ Sequential, ran chan string) { s.Snd(ran, "TestB") }
func (s *shardingSuite) TestC(ran chan string)               { s.Snd(ran, "TestC") }

// TestRunShardingProcess is the entry point of the child process that TestRunSharding starts, so it must
// be a plain test function that the parent selects with -test.run.
//
//nolint:parallelsuitelint // child process entry point.
func TestRunShardingProcess(t *testing.T) {
	if os.Getenv("TESTX_SHARD_PROCESS") == "" {
		return
	}

	ran := make(chan string, 4)
	t.Cleanup(func() {
		close(ran)
		got := make([]string, 0)
		for name := range ran {
			got = append(got, name)
		}
		slices.Sort(got)
		require.Equal(t, strings.Fields(os.Getenv("TESTX_SHARD_WANT")), got)
	})

	t.Run("suite", func(t *testing.T) {
		if os.Getenv("TESTX_SHARD_DUPLICATE_NAME") == "true" {
			t.Run("TestB", func(*testing.T) {})
		}

		if os.Getenv("TESTX_SHARD_LEGACY") == "true" {
			RunLegacySequential(t, &shardingSuite{}, ran) //nolint:staticcheck // SA1019: sharding must also work in the legacy runner.
		} else {
			Run(t, &shardingSuite{}, ran)
		}
	})
}

type runShardingSuite struct{ Suite[*runShardingSuite] }

func TestRunSharding(t *testing.T) {
	Run(t, &runShardingSuite{})
}

func (s *runShardingSuite) TestRunSharding() {
	for _, tc := range []struct {
		name            string
		total           string
		index           string
		legacy          bool
		manifestPackage string // defaults to this package
		duplicateName   bool
		filter          string
		want            string
		wantErr         string
	}{
		{name: "unlisted package runs unsharded", total: "4", index: "1", manifestPackage: "example.com/other", want: "TestA TestB TestC nested"},
		{name: "unlisted package validates the index", total: "4", index: "invalid", manifestPackage: "example.com/other", wantErr: "parsing TESTSHARD_INDEX"},
		{name: "disabled", want: "TestA TestB TestC nested"},
		{name: "one shard", total: "1", index: "0", want: "TestA TestB TestC nested"},
		{name: "owns nested test", total: "4", index: "0", want: "TestA nested"},
		{name: "shard with two tests", total: "2", index: "1", want: "TestB TestC"},
		{name: "empty shard", total: "4", index: "3"},
		{name: "legacy", total: "4", index: "0", legacy: true, want: "TestA nested"},
		{name: "duplicate subtest name", total: "4", index: "2", duplicateName: true, filter: "^TestB$", want: "TestB"},
		{name: "method filter", total: "4", index: "1", filter: "^TestB$", want: "TestB"},
	} {
		s.Run(tc.name, func(s *runShardingSuite) {
			// The shard configuration comes from a manifest, as it does in CI.
			manifestPackage := cmp.Or(tc.manifestPackage, "go.temporal.io/testx/parallelsuite")
			configFile := filepath.Join(s.T().TempDir(), "test-shard.yml")
			config := fmt.Sprintf("lanes: {a: {packages: [%s]}}", manifestPackage)
			s.NoError(os.WriteFile(configFile, []byte(config), 0600))
			units := "TestRunShardingProcess/suite/TestA: 30, TestRunShardingProcess/suite/TestB: 20, TestRunShardingProcess/suite/TestC: 10"
			if tc.duplicateName {
				// The second sibling named TestB is TestB#01. Timing it apart from TestB means that
				// the suite has to look it up by that name.
				units += ", TestRunShardingProcess/suite/TestB#01: 15"
			}
			timings := fmt.Sprintf("lanes: {a: {%s: {%s}}}", manifestPackage, units)
			s.NoError(os.WriteFile(filepath.Join(filepath.Dir(configFile), "test-shard.gen.yml"), []byte(timings), 0600))

			// Run the suite in a child process so each case sees its own environment.
			executable, err := os.Executable()
			s.NoError(err)
			cmd := exec.CommandContext(s.Context(), executable, "-test.run=^TestRunShardingProcess$", "-testify.m="+tc.filter)
			cmd.Env = append(os.Environ(),
				"TESTX_SHARD_PROCESS=1",
				"TESTX_SHARD_DUPLICATE_NAME="+strconv.FormatBool(tc.duplicateName),
				"TESTX_SHARD_LEGACY="+strconv.FormatBool(tc.legacy),
				"TESTX_SHARD_WANT="+tc.want,
				"TESTSHARD_COUNT="+tc.total,
				"TESTSHARD_INDEX="+tc.index,
				"TESTSHARD_CONFIG_FILE="+configFile,
			)

			output, err := cmd.CombinedOutput()
			if tc.wantErr != "" {
				s.Error(err, "%s", output)
				s.Equal(1, strings.Count(string(output), tc.wantErr), "%s", output)
				return
			}
			s.NoError(err, "%s", output)
		})
	}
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
