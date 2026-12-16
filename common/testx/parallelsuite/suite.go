package parallelsuite

import (
	"context"
	"flag"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	testifysuite "github.com/stretchr/testify/suite"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/internal/blocking"
	"go.temporal.io/testx/internal/nurseryjoin"
	"go.temporal.io/testx/nursery"
	"go.temporal.io/testx/testcontext"
)

// TestingSuite is the constraint for suite types.
type TestingSuite interface {
	testifysuite.TestingSuite
	//nolint:revive // ctx is last so callers can pass nil to mean "no override"; SA1012 forbids passing nil as the first ctx arg.
	copySuite(t *testing.T, parallel bool, assertT require.TestingT, ctx context.Context) TestingSuite
	//nolint:revive // see copySuite above.
	initSuite(t *testing.T, parallel bool, assertT require.TestingT, testState *suiteTestState, ctx context.Context)
	waitForGoroutines()
}

// AssertionsInitializer may be implemented by an embedded suite to bind
// additional assertions after each test, subtest, synctest bubble, or await attempt is initialized.
type AssertionsInitializer interface {
	InitAssertions()
}

// Suite provides parallel test execution with require-style (fail-fast) assertions.
//
// It enforces a strict rule: a test method (or subtest) must either use assertions
// directly OR create subtests via Run — not both.
type Suite[T TestingSuite] struct {
	testifyBase
	*require.Assertions

	guardT      guardT
	runParallel bool
	assertT     require.TestingT
	ctx         context.Context // override set in initSuite; nil means "use the test context"
	ownState    suiteTestState
	testState   *suiteTestState
}

type suiteTestState struct {
	tb testing.TB
}

// copySuite creates a fresh suite instance initialized for the given *testing.T.
// assertT overrides which TestingT assertions are bound to; nil means use the copy's own guardT.
// ctx overrides the suite's context; nil means use the test context (see [Suite.Context]).
//
//nolint:revive // ctx is last so callers can pass nil to mean "no override"; SA1012 forbids passing nil as the first ctx arg.
func (s *Suite[T]) copySuite(t *testing.T, parallel bool, assertT require.TestingT, ctx context.Context) TestingSuite {
	cp := reflect.New(reflect.TypeFor[T]().Elem()).Interface().(T)
	var testState *suiteTestState
	if t == s.guardT.T {
		testState = s.testState
	}
	cp.initSuite(t, parallel, assertT, testState, ctx)
	if initializer, ok := any(cp).(AssertionsInitializer); ok {
		initializer.InitAssertions()
	}
	return cp
}

//nolint:revive // see copySuite above.
func (s *Suite[T]) initSuite(t *testing.T, parallel bool, assertT require.TestingT, testState *suiteTestState, ctx context.Context) {
	g := &s.guardT
	g.name = t.Name()
	g.T = t
	g.hasSubtests.Store(false)
	s.runParallel = parallel
	s.ctx = ctx
	if testState == nil {
		s.ownState.tb = t
		testState = &s.ownState
	}
	s.testState = testState
	if s.runParallel {
		t.Parallel() //nolint:testifylint // parallelsuite intentionally supports parallel tests
	}
	if assertT == nil {
		assertT = g
	}
	s.assertT = assertT
	s.Assertions = require.New(assertT)
}

// T returns the *testing.T, panicking if the guard has been sealed.
func (s *Suite[T]) T() *testing.T {
	if s.guardT.hasSubtests.Load() {
		//nolint:forbidigo // Panics are fine in testing code.
		panic("parallelsuite: do not call T() after Run(); use the subtest callback's parameter instead")
	}
	return s.guardT.T
}

// TB returns the underlying test handle.
func (s *Suite[T]) TB() testing.TB {
	return s.T()
}

// Require returns assertions bound to the active test or await attempt.
func (s *Suite[T]) Require() *require.Assertions {
	return s.Assertions
}

// AssertionT returns the active assertion target.
func (s *Suite[T]) AssertionT() require.TestingT {
	return s.assertT
}

// Context returns the test-scoped context (created from [testcontext]).
// Inside an [Await] callback, it returns the await-scoped context.
// Inside a [Suite.Go] callback, it returns a context that is canceled when
// the test method or subtest callback returns, before the goroutines are joined.
// The first fatal goroutine failure also cancels it.
// Use [context.WithoutCancel] if the callback needs a context that stays live
// after the body returns.
//
// Call Context again to pick up a new deadline or decorator. See [testcontext.EnsureRemaining].
func (s *Suite[T]) Context() context.Context {
	if gt, ok := s.assertT.(*nursery.T); ok {
		return gt.Context()
	}
	if s.ctx != nil {
		return s.ctx
	}
	return testcontext.For(s.T())
}

// Rcv waits for and returns the next value from ch.
// A closed ch yields the zero value, as with a plain receive.
// It fails the test if the context ends before ch produces a value.
func (s *Suite[T]) Rcv[V any](ch <-chan V) V {
	t := s.T()
	t.Helper()
	if !nurseryjoin.Active(s.testState.tb) {
		return await.Rcv(t, ch)
	}
	ctx, tb := s.goroutineWaitScope()
	return blocking.Rcv(ctx, tb, ch)
}

// Snd waits to send value to ch.
// It fails the test if the context ends or ch closes before accepting the value.
func (s *Suite[T]) Snd[V any](ch chan<- V, value V) {
	t := s.T()
	t.Helper()
	if !nurseryjoin.Active(s.testState.tb) {
		await.Snd(t, ch, value)
		return
	}
	ctx, tb := s.goroutineWaitScope()
	blocking.Snd(ctx, tb, ch, value)
}

// Join waits for wg to finish or fails the test when its context ends.
func (s *Suite[T]) Join(wg *sync.WaitGroup) {
	t := s.T()
	t.Helper()
	if !nurseryjoin.Active(s.testState.tb) {
		await.Join(t, wg) //nolint:parallelsuitelint // delegate the suite shortcut to Await
		return
	}
	ctx, tb := s.goroutineWaitScope()
	blocking.Join(ctx, tb, wg)
}

func (s *Suite[T]) goroutineWaitScope() (context.Context, blocking.TestingT) {
	var tb blocking.TestingT = s.testState.tb
	if gt, ok := s.assertT.(*nursery.T); ok {
		tb = gt
	}
	return nursery.Context(s.testState.tb), tb
}

// Go runs fn in a new goroutine with a suite whose assertions are safe there.
// Inside fn, [Suite.Context] is canceled when the test method or subtest
// callback returns, before the goroutines are joined. Goroutines that should
// stop with the test can use that context directly.
//
// The helpers [Suite.Rcv], [Suite.Snd], and [Suite.Join] keep waiting across the
// body return. Wait for a goroutine's result in the body with [Suite.Join] or
// [Suite.Rcv]. The automatic join cleans up goroutines still running when the
// body returns. Use [context.WithoutCancel] on the callback's context if the
// goroutine needs it to stay live during the join.
//
// Start goroutines before calling [Suite.Await] or [Suite.AwaitTrue].
//
// See [nursery.Go].
func (s *Suite[T]) Go(fn func(T)) {
	t := s.T()
	if at, ok := s.assertT.(*await.T); ok {
		t.Helper()
		t.Error("parallelsuite: s.Go cannot be used inside an Await callback; start the goroutine before Await and wait for it in the body")
		at.FailNow()
		return
	}
	nursery.GoSkip(s.testState.tb, 1, func(gt *nursery.T) {
		fn(s.copySuite(t, false, gt, nil).(T))
	})
}

func (s *Suite[T]) waitForGoroutines() {
	nurseryjoin.Join(s.testState.tb)
}

func (s *Suite[T]) rejectWorkerCall(method, instruction string) {
	if gt, ok := s.assertT.(*nursery.T); ok {
		s.testState.tb.Helper()
		gt.Fatalf("parallelsuite: %s cannot be used inside a Go callback; %s", method, instruction)
	}
}

// Run creates a parallel subtest. The callback receives a fresh copy of the
// concrete suite type, initialized for the subtest's *testing.T.
// Start subtests in the test body.
func (s *Suite[T]) Run(name string, fn func(T)) bool {
	s.rejectWorkerCall("s.Run", "start subtests in the test body")
	return s.run(name, s.runParallel, fn)
}

// RunSequential creates a serialized subtest. Use it when the subtests
// intentionally share state and/or ordering between tests matters.
// Start subtests in the test body.
func (s *Suite[T]) RunSequential(name string, fn func(T)) bool {
	s.rejectWorkerCall("s.RunSequential", "start subtests in the test body")
	return s.run(name, false, fn)
}

func (s *Suite[T]) run(name string, parallel bool, fn func(T)) bool {
	pt := s.guardT.T // grab T before sealing
	s.guardT.markHasSubtests()
	return pt.Run(name, func(t *testing.T) {
		child := s.copySuite(t, parallel, nil, nil)
		defer child.waitForGoroutines()
		fn(child.(T))
	})
}

// Synctest runs fn with a fresh suite inside a [synctest.Test] bubble.
// Start the bubble in the test body and create subtests outside the bubble.
func (s *Suite[T]) Synctest(fn func(T)) {
	s.rejectWorkerCall("s.Synctest", "start the bubble in the test body")
	t := s.T()
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		child := s.copySuite(t, false, nil, nil)
		defer child.waitForGoroutines()
		fn(child.(T))
	})
}

// Await calls fn repeatedly until all assertions pass or the timeout is reached.
// Pass [await.Timeout] to set the timeout; the default is 10s. Polling backs off from 100ms to 2s. Pass
// [await.PollBackoff] to change where it starts, or [await.PollFixed] for a constant interval.
// Pass [await.Messagef] to add a formatted message to the timeout failure.
func (s *Suite[T]) Await(fn func(T), opts ...await.Option) {
	t := s.T()
	await.Require(s.Context(), s.awaitTB(t), func(at *await.T) {
		fn(s.copySuite(t, false, at, at.Context()).(T))
	}, opts...)
}

// AwaitTrue calls fn repeatedly until it returns true or the timeout is reached.
//
// Use it for simple local predicates only. Do not use assertions or side effects; use [Await] instead.
// Pass [await.Timeout] to set the timeout; the default is 10s. Polling backs off from 100ms to 2s. Pass
// [await.PollBackoff] to change where it starts, or [await.PollFixed] for a constant interval.
// Pass [await.Messagef] to add a formatted message to the timeout failure.
func (s *Suite[T]) AwaitTrue(fn func() bool, opts ...await.Option) {
	await.RequireTrue(s.awaitTB(s.T()), fn, opts...)
}

func (s *Suite[T]) awaitTB(t *testing.T) testing.TB {
	if gt, ok := s.assertT.(*nursery.T); ok {
		// Resolve the worker context before RequireTrue locks the testcontext store.
		return workerAwaitTB{TB: s.testState.tb, worker: gt, ctx: gt.Context()}
	}
	return t
}

// workerAwaitTB routes await failures through the nursery worker.
type workerAwaitTB struct {
	testing.TB
	worker *nursery.T
	ctx    context.Context
}

func (tb workerAwaitTB) Context() context.Context { return tb.ctx }

func (tb workerAwaitTB) Deadline() (time.Time, bool) {
	return testcontext.GoTestDeadline(tb.TB)
}

func (tb workerAwaitTB) Fail() { tb.worker.Fail() }

func (tb workerAwaitTB) FailNow() { tb.worker.FailNow() }

func (tb workerAwaitTB) Errorf(format string, args ...any) {
	tb.TB.Helper()
	tb.worker.Errorf(format, args...)
}

func (tb workerAwaitTB) Error(args ...any) {
	tb.TB.Helper()
	tb.worker.Error(args...)
}

func (tb workerAwaitTB) Fatalf(format string, args ...any) {
	tb.TB.Helper()
	tb.worker.Fatalf(format, args...)
}

func (tb workerAwaitTB) Fatal(args ...any) {
	tb.TB.Helper()
	tb.worker.Fatal(args...)
}

func (tb workerAwaitTB) Logf(format string, args ...any) {
	tb.TB.Helper()
	tb.worker.Logf(format, args...)
}

func (tb workerAwaitTB) Log(args ...any) {
	tb.TB.Helper()
	tb.worker.Log(args...)
}

// Run discovers and runs all exported Test* methods on the given suite in parallel.
//
// Each method gets its own fresh suite instance initialized for the subtest's
// *testing.T. Both the suite-level test and each method subtest are marked as
// parallel. The [Sequential] methods of a suite run first, before the suite-level test
// becomes parallel. Any sequential setup must happen before calling Run.
//
// The suite must embed [Suite] and have no other fields.
func Run[T TestingSuite](t *testing.T, s T, args ...any) {
	run(t, s, true, args...)
}

// RunLegacySequential behaves like [Run] but does not mark test methods as parallel.
//
// Deprecated: use [Run] for new tests. This only exists for backwards-compatibility
// with legacy behavior to ease migration.
func RunLegacySequential[T TestingSuite](t *testing.T, s T, args ...any) {
	run(t, s, false, args...)
}

// Sequential is a marker parameter. Declared as the first parameter of a Test
// method, it runs that method without t.Parallel(), so the method can use
// t.Setenv, t.Chdir, and other things that Go forbids in parallel tests:
//
//	func (s *envSuite) TestFromEnv(parallelsuite.Sequential) {
//		s.T().Setenv("NAME", "value")
//	}
//
// Go also forbids those under a parallel ancestor. So the suite-level test stays
// non-parallel while the Sequential methods run, one after another. If the suite has
// other methods, it then becomes parallel, so they run alongside other tests and the
// suite does not hold them back. The test passed to [Run] and its ancestors must
// not be parallel either, or the method's t.Setenv still panics.
//
// It must be the first parameter. A Sequential parameter anywhere else is rejected.
type Sequential struct{}

// sequentialMethod reports whether method declares the [Sequential] marker.
func sequentialMethod(method reflect.Method) bool {
	return method.Type.NumIn() > 1 && method.Type.In(1) == reflect.TypeFor[Sequential]()
}

func run[T TestingSuite](t *testing.T, s T, methodsParallel bool, args ...any) {
	t.Helper()

	typ := reflect.TypeFor[T]()
	if typ.Kind() != reflect.Pointer || typ.Elem().Kind() != reflect.Struct {
		//nolint:forbidigo // Panics are fine in testing code.
		panic(fmt.Sprintf("parallelsuite.Run: suite must be a pointer to a struct, got %v", typ))
	}
	structType := typ.Elem()

	validateSuiteStruct(structType)

	methods := discoverTestMethods(typ, structType, args)
	if len(methods) == 0 {
		//nolint:forbidigo // Panics are fine in testing code.
		panic(fmt.Sprintf("parallelsuite.Run: suite %s has no Test* methods", structType.Name()))
	}

	methods = applyTestifyMFilter(methods)
	if len(methods) == 0 {
		return // all methods filtered by -testify.m; nothing to run
	}

	argVals := make([]reflect.Value, len(args))
	for i, a := range args {
		argVals[i] = reflect.ValueOf(a)
	}

	var sequential, rest []reflect.Method
	for _, method := range methods {
		if sequentialMethod(method) {
			sequential = append(sequential, method)
		} else {
			rest = append(rest, method)
		}
	}

	// A suite with Sequential methods starts non-parallel, because Go forbids t.Setenv
	// under a parallel ancestor, and becomes parallel after they have run.
	s.initSuite(t, len(sequential) == 0, nil, nil, nil)
	defer s.waitForGoroutines()
	if initializer, ok := any(s).(AssertionsInitializer); ok {
		initializer.InitAssertions()
	}

	runMethods := func(methods []reflect.Method, isParallel bool) {
		for _, method := range methods {
			t.Run(method.Name, func(t *testing.T) {
				cpS := s.copySuite(t, isParallel, nil, nil)
				defer cpS.waitForGoroutines()
				callArgs := []reflect.Value{reflect.ValueOf(cpS)}
				if sequentialMethod(method) {
					callArgs = append(callArgs, reflect.ValueOf(Sequential{}))
				}
				method.Func.Call(append(callArgs, argVals...))
			})
		}
	}

	runMethods(sequential, false)
	if len(sequential) > 0 && len(rest) > 0 {
		t.Parallel() //nolint:testifylint // parallelsuite intentionally supports parallel tests
	}
	runMethods(rest, methodsParallel)
}

func validateSuiteStruct(structType reflect.Type) {
	if !strings.HasSuffix(structType.Name(), "Suite") {
		//nolint:forbidigo // Panics are fine in testing code.
		panic(fmt.Sprintf("parallelsuite.Run: struct name %q must end with \"Suite\"", structType.Name()))
	}

	if structType.NumField() != 1 {
		//nolint:forbidigo // Panics are fine in testing code.
		panic(fmt.Sprintf(
			"parallelsuite.Run: suite %s must have no fields besides the embedded parallelsuite.Suite; "+
				"pass parameters as extra args to Run instead (got %d fields)",
			structType.Name(), structType.NumField(),
		))
	}
	f := structType.Field(0)
	if !f.Anonymous {
		//nolint:forbidigo // Panics are fine in testing code.
		panic(fmt.Sprintf(
			"parallelsuite.Run: suite %s must embed parallelsuite.Suite, found named field %q",
			structType.Name(), f.Name,
		))
	}
}

// applyTestifyMFilter filters methods by the -testify.m flag. This is helpful
// for editor integrations like VSCode that take this suite for a testify suite.
//
// The flag is registered by testify's suite package (imported above); we share
// that registration via flag.Lookup rather than registering it a second time.
func applyTestifyMFilter(methods []reflect.Method) []reflect.Method {
	f := flag.Lookup("testify.m")
	if f == nil {
		return methods
	}
	pattern := f.Value.String()
	if pattern == "" {
		return methods
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		//nolint:forbidigo // Panics are fine in testing code.
		panic(fmt.Sprintf("parallelsuite: invalid regexp for -testify.m: %s", err))
	}
	var filtered []reflect.Method
	for _, m := range methods {
		if re.MatchString(m.Name) {
			filtered = append(filtered, m)
		}
	}
	return filtered
}

func discoverTestMethods(ptrType, structType reflect.Type, args []any) []reflect.Method {
	inheritedType := embeddedSuiteType(structType)

	for method := range ptrType.Methods() {
		name := method.Name
		_, inherited := inheritedType.MethodByName(name)
		if !strings.HasPrefix(name, "Test") && !inherited {
			//nolint:forbidigo // Panics are fine in testing code.
			panic(fmt.Sprintf(
				"parallelsuite.Run: suite %s has exported method %s that does not start with Test; "+
					"use a package-level function instead",
				structType.Name(), name,
			))
		}
	}

	var methods []reflect.Method
	for method := range ptrType.Methods() {
		if !strings.HasPrefix(method.Name, "Test") {
			continue
		}

		mt := method.Type
		for i := 2; i < mt.NumIn(); i++ {
			if mt.In(i) == reflect.TypeFor[Sequential]() {
				//nolint:forbidigo // Panics are fine in testing code.
				panic(fmt.Sprintf(
					"parallelsuite.Run: method %s.%s declares parallelsuite.Sequential as parameter %d; it must be the first parameter (%v)",
					structType.Name(), method.Name, i, mt,
				))
			}
		}

		// The receiver is followed by the optional Sequential marker, then the Run args.
		argOffset := 1
		expectedNumIn := 1 + len(args)
		if sequentialMethod(method) {
			argOffset++
			expectedNumIn++
		}
		if mt.NumOut() != 0 {
			//nolint:forbidigo // Panics are fine in testing code.
			panic(fmt.Sprintf(
				"parallelsuite.Run: method %s.%s must not have return values, got %v",
				structType.Name(), method.Name, mt,
			))
		}
		if mt.NumIn() != expectedNumIn {
			//nolint:forbidigo // Panics are fine in testing code.
			panic(fmt.Sprintf(
				"parallelsuite.Run: method %s.%s has wrong number of parameters: expected %d, got %d (%v)",
				structType.Name(), method.Name, expectedNumIn, mt.NumIn(), mt,
			))
		}

		for j, a := range args {
			paramType := mt.In(argOffset + j)
			argType := reflect.TypeOf(a)
			if !argType.AssignableTo(paramType) {
				//nolint:forbidigo // Panics are fine in testing code.
				panic(fmt.Sprintf(
					"parallelsuite.Run: method %s.%s parameter %d has type %v but Run arg has type %v",
					structType.Name(), method.Name, argOffset+j, paramType, argType,
				))
			}
		}

		methods = append(methods, method)
	}
	return methods
}

func embeddedSuiteType(structType reflect.Type) reflect.Type {
	typ := structType.Field(0).Type
	if typ.Kind() != reflect.Pointer {
		typ = reflect.PointerTo(typ)
	}
	return typ
}
