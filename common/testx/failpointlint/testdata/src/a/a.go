package a

import (
	"context"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var (
	sw    failpoint.Switch
	fault failpoint.FaultKey
	wrap  failpoint.Wrapper
)

type server struct{ reg *failpoint.Registry }

func (s *server) helper() *failpoint.Registry { return s.reg }

func scope() string { return "" }

func callCallback(s *server, key testonlyfailpoint.ValueKey[func()], tenant testonlyfailpoint.Dimension, name string) {
	testonlyfailpoint.Call(context.Background(), key, s.reg)
	testonlyfailpoint.Call(context.Background(), key, s.reg, tenant.Is(name))
	testonlyfailpoint.Call(context.Background(), key, s.reg, tenant.Is(scope())) // want `argument of Call runs even without the test_dep build tag`
	if testonlyfailpoint.Enabled {
		testonlyfailpoint.Call(context.Background(), key, s.reg, tenant.Is(scope()))
	}
}

// Accepted forms.

func andLeft(s *server) bool {
	return s.reg != nil && sw.Trip(context.Background(), s.reg)
}

func nilOnLeft(s *server) bool {
	return nil != s.reg && sw.ForScope(scope()).Trip(context.Background(), s.reg)
}

func orLeft(s *server) bool {
	return s.reg == nil || sw.Trip(context.Background(), s.reg)
}

func boundInIf(s *server) {
	if r := s.reg; r != nil && sw.ForScope(scope()).Trip(context.Background(), r) {
		return
	}
}

func enclosingIf(s *server) error {
	if s.reg != nil {
		if sw.Trip(context.Background(), s.reg) {
			return nil
		}
	}
	return nil
}

func enclosingIfParens(s *server) {
	if (s.reg != nil) && true {
		sw.Trip(context.Background(), s.reg)
	}
}

func elseBranch(s *server) {
	if s.reg == nil {
		return
	} else {
		sw.Trip(context.Background(), s.reg)
	}
}

func elseBranchNonTerminating(s *server) {
	if s.reg == nil {
		scope()
	} else {
		sw.Trip(context.Background(), s.reg)
	}
}

func negated(s *server) {
	if !(s.reg == nil) {
		sw.Trip(context.Background(), s.reg)
	}
}

func earlyExit(s *server, other bool) {
	if s.reg == nil || other {
		return
	}
	sw.Trip(context.Background(), s.reg)
	sw.Trip(context.Background(), s.reg)
}

func earlyExitNilOnLeft(s *server) {
	if nil == s.reg {
		panic("no registry")
	}
	sw.Trip(context.Background(), s.reg)
}

func earlyExitParenthesizedPanic(ctx context.Context, r *failpoint.Registry) {
	if r == nil {
		(panic)("no registry")
	}
	sw.Trip(ctx, r)
}

func earlyExitInLoop(s *server, n int) {
	for i := 0; i < n; i++ {
		if s.reg == nil {
			continue
		}
		sw.Trip(context.Background(), s.reg)
	}
}

func earlyExitInSwitch(s *server, n int) {
	switch n {
	case 1:
		if s.reg == nil {
			break
		}
		sw.Trip(context.Background(), s.reg)
	}
}

func earlyExitNestedBlock(s *server, ok bool) {
	if s.reg == nil {
		return
	}
	if ok {
		sw.Trip(context.Background(), s.reg)
	}
}

func guardInLoopBody(regs []*failpoint.Registry) {
	for _, r := range regs {
		if r != nil {
			sw.Trip(context.Background(), r)
		}
	}
}

func closureNeverReassigned(r *failpoint.Registry) func() bool {
	if r == nil {
		return nil
	}
	return func() bool { return sw.Trip(context.Background(), r) }
}

func goroutineNeverReassigned(r *failpoint.Registry) {
	if r != nil {
		go func() { sw.Trip(context.Background(), r) }()
	}
}

func assignedBeforeGuard(s *server) {
	s.reg = &failpoint.Registry{}
	if s.reg != nil {
		sw.Trip(context.Background(), s.reg)
	}
}

func otherMethodsIgnored(o failpoint.Other) bool {
	return o.Trip(1)
}

// Reported forms.

func unguarded(s *server) bool {
	return sw.ForScope(scope()).Trip(context.Background(), s.reg) // want `must be guarded by .s\.reg != nil.`
}

func unguardedFail(ctx context.Context, r *failpoint.Registry) error {
	return fault.Fail(ctx, r) // want `must be guarded`
}

func unguardedFailWith(ctx context.Context, r *failpoint.Registry) error {
	return fault.FailWith(ctx, r, nil) // want `must be guarded`
}

func guardedFail(ctx context.Context, r *failpoint.Registry) error {
	if r == nil {
		return nil
	}
	return fault.Fail(ctx, r)
}

func differentExpression(s *server, r *failpoint.Registry) bool {
	return r != nil && sw.Trip(context.Background(), s.reg) // want `must be guarded`
}

func guardOnOtherField(s, t *server) bool {
	return t.reg != nil && sw.Trip(context.Background(), s.reg) // want `must be guarded`
}

func callInGuardedExpression(s *server) bool {
	return s.helper() != nil && sw.Trip(context.Background(), s.helper()) // want `cannot be matched to a guard`
}

func orWrongSide(r *failpoint.Registry) bool {
	return r != nil || sw.Trip(context.Background(), r) // want `must be guarded`
}

func andRight(r *failpoint.Registry) bool {
	return sw.Trip(context.Background(), r) && r != nil // want `must be guarded`
}

func ifElseWrongBranch(r *failpoint.Registry) {
	if r != nil {
		return
	} else {
		sw.Trip(context.Background(), r) // want `must be guarded`
	}
}

func ifBodyOfNilCheck(r *failpoint.Registry) {
	if r == nil {
		sw.Trip(context.Background(), r) // want `must be guarded`
	}
}

func nonTerminatingNilCheck(r *failpoint.Registry) {
	if r == nil {
		scope()
	}
	sw.Trip(context.Background(), r) // want `must be guarded`
}

func shadowedPanic(ctx context.Context, r *failpoint.Registry) {
	panic := func(string) {}
	if r == nil {
		panic("no registry")
	}
	sw.Trip(ctx, r) // want `must be guarded`
}

func orExitWithoutRegistry(r *failpoint.Registry, other bool) {
	if r != nil || other {
		return
	}
	sw.Trip(context.Background(), r) // want `must be guarded`
}

func andExit(r *failpoint.Registry, other bool) {
	if r == nil && other {
		return
	}
	sw.Trip(context.Background(), r) // want `must be guarded`
}

func exitAfterCall(r *failpoint.Registry) {
	sw.Trip(context.Background(), r) // want `must be guarded`
	if r == nil {
		return
	}
}

func exitInSiblingBlock(r *failpoint.Registry, ok bool) {
	if ok {
		if r == nil {
			return
		}
	}
	sw.Trip(context.Background(), r) // want `must be guarded`
}

func shadowed(s *server) {
	r := s.reg
	if r != nil {
		r := &failpoint.Registry{}
		_ = r
		sw.Trip(context.Background(), r) // want `must be guarded`
	}
}

func shadowedByParameter(r *failpoint.Registry) {
	if r != nil {
		func(r *failpoint.Registry) {
			sw.Trip(context.Background(), r) // want `must be guarded`
		}(nil)
	}
}

func reassignedAfterGuard(r *failpoint.Registry, other *failpoint.Registry) {
	if r == nil {
		return
	}
	r = other
	sw.Trip(context.Background(), r) // want `must be guarded`
}

func reassignedPrefix(s *server, other *server) {
	if s.reg == nil {
		return
	}
	s = other
	sw.Trip(context.Background(), s.reg) // want `must be guarded`
}

func reassignedInCondition(r, other *failpoint.Registry) {
	if r != nil {
		r = other
		sw.Trip(context.Background(), r) // want `must be guarded`
	}
}

func reassignedAfterConditionCheck(ctx context.Context, r *failpoint.Registry) {
	if r != nil && resetAndContinue(&r) {
		sw.Trip(ctx, r) // want `must be guarded`
	}
}

func reassignedInAndChain(ctx context.Context, r *failpoint.Registry) bool {
	return r != nil && resetAndContinue(&r) && sw.Trip(ctx, r) // want `must be guarded`
}

func reassignedInOrChain(ctx context.Context, r *failpoint.Registry) bool {
	return r == nil || !resetAndContinue(&r) || sw.Trip(ctx, r) // want `must be guarded`
}

func reassignedOnShortCircuitPath(ctx context.Context, r *failpoint.Registry) {
	if (r != nil && resetAndContinue(&r)) || r != nil {
		sw.Trip(ctx, r) // want `must be guarded`
	}
}

func reassignedBeforeEarlyExit(ctx context.Context, r *failpoint.Registry) {
	if r == nil || !resetAndContinue(&r) {
		return
	}
	sw.Trip(ctx, r) // want `must be guarded`
}

func reassignedBeforeConditionCheck(ctx context.Context, r *failpoint.Registry) {
	if resetAndContinue(&r) && r != nil {
		sw.Trip(ctx, r)
	}
}

func recheckedInAndChain(ctx context.Context, r *failpoint.Registry) bool {
	return r != nil && resetAndContinue(&r) && r != nil && sw.Trip(ctx, r)
}

func resetAndContinue(r **failpoint.Registry) bool {
	*r = nil
	return true
}

func addressTaken(r *failpoint.Registry) {
	if r != nil {
		reset(&r)
		sw.Trip(context.Background(), r) // want `must be guarded`
	}
}

func reset(**failpoint.Registry) {}

func reassignedLaterInLoop(r, other *failpoint.Registry, n int) {
	if r == nil {
		return
	}
	for i := 0; i < n; i++ {
		sw.Trip(context.Background(), r) // want `must be guarded`
		r = other
	}
}

func reassignedAfterClosure(r *failpoint.Registry) func() bool {
	if r == nil {
		return nil
	}
	f := func() bool { return sw.Trip(context.Background(), r) } // want `must be guarded`
	r = nil
	return f
}

func reassignedAfterGoroutine(r *failpoint.Registry) {
	if r != nil {
		go func() { sw.Trip(context.Background(), r) }() // want `must be guarded`
		r = nil
	}
}

// The report is at the start of the statement, where a change to the guard lands.
func multiLine(r *failpoint.Registry) bool {
	if // want `must be guarded`
	true &&
		sw.Trip(context.Background(), r) {
		return true
	}
	return false
}

func multiLineGuarded(r *failpoint.Registry) bool {
	if r != nil &&
		sw.Trip(context.Background(), r) {
		return true
	}
	return false
}

func reguardedAfterReassignment(r, other *failpoint.Registry) {
	if r == nil {
		return
	}
	r = other
	if r == nil {
		return
	}
	sw.Trip(context.Background(), r)
}

func reassignedInElse(r, other *failpoint.Registry) {
	if r == nil {
		return
	} else {
		r = other
	}
	sw.Trip(context.Background(), r) // want `must be guarded`
}

func guardedWrap(r *failpoint.Registry, call func() (int, error)) (int, error) {
	if r != nil {
		return wrap.Wrap(context.Background(), r, nil, call)
	}
	return call()
}

func unguardedWrap(r *failpoint.Registry, call func() (int, error)) (int, error) {
	return wrap.Wrap(context.Background(), r, nil, call) // want `must be guarded`
}

func cheapWrap(ctx context.Context, r *failpoint.Registry, call func() (int, error)) (int, error) {
	return wrap.Wrap(ctx, r, nil, call)
}

func guardedExplicitWrap(ctx context.Context, r *failpoint.Registry, call func() (int, error)) (int, error) {
	if r != nil {
		return wrap.Wrap[int](ctx, r, build(), call)
	}
	return call()
}

func unguardedExplicitWrap(ctx context.Context, r *failpoint.Registry, call func() (int, error)) (int, error) {
	return wrap.Wrap[int](ctx, r, build(), call) // want `must be guarded by .r != nil.`
}

func guardedWrapMethodExpression(ctx context.Context, r *failpoint.Registry, call func() (int, error)) (int, error) {
	if r != nil {
		return failpoint.Wrapper.Wrap[int](wrap, ctx, r, build(), call)
	}
	return call()
}

func unguardedWrapMethodExpression(ctx context.Context, r *failpoint.Registry, call func() (int, error)) (int, error) {
	return failpoint.Wrapper.Wrap[int](wrap, ctx, r, build(), call) // want `must be guarded by .r != nil.`
}

func cheapDo(ctx context.Context, r *failpoint.Registry) error {
	return wrap.Do(ctx, r, nil, func() error { return nil })
}

func expensiveDo(ctx context.Context, r *failpoint.Registry, items []int) error {
	return wrap.Do(ctx, r, len(items), func() error { return nil }) // want `must be guarded`
}

func expensiveDoCall(ctx context.Context, r *failpoint.Registry) error {
	return wrap.Do(ctx, r, build(), func() error { return nil }) // want `must be guarded`
}

func guardedExpensiveDo(ctx context.Context, r *failpoint.Registry) error {
	if r != nil {
		return wrap.Do(ctx, r, build(), func() error { return nil })
	}
	return nil
}

func build() any { return nil }

func cheapDo2(ctx context.Context, r *failpoint.Registry, w failpoint.Wrapper2[string, int], s string, n int) error {
	return w.Do(ctx, r, s, n, func() error { return nil })
}

func expensiveDo2(ctx context.Context, r *failpoint.Registry, w failpoint.Wrapper2[string, int], n int) error {
	return w.Do(ctx, r, build().(string), n, func() error { return nil }) // want `must be guarded`
}
