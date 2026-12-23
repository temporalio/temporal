// Package failpoint lets tests inject errors, delays, pauses, or alternate branches at named points
// in production code.
//
// Production code checks a [*Registry] at each failpoint (nil in normal operation, so it adds no
// overhead). Tests create a registry, pass it to the code under test, and configure which failpoints
// should fire.
//
// Declare key, wrapper, and error names in lowercase, using dot-separated segments of letters,
// digits, and underscores. Follow the area.component.snake_case convention.
//
// # Registry selection
//
// Pass a registry directly to execute against it. Pass nil to disable failpoints.
//
// To select registries per call, attach them to the context with [WithRegistry] and pass [FromCtx]
// as the registry to [FaultKey.Fail], [FaultKey.Execute], [ValueKey.Execute], or [Switch.Trip].
// Execution checks configured registries in attachment order and stops at the first injected
// outcome or an error from an interrupted wait. A switch stops at the first registry where a
// failpoint applies or a rule matches, even when the switch stays off. With no attached registries,
// execution injects nothing.
//
// # Injecting an error
//
// Start by declaring a [FaultKey] at package level next to the code that uses it, then check it
// behind a nil guard:
//
//	var BeforeLoad = failpoint.NewFaultKey(
//		"billing.before_load",
//		"Fires before Load reads from storage.",
//	)
//
//	func (s *Service) Load(ctx context.Context, id string) (*Account, error) {
//		if s.failpoints != nil {
//			if err := BeforeLoad.Fail(ctx, s.failpoints); err != nil {
//				return nil, err
//			}
//		}
//		return s.store.Get(ctx, id)
//	}
//
// Key names must be unique and both name and description are required.
//
// In a test, create a [*Registry] and inject the fault with failpointtest.Inject:
//
//	registry := failpoint.NewRegistry()
//	svc := NewService(store, registry)
//
//	failpointtest.Inject(t, registry, BeforeLoad).Return(errBoom)
//
//	_, err := svc.Load(ctx, "acct-1") // returns errBoom
//
// failpointtest.Inject cleans up automatically when the test ends. It also fails the test if the
// failpoint never fired, catching typos or unreachable paths. Pass failpointtest.MayNotFire() when
// firing is optional.
//
// # Blocking, delaying, and dynamic callbacks
//
// Beyond returning a fixed error, a fault key can control timing or run custom logic.
//
// Use [Failpoint.Block] to hold an execution at a precise point, which is useful for testing races and
// in-flight state. A test waits until one is held, then lets it go on with [Gate.UnblockOne], or lets all of
// them go on with [Failpoint.Disable]:
//
//	fp := failpointtest.Inject(t, registry, BeforeLoad)
//	gate := fp.Block()
//
//	go svc.Load(ctx, "acct-1")
//	require.NoError(t, gate.WaitBlocked(ctx)) // Load is now paused at BeforeLoad
//
//	// Inspect in-flight state or trigger a concurrent operation here.
//
//	gate.UnblockOne(nil) // Load carries on
//
// Use [Failpoint.Pause] to inject a fixed delay on each execution:
//
//	failpointtest.Inject(t, registry, BeforeLoad).Pause(200 * time.Millisecond)
//
// Disabling or reconfiguring a failpoint releases any executions that a Block or a Pause holds.
//
// For conditional behavior, pass an argument from the call site with [FaultKey.FailWith] and handle
// it in the test with [Failpoint.CallWith] (or [Failpoint.Call] when no argument is needed):
//
//	// Production code:
//	if s.failpoints != nil {
//		if err := BeforeLoad.FailWith(ctx, s.failpoints, id); err != nil {
//			return nil, err
//		}
//	}
//
//	// Test: fail only requests for one account.
//	failpointtest.Inject(t, registry, BeforeLoad).CallWith(func(ctx context.Context, id string) error {
//		if id == "acct-1" {
//			return errBoom
//		}
//		return nil
//	})
//
// Fail returns nil both when no failpoint fired and when one injected a nil error, as Return(nil) and a
// callback that returns nil do. A call site that replaces its own work with whatever a failpoint injects must
// tell the two apart, and uses [FaultKey.Execute], which also reports whether anything was injected:
//
//	if err, injected := BeforeLoad.Execute(ctx, s.failpoints); injected {
//		return nil, err
//	}
//
// # Injecting a value
//
// When the code under test computes something other than an error, declare a [ValueKey] of its type with
// [NewValueKey]. The call site uses [ValueKey.Execute], which returns the injected value and whether
// one was injected, and a test injects it with [Failpoint.Return] or [Failpoint.Call], and holds the
// execution with any other action:
//
//	var OpenFile = failpoint.NewValueKey[OpenResult]("store.open", "The file that Store.Open returns.")
//
//	// Production code:
//	if injected, ok := OpenFile.Execute(ctx, s.failpoints); ok {
//		return injected.File, injected.Err
//	}
//
// A value key exists in the process only. Remote control and rules cannot name its type.
//
// # Taking an alternate branch
//
// When a test only needs to toggle a branch (such as bypassing a cache), declare a [Switch] instead
// of a fault key:
//
//	var SkipCache = failpoint.NewSwitch(
//		"billing.skip_cache",
//		"Fires before Load checks the cache, forcing an uncached read.",
//	)
//
//	func (s *Service) Load(ctx context.Context, id string) (*Account, error) {
//		if s.failpoints != nil && SkipCache.Trip(ctx, s.failpoints) {
//			return s.loadUncached(ctx, id)
//		}
//		// ...
//	}
//
// Turn the switch on in the test with On:
//
//	failpointtest.Inject(t, registry, SkipCache).On()
//
// If firing a key at random would violate production invariants (for example, a planted bug or a
// synchronization hook), declare it with [ExactOnly] so wildcard rules never fire it.
//
// # Wrapping a whole call
//
// To inject faults either before a call (skipping it) or after it (replacing its result), declare a
// [Wrapper] instead of two separate fault keys:
//
//	var StoreGet = failpoint.NewWrapper("billing.store_get", "store.Get")
//
//	func (s *Service) Load(ctx context.Context, id string) (*Account, error) {
//		return StoreGet.Wrap(ctx, s.failpoints, id, func() (*Account, error) {
//			return s.store.Get(ctx, id)
//		})
//	}
//
// In tests, target StoreGet.Before() to skip the call or StoreGet.After() to fail after it runs
// (callbacks on After receive a [Result] with the request, response, and error):
//
//	failpointtest.Inject(t, registry, StoreGet.After()).Return(errTimeout)
//
// Use [Wrapper.Do] for calls that return only an error, or [Wrapper2] when the call derives its
// scope from two typed arguments.
//
// # Scoping failpoints to specific executions
//
// In parallel tests or shared clusters, you often want a failpoint to affect only one tenant,
// workflow, or operation. Declare a [Dimension] where the concept lives, report it on the context
// with [WithScope] (or directly at the call site), and match it in the test:
//
//	var Tenant = failpoint.NewDimension("tenant")
//
//	// Set once for all failpoints below this layer:
//	ctx = failpoint.WithScope(ctx, Tenant.Is(tenantID))
//
//	// Or pass directly at the call site:
//	BeforeLoad.Fail(ctx, s.failpoints, Tenant.Is(tenantID))
//
// Match the dimension in the test with failpointtest.Scoped:
//
//	failpointtest.Inject(t, registry, BeforeLoad,
//		failpointtest.Scoped(Tenant.Matches("acme")),
//	).Return(errBoom)
//
// Combine multiple dimensions with [Matcher.And] or repeated failpointtest.Scoped options. The most
// specific unspent match decides, even if disabled. If none applies, the registry consults its rules.
//
// # Firing failpoints at random
//
// For chaos or soak testing, configure a [RuleSet] with [Registry.SetRules] to fire matching keys
// probabilistically from a seed:
//
//	err := registry.SetRules(failpoint.RuleSet{
//		Seed: 42,
//		Rules: []failpoint.Rule{{
//			Key:                   "billing.*",
//			ActivationProbability: 0.5, // chance each matching key is enabled
//			FireProbability:       0.1, // chance each execution of an active key fires
//			Faults: []failpoint.Fault{
//				{Weight: 3, Errors: []error{ErrBusy}},
//				{Weight: 1, Delay: failpoint.Delay{Min: 50 * time.Millisecond, Max: 2 * time.Second}},
//			},
//		}},
//	})
//
// A few rules of thumb:
//
//   - Replay requires the same seed, rules, and execution order for each rule and key across scopes.
//   - The first matching rule wins, so place specific rules before broad patterns.
//   - Wildcard patterns never fire [ExactOnly] keys.
//   - A fault with neither errors nor delay trips a [Switch].
//
// To load rules from YAML or JSON instead, register errors by name with [DeclareError]:
//
//	var ErrBusy = failpoint.DeclareError("billing.busy", errors.New("busy"))
//
// Write the rule config:
//
//	seed: 42
//	rules:
//	  - key: billing.before_load
//	    activationProbability: 1
//	    fireProbability: 0.2
//	    scope: {tenant: acme}
//	    errors: {billing.busy: 3, billing.timeout: 1}
//	  - key: billing.store_get.after
//	    activationProbability: 0.5
//	    fireProbability: 0.1
//	    delay: {min: 50ms, max: 2s}
//
// Then decode and resolve it into a [RuleSet]:
//
//	spec, err := failpoint.DecodeRules(rawConfig)
//	ruleSet, err := spec.Resolve(map[string]failpoint.Dimension{"tenant": Tenant}, fallbackSeed)
//	err = registry.SetRules(ruleSet)
package failpoint
