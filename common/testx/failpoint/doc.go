// Package failpoint lets a test change what code does at a named point: take another branch, inject an
// error, delay a call, or hold it. Code under test asks a [*Registry] whether a failpoint is on there. In
// production the registry is nil and the question costs one nil check.
//
// # Add a failpoint to code
//
// Declare a key at package level next to the code that checks it, and check it behind a nil guard:
//
//	var SkipCache = failpoint.NewSwitch("billing.skipCache",
//		"Fires before Load reads the cache. Tests turn it on to force the uncached path.")
//
//	var BeforeLoad = failpoint.NewFaultKey("billing.beforeLoad",
//		"Fires before Load reads the cache. Tests use it to inject a load error.")
//
//	func (s *Service) Load(ctx context.Context) error {
//		if s.failpoints != nil && SkipCache.Trip(s.failpoints) {
//			return s.loadUncached(ctx)
//		}
//		if s.failpoints != nil {
//			if err := BeforeLoad.Fail(ctx, s.failpoints); err != nil {
//				return err
//			}
//		}
//		// ...
//	}
//
// A switch is on or off ([Switch.Trip]). A fault key returns an error, or delays or holds the call
// ([FaultKey.Fail]). The description is the key's documentation. Names and descriptions are required, and a
// name can be declared once. Declare a key [ExactOnly] if firing it at random is not legal behavior of the
// production code, such as a planted bug.
//
// To fail or skip a whole call, declare a [Wrapper] instead: [Wrapper.Do] and [Wrapper.Wrap] run the call
// between a before key, which can skip it, and an after key, which can replace its result.
//
// # Use it in a test
//
//	registry := failpoint.NewRegistry()
//	svc := NewService(registry)
//
//	failpointtest.Inject(t, registry, SkipCache).On()
//	failpointtest.Inject(t, registry, BeforeLoad).Return(errBoom)
//
// failpointtest.Inject removes the failpoint at the end of the test and fails the test if it never fired, so
// a wrong key can't make a test pass without testing anything. Pass failpointtest.MayNotFire to allow that.
//
// What a fault key can do:
//
//   - Failpoint.Return returns an error. Failpoint.Call and Failpoint.CallWith run a callback, which gets the
//     argument that the call site passed with [FaultKey.FailWith], or the request of a [Wrapper].
//   - Failpoint.Block holds executions until the test releases them. Failpoint.Pause delays each one.
//
// Disabling or reconfiguring a failpoint releases the executions it holds.
//
// # Narrow it to a scope
//
// A call site can report what it knows about an execution, such as the tenant. Declare the dimension where
// the concept lives, report it at the call site, and match it in the test:
//
//	var Tenant = failpoint.NewDimension("tenant")
//
//	SkipCache.Trip(s.failpoints, Tenant.Is(tenantID))
//
//	failpointtest.Inject(t, registry, SkipCache, failpointtest.Scoped(Tenant.Matches("acme"))).On()
//
// The registration with the most matching conditions applies, even if it is off, so a failpoint for one
// tenant overrides a general one. A layer that knows a dimension can set it once for everything below it with
// [WithScope].
//
// # Fire keys at random
//
// Rules fire keys at random from a seed, so a test or a cluster session can be repeated. A registry takes
// them with [Registry.SetRules], and needs no registered failpoint:
//
//		err := registry.SetRules(failpoint.RuleSet{Seed: 42, Rules: []failpoint.Rule{{
//			Key:                   "billing.*", // a declared key name, or a pattern
//			ActivationProbability: 0.5,         // the chance that a key is on, decided once per key
//			FireProbability:       0.1,         // the chance that an execution of an active key fires
//			Faults: []failpoint.Fault{
//				{Weight: 3, Errors: []error{ErrBusy}},
//				{Weight: 1, Delay: failpoint.Delay{Min: 50 * time.Millisecond, Max: 2 * time.Second}},
//			},
//		}}})
//
//	  - A fired execution picks one of the faults by weight. An error comes from a name declared with
//	    [DeclareError]. A fault with no error and no delay trips a switch.
//	  - The first rule that matches the key and the scope decides, so put the specific rule first. A pattern
//	    never fires an [ExactOnly] key. A failpoint that a test registers always wins over a rule.
//	  - The same seed fires the same executions.
//
// To load rules from a configuration file, decode them with [DecodeRules] and resolve them with
// [RuleSetSpec.Resolve]:
//
//	seed: 42
//	rules:
//	  - key: billing.beforeLoad
//	    activationProbability: 1
//	    fireProbability: 0.2
//	    scope: {tenant: acme}
//	    errors: {billing.busy: 3, billing.timeout: 1}
//	  - key: billing.afterLoad
//	    activationProbability: 0.5
//	    fireProbability: 0.1
//	    delay: {min: 50ms, max: 2s}
package failpoint
