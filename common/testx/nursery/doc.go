// Package nursery runs goroutines whose assertions are safe for Go tests.
//
// Like the children of a nursery in structured concurrency, the goroutines belong
// to the test: none of them outlives it. State is kept per test handle, so
// subtests have their own.
//
// # Failures
//
// A failed assertion fails the test at once. A fatal one ends only that goroutine
// and cancels the contexts of all of them; a panic is reported with its stack.
//
// # Joining
//
// The first Go or Context registers a cleanup that joins the goroutines and
// reports any that are still running. Cleanups run in reverse order, so register
// the teardown of whatever the goroutines use, such as a server, before starting
// them. Parallelsuite joins earlier, when the test method or subtest callback
// returns.
//
// # Contexts
//
// [T.Context] is canceled before the join, so a goroutine that watches it exits.
// A goroutine that only has to run while the test does needs nothing more:
//
//	nursery.Go(t, func(t *nursery.T) {
//		for {
//			select {
//			case event := <-events:
//				require.NoError(t, event.Err) // fails the test, ends only this goroutine
//			case <-t.Context().Done():
//				return
//			}
//		}
//	})
//
// Parallelsuite cancels the callback context when the body returns. For work that
// has to outlive that cancellation, use [context.WithoutCancel] on the context.
//
// # Results
//
// To get a goroutine's result, wait for it in the test body: the join only cleans
// up what is still running. For example, a test can run a check concurrently with
// its server and wait for its result:
//
//	server := startServer(t) // registers its own cleanup first
//	result := make(chan error, 1)
//	nursery.Go(t, func(t *nursery.T) {
//		result <- checkService(t.Context(), server)
//	})
//	require.NoError(t, <-result)
package nursery
