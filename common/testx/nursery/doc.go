// Package nursery runs goroutines whose assertions are safe for Go tests.
//
// Like the children of a nursery in structured concurrency, the goroutines belong
// to the test: none of them outlives it. State is kept per test handle, so
// subtests have their own.
//
// A failed assertion fails the test at once. A fatal one ends only that goroutine
// and cancels the contexts of all of them; a panic is reported with its stack.
//
// The first Go or Context registers a cleanup that joins the goroutines. The join
// waits at most ten seconds and reports where each goroutine that is still running
// was started.
//
// [T.Context] is canceled before the join, so a goroutine that watches it exits.
// A goroutine that must not stop then derives [context.WithoutCancel] from it.
//
// Cleanups run in reverse order, so register the teardown of whatever the
// goroutines use, such as a server, before starting them. Parallelsuite joins
// earlier, when the test method or subtest callback returns, and cancels the
// callback context then.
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
//
// A goroutine that only has to run while the test does needs no wait. It stops
// when its context is canceled:
//
//	nursery.Go(t, func(t *nursery.T) {
//		for t.Context().Err() == nil {
//			poll(t.Context())
//		}
//	})
package nursery
