// Package nursery runs goroutines whose assertions are safe for Go tests.
//
// Like the children of a nursery in structured concurrency, the goroutines belong
// to the test: none of them outlives it.
//
// Go and Context share state for the exact test handle passed to them.
// Subtests have independent state. Errorf fails the underlying test immediately
// and lets the goroutine continue. [Context] and [T.Context] return a shared
// context derived from the current test context. Call either again to pick up
// a new deadline or decorator. The first fatal failure of any goroutine cancels
// all nursery contexts for the test. A fatal failure stops only the failing
// goroutine. A panic is reported with its stack and cancels the contexts too.
//
// The goroutines are joined automatically. The first Go or Context registers a
// cleanup that waits for them for at most ten seconds, reports where each one that
// is still running was started, drops later errors from those goroutines, and
// removes the test's state. The nursery context is canceled by then, so goroutines
// that observe it can exit. Calling Go after the test is finished panics.
//
// The testing package runs cleanups in reverse registration order. The join runs
// before cleanups registered earlier than the first Go or Context and after those
// registered later, so register the teardown of whatever the goroutines use, such as
// stopping a server, before starting them. Parallelsuite does not depend on the
// order: it joins when the test method or subtest callback returns, before cleanup.
//
// For example, a test can run a check concurrently with its server:
//
//	server := startServer(t) // registers its own cleanup first
//	nursery.Go(t, func(t *nursery.T) {
//		require.NoError(t, checkService(t.Context(), server))
//	})
package nursery
