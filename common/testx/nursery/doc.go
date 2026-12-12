// Package nursery runs goroutines whose assertions are safe for Go tests.
//
// Like the children of a nursery in structured concurrency, the goroutines belong
// to the test: none of them outlives it.
//
// Go and Context share state for the exact test handle passed to them.
// Subtests have independent state. Errorf fails the underlying test immediately
// and lets the goroutine continue. [Context] and [T.Context] derive from the
// current test context. Call either again to pick up a new deadline or decorator.
// The first fatal failure of any goroutine cancels all nursery contexts for the
// test. A fatal failure stops only the failing goroutine. A panic is reported
// with its stack and cancels the contexts too.
//
// The goroutines are joined automatically. The first Go or Context registers a
// cleanup that waits for them for at most ten seconds, reports where each one that
// is still running was started, drops later errors from those goroutines, and
// removes the test's state. [T.Context] is canceled before the join, so goroutines
// that observe it can exit. Calling Go after the test is finished panics.
//
// The testing package runs cleanups in reverse registration order. The join runs
// before cleanups registered earlier than the first Go or Context and after those
// registered later, so register the teardown of whatever the goroutines use, such as
// stopping a server, before starting them. Parallelsuite does not depend on the
// order: it joins when the test method or subtest callback returns, before cleanup.
//
// Inside a Suite.Go callback, s.Context() is canceled when the test method or
// subtest callback returns, before the goroutines are joined. Goroutines that
// should stop with the test can use that context directly. The helpers s.Rcv,
// s.Snd, and s.Join keep waiting across the body return. Wait for a goroutine's
// result in the body with s.Join or s.Rcv. The automatic join cleans up
// goroutines still running when the body returns. Use [context.WithoutCancel]
// on the callback's context if the goroutine needs it to stay live during the join.
//
// For example, a test can run a check concurrently with its server and wait for
// its result in the body:
//
//	server := startServer(t) // registers its own cleanup first
//	result := make(chan error, 1)
//	nursery.Go(t, func(t *nursery.T) {
//		result <- checkService(t.Context(), server)
//	})
//	require.NoError(t, <-result)
package nursery
