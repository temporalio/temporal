package suitecontexts

import ctx "context"

var _ = ctx.Background() // want "use s.Context\\(\\) instead of context.Background"

func (s *testSuite) TestContexts() {
	_ = s.T().Context()              // want "use s.Context\\(\\) instead of the test handle's Context"
	_ = s.TB().Context()             // want "use s.Context\\(\\) instead of the test handle's Context"
	_ = (&testSuite{}).T().Context() // want "use s.Context\\(\\) instead of the test handle's Context"
	_ = s.Context()
	_ = s.AssertionT()
	_ = ctx.Background()                          // want "use s.Context\\(\\) instead of context.Background"
	_ = ctx.TODO()                                // want "use s.Context\\(\\) instead of context.TODO"
	_, cancel := ctx.WithCancel(ctx.Background()) // want "use s.Context\\(\\) instead of context.Background"
	defer cancel()
	_ = ctx.WithoutCancel(s.Context())
	func() {
		_ = ctx.TODO() // want "use s.Context\\(\\) instead of context.TODO"
	}()
}

func helper() {
	_ = ctx.Background() // want "use s.Context\\(\\) instead of context.Background"
}
