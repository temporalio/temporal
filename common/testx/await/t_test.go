package await_test

import (
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
)

func (s *awaitSuite) TestT_CollectsAssertionFailures() {
	for _, tc := range []struct {
		name  string
		fail  func(*await.T)
		stops bool
	}{
		{
			name: "assert",
			fail: func(t *await.T) {
				assert.Equal(t, "expected", "actual") //nolint:forbidigo // intentionally testing that assert.* works with *await.T
			},
		},
		{
			name: "Errorf",
			fail: func(t *await.T) {
				t.Error("not ready")
			},
		},
		{
			name: "FailNow",
			fail: func(t *await.T) {
				t.FailNow()
			},
			stops: true,
		},
		{
			name: "Fatal",
			fail: func(t *await.T) {
				t.Fatal("not ready")
			},
			stops: true,
		},
		{
			name: "Fatalf",
			fail: func(t *await.T) {
				t.Fatalf("not ready: %d", 1)
			},
			stops: true,
		},
		{
			name: "require",
			fail: func(t *await.T) {
				require.Equal(t, "expected", "actual")
			},
			stops: true,
		},
	} {
		s.Run(tc.name, func(s *awaitSuite) {
			at := &await.T{}
			continuedAfterFailure := false
			run := func() {
				tc.fail(at)
				continuedAfterFailure = true
			}

			if tc.stops {
				s.Panics(run)
				s.False(continuedAfterFailure)
			} else {
				s.NotPanics(run)
				s.True(continuedAfterFailure)
			}
			s.True(at.Failed())
		})
	}
}
