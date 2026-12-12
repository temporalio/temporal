package suitecontexts

import (
	"context"
	"testing"

	"example.com/adapter"
)

var _ = context.Background() // want "use s.Context\\(\\) instead of context.Background"

func TestSuite(t *testing.T) {
	adapter.Forward(t, &testSuite{})
}
