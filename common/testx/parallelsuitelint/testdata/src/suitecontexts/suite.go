// Package suitecontexts exercises the context checks for parallelsuite tests.
package suitecontexts

import (
	"context"

	"go.temporal.io/testx/parallelsuite"
)

type testSuite struct {
	parallelsuite.Suite[*testSuite]
}

var _ = context.Background()
