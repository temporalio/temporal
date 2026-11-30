package await_test

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type awaitSuite struct {
	parallelsuite.Suite[*awaitSuite]
}

func TestAwait(t *testing.T) {
	parallelsuite.Run(t, &awaitSuite{})
}
