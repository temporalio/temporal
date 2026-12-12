package suitecontexts

import (
	"context"
	"testing"
)

func plain(t *testing.T) {
	_ = t.Context()
	_ = context.Background()
}
