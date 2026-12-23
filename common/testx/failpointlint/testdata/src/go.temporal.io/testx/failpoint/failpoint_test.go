package failpoint

import (
	"context"
	"testing"
)

func TestDeclareWithinFailpoint(t *testing.T) {
	NewSwitch("failpoint.internal", "in-package test")
}

func wrapperInCorePackage(ctx context.Context, wrapper Wrapper, call func() error) {
	_ = wrapper.Do(ctx, FromCtx, nil, call) // want "FromCtx only works with keys: a wrapper needs a concrete registry and would inject nothing"
}
