package wrapperregistries

import (
	"go.temporal.io/testx/failpoint/failpointhttp"
	. "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

func wrapperInTestFile() {
	_ = failpointhttp.NewWrapper(FromCtx, nil) // want "FromCtx only works with keys"
	FromCtx := &Registry{}
	_ = failpointhttp.NewWrapper(FromCtx, nil)
}
