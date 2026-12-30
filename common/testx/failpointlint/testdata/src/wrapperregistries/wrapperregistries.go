package wrapperregistries

import (
	"context"

	fp "go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointgrpc"
	"go.temporal.io/testx/failpoint/failpointhttp"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

func core(ctx context.Context, w fp.Wrapper, w2 fp.Wrapper2[string, int], wrap func() (int, error), do func() error) {
	_, _ = w.Wrap(ctx,
		fp.FromCtx, // want "FromCtx only works with keys: a wrapper needs a concrete registry and would inject nothing"
		nil, wrap)
	_ = w.Do(ctx, testonlyfailpoint.FromCtx, nil, do)                   // want "FromCtx only works with keys"
	_, _ = w2.Wrap(ctx, (fp.FromCtx), "", 0, wrap)                      // want "FromCtx only works with keys"
	_ = w2.Do(ctx, testonlyfailpoint.FromCtx, "", 0, do)                // want "FromCtx only works with keys"
	_, _ = fp.Wrapper.Wrap[int](w, ctx, fp.FromCtx, nil, wrap)          // want "FromCtx only works with keys"
	_ = (*fp.Wrapper2[string, int]).Do(&w2, ctx, fp.FromCtx, "", 0, do) // want "FromCtx only works with keys"

	marker := fp.FromCtx
	_ = w.Do(ctx, marker, nil, do)
	_ = w.Do(ctx, nil, nil, do)
	registry := fp.NewRegistry()
	_ = w.Do(ctx, registry, nil, do)
	if fp.FromCtx != nil {
		_ = (fp.FaultKey{}).Fail(ctx, fp.FromCtx)
	}
}

func transports() {
	_ = failpointhttp.NewWrapper(testonlyfailpoint.FromCtx, nil) // want "FromCtx only works with keys"
	failpointgrpc.UnaryServerInterceptor(fp.FromCtx, nil)        // want "FromCtx only works with keys"
	failpointgrpc.StreamServerInterceptor(fp.FromCtx, nil)       // want "FromCtx only works with keys"
	failpointgrpc.AttachRegistryUnary(fp.FromCtx)

	_ = failpointhttp.NewWrapper(nil, nil)
	marker := testonlyfailpoint.FromCtx
	failpointgrpc.UnaryServerInterceptor(marker, nil)
	failpointgrpc.StreamServerInterceptor(fp.NewRegistry(), nil)

	failpointgrpc.UnaryServerInterceptor(fp.FromCtx, nil) //nolint:failpointlint // Exercise the pass-through.
	failpointgrpc.StreamServerInterceptor(
		fp.FromCtx, //nolint:failpointlint // Exercise the pass-through.
		nil,
	)
}
