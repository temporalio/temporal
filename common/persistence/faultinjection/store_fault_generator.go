package faultinjection

import (
	"context"

	"go.temporal.io/server/common/config"
)

type (
	// storeFaultInjector is an implementation of faultGenerator that will inject errors into the persistence layer
	// using runtime injectors or per-method configuration.
	storeFaultInjector struct {
		storeName config.DataStoreName
		injectors []faultInjector
	}

	faultInjector func(context.Context, config.FaultInjectionTarget) *fault
)

// newStoreFaultInjector returns a new instance of a data store fault injector that will inject errors
// into the persistence layer based on the provided configuration.
func newStoreFaultInjector(
	storeName config.DataStoreName,
	cfg *config.FaultInjectionDataStoreConfig,
	failpointInjector faultInjector,
	runtimeInjectors ...config.FaultInjector,
) (*storeFaultInjector, bool) {
	var injectors []faultInjector
	for _, injector := range runtimeInjectors {
		if injector != nil {
			injectors = append(injectors, runtimeFaultInjector(injector))
		}
	}
	if failpointInjector != nil {
		injectors = append(injectors, failpointInjector)
	}
	if len(cfg.Methods) > 0 {
		injectors = append(injectors, configuredFaultInjector(cfg))
	}
	if len(injectors) == 0 {
		return nil, false
	}
	return &storeFaultInjector{
		storeName: storeName,
		injectors: injectors,
	}, true
}

func runtimeFaultInjector(injector config.FaultInjector) faultInjector {
	return func(_ context.Context, target config.FaultInjectionTarget) *fault {
		err := injector(target)
		if err == nil {
			return nil
		}
		f := newFaultFromError(err, 1.0)
		return &f
	}
}

func configuredFaultInjector(cfg *config.FaultInjectionDataStoreConfig) faultInjector {
	methodFaultGenerators := make(map[string]*methodFaultGenerator, len(cfg.Methods))
	for methodName, methodConfig := range cfg.Methods {
		var faults []fault
		for errName, errRate := range methodConfig.Errors {
			faults = append(faults, newFault(errName, errRate, methodName))
		}
		methodFaultGenerators[methodName] = newMethodFaultGenerator(faults, methodConfig.Seed)
	}
	return func(_ context.Context, target config.FaultInjectionTarget) *fault {
		methodGenerator, ok := methodFaultGenerators[target.Method]
		if !ok {
			return nil
		}
		return methodGenerator.generate()
	}
}

// generate returns a fault from the first injector that chooses to inject one.
// When this method returns nil, the persistence layer uses the real implementation.
func (d *storeFaultInjector) generate(ctx context.Context, methodName string, request any) *fault {
	target := config.FaultInjectionTarget{
		Store:   d.storeName,
		Method:  methodName,
		Request: request,
	}
	// The first fault that fails the call decides. Keep the after-hook whenever the call will run.
	var afterCall *fault
	for _, injector := range d.injectors {
		f := injector(ctx, target)
		switch {
		case f == nil:
		case f.after == nil:
			if f.execOp && afterCall != nil {
				combined := *f
				combined.after = afterCall.after
				return &combined
			}
			return f
		case afterCall == nil:
			afterCall = f
		default:
		}
	}
	return afterCall
}
