package faultinjection

import (
	"fmt"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
)

// failpointStoreMethods are the methods that the wrappers of each store inject faults for, by the name of the
// store in config.FaultInjectionTarget. FairTaskStore shares the TaskStore name.
var failpointStoreMethods = map[config.DataStoreName][]string{
	config.ShardStoreName:         ShardStoreMethods,
	config.TaskStoreName:          TaskStoreMethods,
	config.MetadataStoreName:      MetadataStoreMethods,
	config.ExecutionStoreName:     ExecutionStoreMethods,
	config.QueueName:              QueueMethods,
	config.QueueV2Name:            QueueV2Methods,
	config.ClusterMDStoreName:     ClusterMetadataStoreMethods,
	config.NexusEndpointStoreName: NexusEndpointStoreMethods,
}

var failpointKeys = declareFailpointKeys()

func declareFailpointKeys() map[config.DataStoreName]map[string]failpoint.Key[error] {
	keys := make(map[config.DataStoreName]map[string]failpoint.Key[error], len(failpointStoreMethods))
	for store, methods := range failpointStoreMethods {
		keys[store] = make(map[string]failpoint.Key[error], len(methods))
		for _, method := range methods {
			keys[store][method] = failpoint.NewKey[error](
				fmt.Sprintf("persistence.%s.%s", store, method),
				fmt.Sprintf("Fails the persistence method %s.%s with the error a test returns, before the method runs.", store, method),
			)
		}
	}
	return keys
}

// FailpointKey returns the failpoint key of a wrapped persistence store method. It panics for a store or
// method that does not exist, so that a typo in a test fails at once.
func FailpointKey(store config.DataStoreName, method string) failpoint.Key[error] {
	key, ok := failpointKeys[store][method]
	if !ok {
		//nolint:forbidigo // an unknown store or method is a programming error
		panic(fmt.Sprintf("faultinjection: unknown persistence method %s.%s", store, method))
	}
	return key
}

// NewFailpointInjector returns a fault injector that executes the key of each wrapped store method, scoped
// to the namespace of the request, and fails the method with the error that a failpoint returns.
// It returns nil if registry is nil.
func NewFailpointInjector(registry *failpoint.Registry) config.FaultInjector {
	if registry == nil {
		return nil
	}
	return func(target config.FaultInjectionTarget) error {
		// Building the scope costs, so skip it while no failpoint or rule was ever set.
		if !registry.Configured() {
			return nil
		}
		key, ok := failpointKeys[target.Store][target.Method]
		if !ok {
			return nil
		}
		// Methods whose request is not a struct have none, so their scope is empty.
		var nsID, nsName string
		if ns, _ := target.Request.(persistence.RequestNamespace); ns != nil {
			nsID, nsName = ns.RequestNamespaceID(), ns.RequestNamespaceName()
		}
		scope := failpointscope.Scope(namespace.ID(nsID), namespace.Name(nsName))
		err, _ := key.ExecuteWith(registry, target.Request, scope...)
		return err
	}
}
