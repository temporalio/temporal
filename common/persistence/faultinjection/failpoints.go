package faultinjection

import (
	"context"
	"fmt"
	"strconv"

	"github.com/iancoleman/strcase"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
)

// FairTaskStore shares TaskStore's failpoint keys.
var failpointStoreMethods = map[config.DataStoreName][]string{
	config.ShardStoreName:         shardStoreMethods,
	config.TaskStoreName:          taskStoreMethods,
	config.MetadataStoreName:      metadataStoreMethods,
	config.ExecutionStoreName:     executionStoreMethods,
	config.QueueName:              queueMethods,
	config.QueueV2Name:            queueV2Methods,
	config.ClusterMDStoreName:     clusterMetadataStoreMethods,
	config.NexusEndpointStoreName: nexusEndpointStoreMethods,
}

var failpointWrappers = declareFailpointWrappers()

func declareFailpointWrappers() map[config.DataStoreName]map[string]failpoint.Wrapper {
	wrappers := make(map[config.DataStoreName]map[string]failpoint.Wrapper, len(failpointStoreMethods))
	for store, methods := range failpointStoreMethods {
		storeName := strcase.ToSnake(string(store))
		if store == config.QueueV2Name {
			storeName = "queue_v2"
		}
		wrappers[store] = make(map[string]failpoint.Wrapper, len(methods))
		for _, method := range methods {
			//nolint:failpointlint // runs once, from the package-level initializer of failpointWrappers
			wrappers[store][method] = failpoint.NewWrapper(
				fmt.Sprintf("persistence.%s.%s", storeName, strcase.ToSnake(method)),
				fmt.Sprintf("the %s method of the %s persistence store", method, store),
			)
		}
	}
	return wrappers
}

// FailpointWrapper returns the wrapper of a store method. Its before key fires before the method
// runs and its after key fires after the method returned. It panics if the store method has no
// fault injection wrapper.
// Methods with multiple arguments after the context pass a nil request. Global failpoints still apply.
// After callbacks receive a failpoint.Result[any]. Methods with multiple response values put them
// in a []any in return order.
func FailpointWrapper(store config.DataStoreName, method string) failpoint.Wrapper {
	wrapper, ok := failpointWrappers[store][method]
	if !ok {
		//nolint:forbidigo // an unknown store or method is a programming error
		panic(fmt.Sprintf("faultinjection: unknown persistence method %s.%s", store, method))
	}
	return wrapper
}

// failpointFaultInjector fires the before key of a store method and, when that injects nothing,
// leaves the after key to fire once the method returned. It is nil without a registry. Failpoints and the
// other injection of the config or of an injector are exclusive: a call panics if a failpoint or rule
// applies to its store method while otherInjection is true.
func failpointFaultInjector(registry *failpoint.Registry, otherInjection bool) faultInjector {
	if registry == nil {
		return nil
	}
	return func(ctx context.Context, target config.FaultInjectionTarget) *fault {
		// Building the scope costs, so skip it while the registry is empty.
		if !registry.Configured() {
			return nil
		}
		wrapper, ok := failpointWrappers[target.Store][target.Method]
		if !ok {
			return nil
		}
		before, after := wrapper.Before(), wrapper.After()
		hasBefore := before.HasCandidates(registry)
		if !hasBefore && !after.HasCandidates(registry) {
			return nil
		}
		if otherInjection {
			//nolint:forbidigo // using both injections is a programming error
			panic("faultinjection: failpoints and the faultInjection config or injector cannot inject faults together; use only one")
		}
		var rs persistence.RequestScope
		if request, ok := target.Request.(persistence.ScopedRequest); ok {
			rs = request.RequestScope()
		}
		scope := failpointscope.NamespaceScope(namespace.ID(rs.NamespaceID))
		if rs.ShardID != 0 {
			scope = append(scope, failpointscope.ShardID.Is(strconv.FormatInt(int64(rs.ShardID), 10)))
		}
		if hasBefore {
			if err := before.FailWith(ctx, registry, target.Request, scope...); err != nil {
				return &fault{err: withRequestShardID(err, rs.ShardID)}
			}
		}
		if !after.HasCandidates(registry) {
			return nil
		}
		return &fault{after: func(response any, callErr error) error {
			result := failpoint.Result[any]{Request: target.Request, Response: response, Err: callErr}
			return withRequestShardID(after.FailWith(ctx, registry, result, scope...), rs.ShardID)
		}}
	}
}

// scopedPointer is a pointer to a request type that declares its scope.
type scopedPointer[T any] interface {
	*T
	persistence.ScopedRequest
}

// scoped returns request as a ScopedRequest, or nil if request is a nil pointer, which has no scope.
// Taking the request type as a type parameter makes the compiler require that every request type
// that a store method takes declares its scope.
func scoped[T any, R scopedPointer[T]](request R) persistence.ScopedRequest {
	if request == nil {
		return nil
	}
	return request
}

// withRequestShardID gives an injected ShardOwnershipLost the shard of the request. The declared error
// stays the identity that rules return; the shard ID tells History which shard lost its owner.
func withRequestShardID(err error, shardID int32) error {
	if err != ErrRuleShardOwnershipLost {
		return err
	}
	return &persistence.ShardOwnershipLostError{ShardID: shardID, Msg: err.Error()}
}
