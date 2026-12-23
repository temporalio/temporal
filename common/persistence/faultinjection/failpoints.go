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

type storeFailpoints struct {
	registry *failpoint.Registry
	store    config.DataStoreName
}

// invoke fires the before key and, when that injects nothing, runs the store method and fires
// the after key. It reports whether the after hook replaced the result so the wrapper can clear
// its response.
func (f storeFailpoints) invoke(
	ctx context.Context,
	method string,
	request any,
	op func() error,
	response func() any,
) (replaced bool, err error) {
	// Building the scope costs, so skip it while the registry is empty.
	if f.registry == nil || !f.registry.Configured() {
		return false, op()
	}
	wrapper := failpointWrappers[f.store][method]
	before, after := wrapper.Before(), wrapper.After()
	hasBefore := before.HasCandidates(f.registry)
	if !hasBefore && !after.HasCandidates(f.registry) {
		return false, op()
	}
	var rs persistence.RequestScope
	if scoped, ok := request.(persistence.ScopedRequest); ok {
		rs = scoped.RequestScope()
	}
	scope := failpointscope.NamespaceScope(namespace.ID(rs.NamespaceID))
	if rs.ShardID != 0 {
		scope = append(scope, failpointscope.ShardID.Is(strconv.FormatInt(int64(rs.ShardID), 10)))
	}
	if hasBefore {
		if err := before.FailWith(ctx, f.registry, request, scope...); err != nil {
			return false, withRequestShardID(err, rs.ShardID)
		}
	}
	if !after.HasCandidates(f.registry) {
		return false, op()
	}
	callErr := op()
	result := failpoint.Result[any]{Request: request, Response: response(), Err: callErr}
	if err := after.FailWith(ctx, f.registry, result, scope...); err != nil {
		return true, withRequestShardID(err, rs.ShardID)
	}
	return false, callErr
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
