//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination component_mock.go

package chasm

import (
	"context"
	"reflect"
	"strconv"

	commonpb "go.temporal.io/api/common/v1"
)

type Component interface {
	LifecycleState(Context) LifecycleState

	// we may not need this in the beginning
	mustEmbedUnimplementedComponent()
}

type TerminableComponent interface {
	Component

	// Terminate method is invoked by the chasm framework on an execution's root component when the execution
	// needs to be forcefully terminated.
	// Some examples include:
	// - Execution state becomes too large.
	// - Two running executions with the same businessID when namespace performs a force failover.
	Terminate(MutableContext, TerminateComponentRequest) (TerminateComponentResponse, error)
}

type TerminateComponentRequest struct {
	Identity  string
	Reason    string
	Details   *commonpb.Payloads
	RequestID string
}

type TerminateComponentResponse struct{}

// RootComponent is the interface that must be implemented by the top level component of a chasm execution.
// When the RootComponent's LifecycleState transitions to a closed state, the entire execution is considered closed,
// and will be cleaned up by the chasm framework after namespace's retention period. The BusinessID is also available for reuse.
//
// TODO: (not yet true) Visibility record will no longer be updated after RootComponent is closed.
type RootComponent interface {
	TerminableComponent

	// ContextMetadata returns execution metadata to propagate to the request context.
	// When the ContextMetadataInterceptor is configured with setTrailer=true (history, matching),
	// these keys are propagated via gRPC trailers. Keys defined in common/contextutil/metadata.go.
	ContextMetadata(Context) map[string]string
}

// DeleteOnCloseComponent can be implemented by a RootComponent to delete its execution in the update that closes it,
// instead of persisting the closed state and retaining it.
//
// The engine calls DeleteOnClose at the end of an UpdateComponent call that closes the execution. It only deletes
// executions that never queued a visibility task, in single-cluster namespaces that are active in this cluster.
// The deleted execution stays readable by run ID until it is evicted from the cache, so pollers waiting for the close
// see the closed state. Updates to it, and reads after it's evicted, return NotFound. If the delete fails, the closed
// execution is persisted and retained instead.
type DeleteOnCloseComponent interface {
	DeleteOnClose(Context) bool
}

// Embed UnimplementedComponent to get forward compatibility
type UnimplementedComponent struct{}

func (UnimplementedComponent) mustEmbedUnimplementedComponent() {}

var UnimplementedComponentT = reflect.TypeFor[UnimplementedComponent]()

// Shall it be named ComponentLifecycleState?
type LifecycleState int

const (
	// Lifecycle states that are considered OPEN
	//
	// LifecycleStateCreated LifecycleState = 1 << iota
	LifecycleStateRunning LifecycleState = 2 << iota
	LifecycleStatePaused

	// Lifecycle states that are considered CLOSED
	//
	LifecycleStateCompleted
	LifecycleStateFailed
	// LifecycleStateTerminated
	// LifecycleStateTimedout
	// LifecycleStateReset
)

func (s LifecycleState) IsClosed() bool {
	return s >= LifecycleStateCompleted
}

func (s LifecycleState) IsPaused() bool {
	return s == LifecycleStatePaused
}

func (s LifecycleState) String() string {
	switch s {
	case LifecycleStateRunning:
		return "Running"
	case LifecycleStatePaused:
		return "Paused"
	case LifecycleStateCompleted:
		return "Completed"
	case LifecycleStateFailed:
		return "Failed"
	default:
		return strconv.Itoa(int(s))
	}
}

// OperationIntent declares how a caller intends to access a component.
// Set it with NewContextWithOperationIntent.
type OperationIntent int

const (
	// OperationIntentProgress means the caller intends to modify the component.
	// Rejected for closed executions.
	OperationIntentProgress OperationIntent = 1 << iota

	// OperationIntentObserve means the caller only intends to read the component.
	// Allowed for closed executions.
	OperationIntentObserve

	// OperationIntentUnspecified is the zero value and is treated like observe.
	OperationIntentUnspecified = OperationIntent(0)
)

// The operation intent must come from the context
// as the handler may not pass the endpoint request as Input to,
// say, the chasm.UpdateComponent method.
// So similar to the chasm engine, handler needs to add the intent
// to the context.
type operationIntentCtxKeyType struct{}

var operationIntentCtxKey = operationIntentCtxKeyType{}

// NewContextWithOperationIntent returns a child context carrying the given OperationIntent.
// See OperationIntent for the access semantics.
func NewContextWithOperationIntent(
	ctx context.Context,
	intent OperationIntent,
) context.Context {
	return context.WithValue(ctx, operationIntentCtxKey, intent)
}

func operationIntentFromContext(
	ctx context.Context,
) OperationIntent {
	intent, ok := ctx.Value(operationIntentCtxKey).(OperationIntent)
	if !ok {
		return OperationIntentUnspecified
	}
	return intent
}
