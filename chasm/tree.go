package chasm

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"strconv"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/transitionhistory"
	"go.temporal.io/server/common/softassert"
	"go.temporal.io/server/service/history/tasks"
	"golang.org/x/exp/maps"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	protoMessageT = reflect.TypeFor[proto.Message]()
)

var (
	errAccessCheckFailed = serviceerror.NewNotFound("access check failed, CHASM tree is closed for writes")
	errComponentNotFound = serviceerror.NewNotFound("component not found")
	errDataNotFound      = serviceerror.NewNotFound("data not found")
	errTaskNotValid      = serviceerror.NewNotFound("task is no longer valid")
)

// valueState is an in-memory indicator of the dirtiness of a deserialized node value.
// The dirtiness has two parts:
//  1. If the data part of the value is in sync with the serializedNode field.
//  2. For component node, if the structure of the component is in sync with the children field.
//
// The enum value below is defined in increasing order of "dirtiness".
// - NeedDeserialize: Value is not even deserialized yet.
// - Synced: Value is deserialized and in sync with both serializedNode and children.
// - NeedSerialize: Value is deserialized, the child tree structure is synced, but the value is not in sync with serializedNode.
// - NeedSyncStructure: Value is deserialized, neither data nor tree structure is synced.
//
// For simplicity, for a dirty component node, the logic always sync structure (potentially multiple times within a transaction) first,
// and the serialize the data at the very end of a transaction. So there will never base a case where value is synced with seralizedNode,
// but not with children.
//
// To update this field, ALWAYS use setValueState() method.
//
// NOTE: This is a different concept from the IsDirty() method which is needed by MutableState implementation to determine
// if the state in memory matches the state in DB.
type valueState uint8

const (
	valueStateUndefined valueState = iota
	valueStateNeedDeserialize
	valueStateSynced
	valueStateNeedSerialize
	valueStateNeedSyncStructure
)

const (
	physicalTaskStatusNone int32 = iota
	physicalTaskStatusCreated
)

// autoPersistWakeupBuffer delays the auto persist wake-up past the deadline, so a busy execution's
// next speculative transition persists before the wake-up competes for the execution lock.
const autoPersistWakeupBuffer = 200 * time.Millisecond

type (
	// Node is the in-memory representation of a persisted CHASM node.
	//
	// Node and all its methods are NOT meant to be used by CHASM component authors.
	// They are exported for use by the CHASM engine and underlying MutableState implementation only.
	Node struct {
		*nodeBase

		parent   *Node
		children map[string]*Node // child name (path segment) -> child node
		nodeName string           // key of this node in parent's children map, empty string for root node.

		// Type of attributes controls the type of the node.
		serializedNode *persistencespb.ChasmNode // serialized component | data | collection with metadata
		// Deserialized component | data | map
		// Do NOT set this field directly, use setValue() method instead.
		value any
		// Do NOT set this field directly, use setValueState() method instead.
		valueState valueState

		// Cached encoded path for this node.
		// DO NOT read this field directly. Always use getEncodedPath() method to retrieve the encoded path.
		//
		// Empty string is a valid encoded path (for root node), so using *string here to differentiate.
		//
		// TODO: Consider using unique package here.
		// Encoded path for different runs of the same Component type are the same.
		encodedPath *string

		// When terminated is true, regardless of the Lifecycle state of the component,
		// the component will be considered as closed.
		//
		// NOTE: this is an in-memory only field and will be lost upon mutable state reload or replication.
		// The purpose of this field is only for the transaction that force terminates the execution to
		// update executionState & State in mutable state and generate retention timers, so it only needs to be
		// in-memory and on the active side.
		// If your logic needs to check if an execution is ever force terminated, check both this field (for the current
		// transaction) and also the executionState from backend (for previous transactions).
		//
		// We can consider extending the force terminate concept to sub-components as well, and make the field durable.
		terminated bool

		// deleteAfterClose suppresses the close visibility task when an execution is being
		// terminated as part of a delete operation. Like terminated, this is in-memory only
		// and only needed for the current transaction. Set via SetDeleteAfterClose.
		deleteAfterClose bool

		// ephemeral is true for nodes created from a field with the ComponentFieldEphemeral option, and for all of
		// their descendants. Ephemeral nodes are never persisted or replicated, so they are lost when the mutable state
		// is reloaded.
		ephemeral bool

		// subtreeIsDirty is true if this node, any ancestor, or any descendant was mutated
		// in the current transaction (valueState >= valueStateNeedSerialize), or if
		// ExecutePureTask ran on this node or any such relative.
		//
		// markSubtreeDirty propagates the flag both upward (to ancestors) and downward (to
		// all descendants) at mutation time, so CloseTransaction can skip task validation
		// for nodes whose entire lineage is clean with a single O(1) flag check.
		//
		// This is a per-node field (not in nodeBase) and is reset after each transaction.
		subtreeIsDirty bool

		// encodedNodeValue is the node's value as encoded by CloseTransactionIfClean, which CloseTransaction reuses
		// instead of encoding the value again. It is reset whenever the value state changes, and after each transaction.
		encodedNodeValue *commonpb.DataBlob

		// verifiedUnchanged is set by CloseTransactionIfClean in verify mode for a node whose value matches the
		// persisted value. CloseTransaction then doesn't write the node, just as skipping the transaction wouldn't. It is
		// reset whenever the value state changes, and after each transaction.
		verifiedUnchanged bool
	}

	// nodeBase is a set of dependencies and states shared by all nodes in a CHASM tree.
	nodeBase struct {
		registry       *Registry
		backend        NodeBackend
		pathEncoder    NodePathEncoder
		logger         log.Logger
		metricsHandler metrics.Handler

		// Node value -> node
		// Only component and data node values are tracked right now
		valueToNode map[any]*Node

		taskValueCache map[*commonpb.DataBlob]reflect.Value

		// Root component's search attributes and memo at the start of a transaction.
		// They will be updated upon CloseTransaction() if they are changed.
		currentSA   map[string]VisibilityValue
		currentMemo proto.Message

		transactionState
	}

	// transactionState holds the changes accumulated in a transaction. cleanupTransaction resets all of it, and
	// CloseTransactionIfClean skips the write only if none of it is pending. A new field must be handled by both
	// clearTransactionState and hasPendingWrites; TestTransactionState_EveryFieldCovered fails until it is.
	transactionState struct {
		// mutation field captures all user state changes (those will be replicated)
		mutation NodesMutation
		// systemMutation field captures all cell specific system changes (those will NOT be replicated)
		systemMutation NodesMutation

		newTasks           map[any][]taskWithAttributes // component value -> task & attributes
		immediatePureTasks map[any][]taskWithAttributes // similar to newTasks, but will be executed at the end of the transaction
		// Nodes whose logical task removals must be persisted at close.
		speculativeTaskRemovals map[*Node]bool

		// Pending framework metadata writes keyed by component value. Applied to
		// each component's ChasmComponentAttributes during CloseTransaction so
		// callers can stage writes before the component is registered as a node.
		pendingRequestLinks map[any]map[string][]*commonpb.Link
		pendingUserMetadata map[any]*sdkpb.UserMetadata

		needsPointerResolution bool

		preparedCloseTransaction *preparedCloseTransaction

		totalTimeSkippedUpdatedInPassive       bool
		needsTimeSkippingTaskRegenForWorkflows bool

		// speculativeTransitionPending is set when a speculative transition left changes in the tree that
		// aren't persisted. The next active CloseTransaction persists them.
		speculativeTransitionPending bool
		// speculativeTransitionFailoverVersion is the namespace failover version of the pending
		// speculative transition. It is only read while speculativeTransitionPending is set.
		speculativeTransitionFailoverVersion int64
		// autoPersistDeadline is when the pending speculative transition must be persisted, in the
		// execution's logical time. Zero when nothing is pending or the archetype has no
		// [SpeculativeOptions.AutoPersist].
		autoPersistDeadline time.Time
	}

	// MemoryWakeupResult is what [Node.RunMemoryWakeup] leaves for the caller to do.
	MemoryWakeupResult struct {
		Decision TransitionDecision
		// SideEffectTasks run outside the execution lock. When PersistNow is set, they stay in the tree for durable close.
		SideEffectTasks []SpeculativeTask
	}

	preparedCloseTransaction struct {
		immutableContext Context
		rootCreated      bool
		rootClosed       bool
	}

	taskWithAttributes struct {
		task       any
		attributes TaskAttributes
		// attempt counts in-memory runs of a speculative task that failed.
		attempt           int
		breakerRejections int
		// notBefore delays an in-memory retry of a speculative task.
		notBefore time.Time
	}

	// SpeculativeTask is a task taken from memory to run outside a persisted transition.
	SpeculativeTask struct {
		// BreakerRejections counts consecutive circuit breaker rejections for this task.
		BreakerRejections int
		node              *Node
		// path and archetypeID are read under the execution lock; handlers run without it.
		path        []string
		archetypeID ArchetypeID
		task        any
		// retryPayload keeps the first attempt's input separate from the handler's copy.
		retryPayload any
		taskGroup    string
		attributes   TaskAttributes
		attempt      int
		isPure       bool
	}

	// NodesMutation is a set of mutations for all nodes rooted at a given node n,
	// including the node n itself.
	NodesMutation struct {
		UpdatedNodes map[string]*persistencespb.ChasmNode // encoded node path -> chasm node
		DeletedNodes map[string]struct{}
	}

	// NodesSnapshot is a snapshot for all nodes rooted at a given node n,
	// including the node n itself.
	NodesSnapshot struct {
		Nodes map[string]*persistencespb.ChasmNode // encoded node path -> chasm node
	}

	// NodeBackend is a set of methods needed from MutableState.
	//
	// This is for breaking cycle dependency between
	// this package and service/history/workflow package
	// where MutableState is defined.
	NodeBackend interface {
		// TODO: Add methods needed from MutateState here.
		GetExecutionState() *persistencespb.WorkflowExecutionState
		GetExecutionInfo() *persistencespb.WorkflowExecutionInfo
		GetApproximatePersistedSize() int
		ChasmSkipPersistenceEnabled() bool
		// Returns the operator override of the logical task count that triggers the task count
		// metrics for the given fully qualified task type. Zero means not set, so the registered
		// threshold applies, and a negative value disables the metrics.
		ChasmLogicalTaskCountAlertThreshold(chasmTaskType string) int
		ChasmDLQScheduledPureTaskOnValidationEnabled() bool
		GetNamespaceEntry() *namespace.Namespace
		GetCurrentVersion() int64
		NextTransitionCount() int64
		CurrentVersionedTransition() *persistencespb.VersionedTransition
		GetWorkflowKey() definition.WorkflowKey
		AddTasks(...tasks.Task)
		// ScheduleChasmMemoryTimer schedules an in-memory timer for the execution at fireTime, in the
		// execution's logical time, unless a scheduled timer fires at or before it.
		ScheduleChasmMemoryTimer(fireTime time.Time) error
		// CancelChasmMemoryTimers cancels every scheduled in-memory timer of the execution.
		CancelChasmMemoryTimers()
		AddHistoryEvent(t enumspb.EventType, setAttributes func(*historypb.HistoryEvent)) *historypb.HistoryEvent
		GenerateEventLoadToken(event *historypb.HistoryEvent) ([]byte, error)
		LoadHistoryEvent(ctx context.Context, token []byte) (*historypb.HistoryEvent, error)
		HasAnyBufferedEvent(filter func(*historypb.HistoryEvent) bool) bool
		DeletePhysicalCHASMPureTasks(maxLogicalScheduledTime time.Time)
		UpdateWorkflowStateStatus(
			state enumsspb.WorkflowExecutionState,
			status enumspb.WorkflowExecutionStatus,
		) (bool, error)
		IsWorkflow() bool
		GetNexusCompletion(
			ctx context.Context,
			requestID string,
		) (nexusrpc.CompleteOperationOptions, error)
		GetNexusUpdateCompletion(
			ctx context.Context,
			updateID string,
			requestID string,
		) (nexusrpc.CompleteOperationOptions, error)
		EndpointRegistry() EndpointRegistry
		Now() time.Time
		SetTimeSkippingConfig(config *commonpb.TimeSkippingConfig)
		IsTimeSkippingFeatureEnabled(archetypeID ArchetypeID) bool
		TimeSkippingMaxAccumulatedDuration() time.Duration
		RecordTimeSkippingTransition(transition *TimeSkippingTransition)
	}

	// NodePathEncoder is an interface for encoding and decoding node paths.
	// Logic outside the chasm package should only work with encoded paths.
	NodePathEncoder interface {
		Encode(node *Node, path []string) (string, error)
		// TODO: Return a iterator on node name instead of []string,
		// so that we can get a node by encoded path without additional
		// allocation for the decoded path.
		Decode(encodedPath string) ([]string, error)
	}

	// NodePureTask is intended to be implemented and used within the CHASM
	// framework only.
	NodePureTask interface {
		ExecutePureTask(baseCtx context.Context, taskAttributes TaskAttributes, taskInstance any) (bool, error)
	}
)

// NewTreeFromDB creates a new in-memory CHASM tree from a collection of flattened persistence CHASM nodes.
// This method should only be used when loading an existing CHASM tree from database.
// If serializedNodes is empty, the tree will be considered as a legacy Workflow execution without any CHASM nodes.
func NewTreeFromDB(
	serializedNodes map[string]*persistencespb.ChasmNode, // This is coming from MS map[nodePath]ChasmNode.
	registry *Registry,
	backend NodeBackend,
	pathEncoder NodePathEncoder,
	logger log.Logger,
	metricsHandler metrics.Handler,
) (*Node, error) {
	if len(serializedNodes) == 0 {
		root := NewEmptyTree(registry, backend, pathEncoder, logger, metricsHandler)
		// NewEmptyTree initializes the serializedNode to an empty component node,
		root.serializedNode.Metadata.GetComponentAttributes().TypeId = WorkflowArchetypeID
		return root, nil
	}

	root := newTreeHelper(registry, backend, pathEncoder, logger, metricsHandler)
	for encodedPath, serializedNode := range serializedNodes {
		nodePath, err := pathEncoder.Decode(encodedPath)
		if err != nil {
			return nil, err
		}
		root.setSerializedNode(nodePath, encodedPath, serializedNode)
	}

	if err := newTreeInitSearchAttributesAndMemo(root, registry); err != nil {
		return nil, err
	}
	return root, nil
}

// NewEmptyTree creates a new empty in-memory CHASM tree.
func NewEmptyTree(
	registry *Registry,
	backend NodeBackend,
	pathEncoder NodePathEncoder,
	logger log.Logger,
	metricsHandler metrics.Handler,
) *Node {
	root := newTreeHelper(registry, backend, pathEncoder, logger, metricsHandler)

	// If serializedNodes is empty, it means that this new tree.
	// Initialize empty serializedNode.
	root.initSerializedNode(fieldTypeComponent)
	// Default to Workflow archetype as empty tree is created for workflow as well.
	root.serializedNode.Metadata.GetComponentAttributes().TypeId = WorkflowArchetypeID
	// Although both value and serializedNode.Data are nil, they are considered NOT synced
	// because value has no type and serializedNode does.
	// deserialize method should set value when called.
	root.setValueState(valueStateNeedDeserialize)
	return root
}

func newTreeHelper(
	registry *Registry,
	backend NodeBackend,
	pathEncoder NodePathEncoder,
	logger log.Logger,
	metricsHandler metrics.Handler,
) *Node {
	base := &nodeBase{
		registry:       registry,
		backend:        backend,
		pathEncoder:    pathEncoder,
		logger:         logger,
		metricsHandler: metricsHandler,

		valueToNode:      make(map[any]*Node),
		taskValueCache:   make(map[*commonpb.DataBlob]reflect.Value),
		transactionState: newTransactionState(),
	}

	return newNode(base, nil, "")
}

func newTreeInitSearchAttributesAndMemo(
	root *Node,
	registry *Registry,
) error {
	immutableContext := NewContext(context.Background(), root)
	rootComponent, err := root.Component(immutableContext, ComponentRef{})
	if err != nil {
		return err
	}

	// Theoritically we should check if the root node has a Visibility component or not.
	// But that doesn't really matter. Even if it doesn't have one, currentSearchAttributes
	// and currentMemo will just never be used.

	if saProvider, ok := rootComponent.(VisibilitySearchAttributesProvider); ok {
		saSlice := saProvider.SearchAttributes(immutableContext)
		root.currentSA = searchAttributeKeyValuesToMap(saSlice)
	}
	if memoProvider, ok := rootComponent.(VisibilityMemoProvider); ok {
		root.currentMemo = proto.Clone(memoProvider.Memo(immutableContext))
	}

	return nil
}

func searchAttributeKeyValuesToMap(saSlice []SearchAttributeKeyValue) map[string]VisibilityValue {
	result := make(map[string]VisibilityValue, len(saSlice))
	for _, sa := range saSlice {
		result[sa.Field] = sa.Value
	}
	return result
}

func (n *Node) SetRootComponent(
	rootComponent RootComponent,
) error {
	root := n.root()
	root.setValue(rootComponent)
	root.setValueState(valueStateNeedSyncStructure)
	if componentID, ok := n.registry.ComponentIDFor(rootComponent); ok {
		root.serializedNode.GetMetadata().GetComponentAttributes().TypeId = componentID
	}
	if err := root.syncSubComponents(); err != nil {
		return err
	}
	root.setValueState(valueStateNeedSyncStructure)
	return nil
}

// setValue sets the value field of the node.
// If the node is a component or data node, the index from node value to node (valueToNode)
// is also updated.
func (n *Node) setValue(value any) {
	if !n.isComponent() && !n.isData() {
		n.value = value
		return
	}

	if n.value != nil {
		delete(n.valueToNode, n.value)
	}

	n.value = value

	if value != nil {
		n.valueToNode[value] = n
	}
}

func (n *Node) setValueState(state valueState) {
	n.valueState = state
	n.encodedNodeValue = nil
	n.verifiedUnchanged = false
	if state >= valueStateNeedSerialize {
		n.markSubtreeDirty()
	}
}

// markSubtreeDirty sets subtreeIsDirty on this node and propagates upward to all ancestors.
// This ensures that ancestor nodes know their subtree contains a dirty node, which is used
// during CloseTransaction to skip task validation for completely unrelated subtrees.
// markSubtreeDirty marks this node and its entire lineage (ancestors and descendants)
// as dirty so that CloseTransaction knows to validate their tasks.
func (n *Node) markSubtreeDirty() {
	// Propagate upward to ancestors.
	for cur := n; cur != nil && !cur.subtreeIsDirty; cur = cur.parent {
		cur.subtreeIsDirty = true
	}
	// Propagate downward to descendants.
	for _, desc := range n.andAllChildren() {
		desc.subtreeIsDirty = true
	}
}

// clearAncestorNodeValues invalidates hydrated component ancestors after tree-structure changes.
// Replication must always call this for child-only mutations because the source may omit an
// unchanged parent component when its skip-persistence optimization is enabled.
func (n *Node) clearAncestorNodeValues(parent *Node) {
	for node := parent; node != nil; node = node.parent {
		if node.serializedNode == nil || !node.isComponent() || node.value == nil {
			continue
		}

		node.setValue(nil)
		node.setValueState(valueStateNeedDeserialize)
	}
}

// Component retrieves a component from the tree rooted at node n
// using the provided component reference
// It also performs access rule, and task validation checks
// (for task processing requests) before returning the component.
func (n *Node) Component(
	chasmContext Context,
	ref ComponentRef,
) (Component, error) {
	// Archetype is already validated before this method is called.
	// (when the mutable state is loaded, in chasm engine implementation)

	node, ok := n.findNode(ref.componentPath)
	if !ok {
		return nil, errComponentNotFound
	}

	if ref.inMemoryNode != nil && ref.inMemoryNode != node {
		return nil, errComponentNotFound
	}

	// The root is identified by the execution key and archetype alone; see refComponentInitialVT.
	if !isRootPath(ref.componentPath) && ref.componentInitialVT != nil && transitionhistory.Compare(
		ref.componentInitialVT,
		node.serializedNode.Metadata.InitialVersionedTransition,
	) != 0 {
		return nil, errComponentNotFound
	}

	validationContext := NewContext(chasmContext.goContext(), node)
	if err := node.prepareComponentValue(validationContext); err != nil {
		return nil, err
	}

	componentValue, ok := node.value.(Component)
	if !ok {
		return nil, softassert.UnexpectedInternalErr(
			n.logger,
			"component value is not of type Component",
			fmt.Errorf("%s", reflect.TypeOf(node.value).String()))
	}

	if err := node.validateAccess(validationContext, false); err != nil {
		return nil, err
	}

	if ref.validationFn != nil {
		if err := ref.validationFn(node.root().backend, validationContext, componentValue, node.registry); err != nil {
			return nil, err
		}
	}

	// prepare component value again using incoming context to mark node as dirty if needed.
	if err := node.prepareComponentValue(chasmContext); err != nil {
		return nil, err
	}
	return componentValue, nil
}

// validateAccess performs the access rule check on a node.
//
// When the context's intent is OperationIntentProgress, This check validates that
// all of a node's ancestors are still in a running state, and can accept writes. In
// the case of a newly created node, a detached node, or an OperationIntentObserve
// intent, the check is skipped.
//
// When checkPaused is true (used during task validation), the check is extended to
// also treat a paused lifecycle state as a blocking condition - for both ancestors
// and the node itself. This collapses the paused-subtree traversal into the same
// single pass, avoiding a second tree walk.
// Note: engine mutations on paused components are still accepted (checkPaused=false),
// per the current requirement.
func (n *Node) validateAccess(ctx Context, checkPaused bool) error {
	intent := operationIntentFromContext(ctx.goContext())
	if intent != OperationIntentProgress {
		// Read-only operations are always allowed.
		return nil
	}

	// Detached nodes skip ancestor validation entirely.
	if n.isDetached() {
		return nil
	}

	if n.parent != nil {
		if err := n.parent.validateAccessHelper(ctx, checkPaused); err != nil {
			return err
		}
	}

	// validateAccessHelper traverses ancestors but never checks n itself.
	// For task validation we must also check whether n is paused.
	if checkPaused && n.isComponent() {
		if err := n.prepareComponentValue(ctx); err != nil {
			return err
		}
		componentValue, _ := n.value.(Component) //nolint:revive // unchecked-type-assertion
		if componentValue.LifecycleState(ctx).IsPaused() {
			return errAccessCheckFailed
		}
	}

	return nil
}

// validateAccessHelper is a helper method that validates both the current
// node's lifecycle state AND its ancestors recursively.
// Do not call this method directly, call validateAccess instead.
func (n *Node) validateAccessHelper(ctx Context, checkPaused bool) error {
	// Check ancestors first (if not detached).
	if !n.isDetached() && n.parent != nil {
		if err := n.parent.validateAccessHelper(ctx, checkPaused); err != nil {
			return err
		}
	}

	// Only Component nodes need to be validated.
	if !n.isComponent() {
		return nil
	}

	// Hydrate the component so we can access its LifecycleState.
	if err := n.prepareComponentValue(ctx); err != nil {
		return err
	}
	componentValue, _ := n.value.(Component) //nolint:revive // unchecked-type-assertion

	lifecycleState := componentValue.LifecycleState(ctx)
	if lifecycleState.IsClosed() {
		return errAccessCheckFailed
	}

	if checkPaused && lifecycleState.IsPaused() {
		return errAccessCheckFailed
	}

	if n.terminated {
		// Terminated nodes can never be written to.
		// This handles the case where root is terminated in the current transaction.
		return errAccessCheckFailed
	}

	// terminated field check above is in memory only, so handle the case where root is terminated (closed)
	// in a previous transaction and we have a mutable state reload which clears the field.
	if n.parent == nil && n.backend.GetExecutionState().State == enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED {
		return errAccessCheckFailed
	}

	return nil
}

func (n *Node) prepareComponentValue(
	chasmContext Context,
) error {
	if n.valueState == valueStateNeedDeserialize {
		metadata := n.serializedNode.Metadata
		componentAttr := metadata.GetComponentAttributes()
		if componentAttr == nil {
			return softassert.UnexpectedInternalErr(
				n.logger,
				"expect chasm node to have ComponentAttributes",
				fmt.Errorf("actual attributes: %v", metadata.Attributes))
		}

		registrableComponent, ok := n.registry.ComponentByID(componentAttr.GetTypeId())
		if !ok {
			return softassert.UnexpectedInternalErr(
				n.logger,
				"unknown component type ID",
				fmt.Errorf("%d", componentAttr.GetTypeId()))
		}

		if err := n.deserialize(registrableComponent.goType); err != nil {
			return fmt.Errorf("failed to deserialize component: %w", err)
		}
	}

	// For now, we assume if a node is accessed with a MutableContext,
	// its value will be mutated and no longer in sync with the serializedNode.
	_, componentCanBeMutated := chasmContext.(MutableContext)
	if componentCanBeMutated {
		n.setValueState(valueStateNeedSyncStructure)
	}

	return nil
}

func (n *Node) prepareDataValue(
	chasmContext Context,
	valueT reflect.Type,
) error {
	metadata := n.serializedNode.Metadata
	dataAttr := metadata.GetDataAttributes()
	if dataAttr == nil {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"expect chasm node to have DataAttributes",
			fmt.Errorf("actual attributes: %v", metadata.Attributes))
	}

	if n.valueState == valueStateNeedDeserialize {
		if err := n.deserialize(valueT); err != nil {
			return fmt.Errorf("failed to deserialize data: %w", err)
		}
	}

	// For now, we assume if a node is accessed with a MutableContext,
	// its value will be mutated and no longer in sync with the serializedNode.
	_, componentCanBeMutated := chasmContext.(MutableContext)
	if componentCanBeMutated {
		n.setValueState(valueStateNeedSerialize)
	}

	return nil
}

func (n *Node) preparePointerValue() error {
	metadata := n.serializedNode.Metadata
	pointerAttr := metadata.GetPointerAttributes()
	if pointerAttr == nil {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"expect chasm node to have PointerAttributes",
			fmt.Errorf("actual attributes: %v", metadata.Attributes))
	}

	if n.valueState == valueStateNeedDeserialize {
		if err := n.deserialize(nil); err != nil {
			return fmt.Errorf("failed to deserialize data: %w", err)
		}
	}

	return nil
}

func (n *Node) isComponent() bool {
	return n.serializedNode.GetMetadata().GetComponentAttributes() != nil
}

func (n *Node) isData() bool {
	return n.serializedNode.GetMetadata().GetDataAttributes() != nil
}

func (n *Node) isMap() bool {
	return n.serializedNode.GetMetadata().GetCollectionAttributes() != nil
}

func (n *Node) isDetached() bool {
	componentAttr := n.serializedNode.GetMetadata().GetComponentAttributes()
	if componentAttr == nil {
		return false
	}
	componentTypeID := componentAttr.GetTypeId()
	if componentTypeID == CallbackComponentID ||
		componentTypeID == visibilityComponentTypeID {
		// For backward compatibility purpose, we need to special handle callback and visibility components,
		// which are implemented before detached component is properly supported by the framework.
		return true
	}
	return componentAttr.GetDetached()
}

// shouldPersist reports whether the node is persisted and replicated. Ephemeral nodes never are. A map that was never
// persisted is only persisted once it holds a durable item, so that adding an ephemeral item to an empty map doesn't
// persist the map.
func (n *Node) shouldPersist() bool {
	if n.ephemeral {
		return false
	}
	if !n.isMap() || len(n.children) == 0 || n.serializedNode.GetMetadata().GetLastUpdateVersionedTransition() != nil {
		return true
	}
	for _, child := range n.children {
		if !child.ephemeral {
			return true
		}
	}
	return false
}

func (n *Node) fieldType() fieldType {
	if n.serializedNode.GetMetadata().GetComponentAttributes() != nil {
		return fieldTypeComponent
	}

	if n.serializedNode.GetMetadata().GetDataAttributes() != nil {
		return fieldTypeData
	}

	if n.serializedNode.GetMetadata().GetPointerAttributes() != nil {
		return fieldTypePointer
	}

	if n.serializedNode.GetMetadata().GetCollectionAttributes() != nil {
		softassert.Fail(
			n.logger,
			"fieldType can't be called on Collection node because Collection is not a Field")
	}

	return fieldTypeUnspecified
}

func (n *Node) valueFields() iter.Seq[fieldInfo] {
	return fieldsOf(reflect.ValueOf(n.value))
}

func assertStructPointer(t reflect.Type) error {
	if t == nil {
		return nil
	}

	if t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Struct {
		return serviceerror.NewInternalf("only pointer to struct is supported for tree node value: got %s", t.String())
	}
	return nil
}

func (n *Node) initSerializedNode(ft fieldType) {
	switch ft {
	case fieldTypeData:
		n.serializedNode = &persistencespb.ChasmNode{
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{
					TransitionCount:          n.backend.NextTransitionCount(),
					NamespaceFailoverVersion: n.backend.GetCurrentVersion(),
				},
				Attributes: &persistencespb.ChasmNodeMetadata_DataAttributes{
					DataAttributes: &persistencespb.ChasmDataAttributes{},
				},
			},
		}
	case fieldTypeComponent:
		n.serializedNode = &persistencespb.ChasmNode{
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{
					TransitionCount:          n.backend.NextTransitionCount(),
					NamespaceFailoverVersion: n.backend.GetCurrentVersion(),
				},
				Attributes: &persistencespb.ChasmNodeMetadata_ComponentAttributes{
					ComponentAttributes: &persistencespb.ChasmComponentAttributes{},
				},
			},
		}
	case fieldTypePointer, fieldTypeDeferredPointer:
		// A deferred pointer will be resolved to a regular pointer before persistence.
		n.serializedNode = &persistencespb.ChasmNode{
			Metadata: &persistencespb.ChasmNodeMetadata{
				InitialVersionedTransition: &persistencespb.VersionedTransition{
					TransitionCount:          n.backend.NextTransitionCount(),
					NamespaceFailoverVersion: n.backend.GetCurrentVersion(),
				},
				Attributes: &persistencespb.ChasmNodeMetadata_PointerAttributes{
					PointerAttributes: &persistencespb.ChasmPointerAttributes{},
				},
			},
		}
	case fieldTypeUnspecified:
		softassert.Fail(n.logger,
			"initSerializedNode can't be called with unspecified field type")
	}
}

func (n *Node) initSerializedCollectionNode() {
	n.serializedNode = &persistencespb.ChasmNode{
		Metadata: &persistencespb.ChasmNodeMetadata{
			InitialVersionedTransition: &persistencespb.VersionedTransition{
				TransitionCount:          n.backend.NextTransitionCount(),
				NamespaceFailoverVersion: n.backend.GetCurrentVersion(),
			},
			Attributes: &persistencespb.ChasmNodeMetadata_CollectionAttributes{
				CollectionAttributes: &persistencespb.ChasmCollectionAttributes{},
			},
		},
	}
}

func (n *Node) setSerializedNode(
	nodePath []string,
	encodedPath string,
	serializedNode *persistencespb.ChasmNode,
) *Node {
	if len(nodePath) == 0 {
		n.serializedNode = serializedNode
		n.setValueState(valueStateNeedDeserialize)
		n.encodedPath = &encodedPath
		return n
	}

	childName := nodePath[0]
	childNode, ok := n.children[childName]
	if !ok {
		childNode = newNode(n.nodeBase, n, childName)
		n.children[childName] = childNode
	}
	return childNode.setSerializedNode(nodePath[1:], encodedPath, serializedNode)
}

// hasNewTransactionSideEffects returns true when the transaction has observable
// effects that must be persisted regardless of whether data bytes changed:
// new tasks scheduled on this node, or lifecycle termination.
func (n *Node) hasNewTransactionSideEffects() bool {
	return len(n.newTasks[n.value]) > 0 || n.terminated
}

// serialize sets or updates serializedValue field of the node n with serialized value.
// It sets node's valueState to valueStateSynced and updates LastUpdateVersionedTransition.
func (n *Node) serialize() error {
	switch n.serializedNode.GetMetadata().GetAttributes().(type) {
	case *persistencespb.ChasmNodeMetadata_ComponentAttributes:
		return n.serializeComponentNode()
	case *persistencespb.ChasmNodeMetadata_DataAttributes:
		return n.serializeDataNode()
	case *persistencespb.ChasmNodeMetadata_CollectionAttributes:
		return n.serializeCollectionNode()
	case *persistencespb.ChasmNodeMetadata_PointerAttributes:
		return n.serializePointerNode()
	default:
		return softassert.UnexpectedInternalErr(n.logger, "unknown node type", nil)
	}
}

// serializeComponentNode serializes the component node.
// If this method is updated to modify serialized fields beyond Data and
// LastUpdateVersionedTransition, the skip-if-clean revert logic in
// closeTransactionSerializeNodes must be updated accordingly.
func (n *Node) serializeComponentNode() error {
	for field := range n.valueFields() {
		if field.err != nil {
			return field.err
		}

		if field.kind != fieldKindData {
			continue
		}

		var blob *commonpb.DataBlob
		if !field.val.IsNil() {
			var err error
			if blob, err = n.encodeValue(field.val.Interface().(proto.Message)); err != nil {
				return err
			}
		}

		n.serializedNode.Data = blob

		if n.serializedNode.GetMetadata().GetLastUpdateVersionedTransition() == nil {
			rc, ok := n.registry.componentFor(n.value)
			if !ok {
				return softassert.UnexpectedInternalErr(
					n.logger,
					"component type is not registered",
					fmt.Errorf("%s", reflect.TypeOf(n.value).String()))
			}
			// TypeId mismatch on a brand new node indicates node reassignment.
			existingTypeID := n.serializedNode.GetMetadata().GetComponentAttributes().GetTypeId()
			if existingTypeID != 0 && existingTypeID != rc.componentID {
				return softassert.UnexpectedInternalErr(
					n.logger,
					"component node TypeId changed on first serialization",
					fmt.Errorf("existing: %d, new: %d", existingTypeID, rc.componentID),
				)
			}
			n.serializedNode.GetMetadata().GetComponentAttributes().TypeId = rc.componentID
		}

		n.updateLastUpdateVersionedTransition()
		n.setValueState(valueStateSynced)

		// continue to iterate over fields to validate that there is only one proto field in the component.
	}
	return nil
}

// syncSubComponents syncs the entire tree recursively (starting from the root node n) from the underlining component value:
//   - Create:
//     -- if child node is nil but subcomponent is not empty or key present in the collection,
//     a new node with subcomponent/collection_item value is created.
//   - Delete:
//     -- if subcomponent is empty, the corresponding child is removed from the tree,
//     -- if subcomponent is no longer in a component, the corresponding child is removed from the tree,
//     -- if collection item is not in the collection, the corresponding child is removed from the tree,
//     -- when a child is removed, all its children are removed too.
//
// All removed paths are added to mutation.DeletedNodes (which is shared between all nodes in the tree).
//
// True is returned when CHASM must perform deferred pointer resolution.
//
// nolint:revive,cognitive-complexity
func (n *Node) syncSubComponents() error {
	if n.valueState < valueStateNeedSyncStructure {
		for _, childNode := range n.children {
			err := childNode.syncSubComponents()
			if err != nil {
				return err
			}
		}
		return nil
	}

	childrenToKeep := make(map[string]struct{})
	for field := range n.valueFields() {
		if field.err != nil {
			return field.err
		}

		switch field.kind {
		case fieldKindUnspecified:
			softassert.Fail(n.logger,
				"field.kind can be unspecified only if err is not nil, and there is a check for it above")
		case fieldKindData:
			// Nothing to sync.
		case fieldKindSubField:
			keepChild, updatedFieldV, err := n.syncSubField(field.val, field.name)
			if err != nil {
				return err
			}
			if updatedFieldV.IsValid() {
				field.val.Set(updatedFieldV)
			}
			if keepChild {
				childrenToKeep[field.name] = struct{}{}
			}
		case fieldKindParentPtr:
			internalField := field.val.FieldByName(parentPtrInternalFieldName)
			internal, ok := internalField.Interface().(parentPtrInternal)
			if !ok {
				return softassert.UnexpectedInternalErr(
					n.logger,
					"CHASM parent pointer's internal field is not of parentPtrInternal type",
					fmt.Errorf("node %s, actual type: %T", n.nodeName, internalField.Interface()))
			}
			if internal.currentNode == nil || internal.currentNode != n {
				internal.currentNode = n
				internalField.Set(reflect.ValueOf(internal))
			}
		case fieldKindSubMap:
			// Validate map type before doing anything with it.
			if !field.val.IsNil() && field.val.Kind() != reflect.Map {
				return softassert.UnexpectedInternalErr(
					n.logger,
					"CHASM map must be of map type",
					fmt.Errorf("node %s", n.nodeName))
			}

			if field.val.IsNil() || len(field.val.MapKeys()) == 0 {
				// nil or empty map: skip without creating a collection node.
				// Any existing collection node will be removed by deleteChildren below.
				continue
			}

			collectionNode := n.children[field.name]
			if collectionNode == nil {
				collectionNode = newNode(n.nodeBase, n, field.name)
				collectionNode.ephemeral = n.ephemeral
				collectionNode.initSerializedCollectionNode()
				collectionNode.setValueState(valueStateNeedSyncStructure)
				n.children[field.name] = collectionNode
			}

			mapValT := field.typ.Elem()
			if mapValT.Kind() != reflect.Struct || genericTypePrefix(mapValT) != chasmFieldTypePrefix {
				return softassert.UnexpectedInternalErr(
					n.logger,
					"CHASM map value must be of Field[T] type",
					fmt.Errorf("node %s got %s", n.nodeName, mapValT))
			}

			collectionItemsToKeep := make(map[string]struct{})
			for _, mapKeyV := range field.val.MapKeys() {
				mapItemV := field.val.MapIndex(mapKeyV)
				collectionKey, err := n.mapKeyToString(mapKeyV)
				if err != nil {
					return err
				}
				keepItem, updatedMapItemV, err := collectionNode.syncSubField(mapItemV, collectionKey)
				if err != nil {
					return err
				}
				if updatedMapItemV.IsValid() {
					// The only way to update item in the map is to set it back.
					field.val.SetMapIndex(mapKeyV, updatedMapItemV)
				}
				if keepItem {
					collectionItemsToKeep[collectionKey] = struct{}{}
				}
			}
			if err := collectionNode.deleteChildren(collectionItemsToKeep); err != nil {
				return err
			}
			if collectionNode.serializedNode.GetMetadata().GetLastUpdateVersionedTransition() == nil {
				// The collection was never persisted, either because it's new or because it only held ephemeral items
				// so far. Serialize it in case it now holds an item that must be persisted.
				collectionNode.setValueState(valueStateNeedSerialize)
			} else {
				collectionNode.setValueState(min(valueStateNeedSerialize, collectionNode.valueState))
			}
			childrenToKeep[field.name] = struct{}{}
		}
	}

	// Framework-owned children of the root are not backed by a component field, keep them explicitly.
	if n.parent == nil {
		for _, name := range reservedRootChildren {
			childrenToKeep[name] = struct{}{}
		}
	}

	err := n.deleteChildren(childrenToKeep)
	n.setValueState(valueStateNeedSerialize)

	return err
}

func (n *Node) mapKeyToString(keyV reflect.Value) (string, error) {
	switch keyV.Kind() {
	case reflect.String:
		return keyV.String(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(keyV.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(keyV.Uint(), 10), nil
	case reflect.Bool:
		return strconv.FormatBool(keyV.Bool()), nil
	default:
		return "", softassert.UnexpectedInternalErr(
			n.logger,
			"CHASM map key type is not supported",
			fmt.Errorf("node %s must be one of [%s], got %s", n.nodeName, mapKeyTypes, keyV.Type().String()))
	}
}

func (n *Node) stringToMapKey(nodeName string, key string, keyT reflect.Type) (reflect.Value, error) {
	var (
		keyV reflect.Value
		err  error
	)
	switch keyT.Kind() {
	case reflect.String:
		keyV = reflect.ValueOf(key)
	case reflect.Int:
		var x int64
		x, err = strconv.ParseInt(key, 10, 0)
		keyV = reflect.ValueOf(int(x))
	case reflect.Int8:
		var x int64
		x, err = strconv.ParseInt(key, 10, 8)
		keyV = reflect.ValueOf(int8(x))
	case reflect.Int16:
		var x int64
		x, err = strconv.ParseInt(key, 10, 16)
		keyV = reflect.ValueOf(int16(x))
	case reflect.Int32:
		var x int64
		x, err = strconv.ParseInt(key, 10, 32)
		keyV = reflect.ValueOf(int32(x))
	case reflect.Int64:
		var x int64
		x, err = strconv.ParseInt(key, 10, 64)
		keyV = reflect.ValueOf(x)
	case reflect.Uint:
		var x uint64
		x, err = strconv.ParseUint(key, 10, 0)
		keyV = reflect.ValueOf(uint(x))
	case reflect.Uint8:
		var x uint64
		x, err = strconv.ParseUint(key, 10, 8)
		keyV = reflect.ValueOf(uint8(x))
	case reflect.Uint16:
		var x uint64
		x, err = strconv.ParseUint(key, 10, 16)
		keyV = reflect.ValueOf(uint16(x))
	case reflect.Uint32:
		var x uint64
		x, err = strconv.ParseUint(key, 10, 32)
		keyV = reflect.ValueOf(uint32(x))
	case reflect.Uint64:
		var x uint64
		x, err = strconv.ParseUint(key, 10, 64)
		keyV = reflect.ValueOf(x)
	case reflect.Bool:
		var b bool
		b, err = strconv.ParseBool(key)
		keyV = reflect.ValueOf(b)
	default:
		// Use softassert only here because this is the only case that indicates "compile" time error.
		// The other errors below can come from data type mismatch between a component and persisted data.
		err = softassert.UnexpectedInternalErr(
			n.logger,
			"unsupported CHASM map key type",
			fmt.Errorf("unsupported type %s of kind %s: supported key types: %s", keyT.String(), keyT.Kind().String(), mapKeyTypes),
			tag.Error(err))
	}

	if err == nil && !keyV.IsValid() {
		err = fmt.Errorf("value %s is not valid of type %s of kind %s", key, keyT.String(), keyT.Kind().String())
	}

	if err != nil {
		err = softassert.UnexpectedInternalErr(
			n.logger,
			"serialized map key value can't be parsed to CHASM map key type",
			fmt.Errorf("nodeName: %s, key: %s, keyType: %s, error: %s", nodeName, key, keyT.String(), err.Error()))
	}

	return keyV, err
}

// syncSubField syncs node n with value from fieldV parameter.
// If fieldV is a component, then it will sync all subcomponents recursively.
// It returns:
//   - bool keepNode indicates if node needs to be removed from parent's children map.
//   - updatedFieldV if fieldV needs to be updated with new value.
//     If updatedFieldV is invalid, then fieldV doesn't need to be updated.
//     NOTE: this function doesn't update fieldV because it might come from the map which is not addressable.
//   - error.
func (n *Node) syncSubField(
	fieldV reflect.Value,
	fieldN string,
) (
	keepNode bool,
	updatedFieldV reflect.Value,
	err error,
) {
	internalV := fieldV.FieldByName(internalFieldName)
	//nolint:revive // Internal field is guaranteed to be of type fieldInternal.
	internal := internalV.Interface().(fieldInternal)
	if internal.isEmpty() {
		// Internal is empty only when Field was explicitly set to NewEmptyField[T] which is a way to clear its value.
		// In this case, return keepNode=false and this node (and all it children) will be added to DeletedNodes map.
		return
	}

	if internal.node != nil && n.children[fieldN] != internal.node {
		// The field was copied from another field, possibly of a component whose node was deleted. Either way, the node
		// isn't persisted at the field's path.
		err = softassert.UnexpectedInternalErr(
			n.logger,
			"field holds a node that isn't at the field's path",
			fmt.Errorf("field at path %v holds the node at path %v", append(n.path(), fieldN), internal.node.path()),
		)
		return
	}

	fieldValue := internal.value()
	if internal.node == nil && fieldValue != nil {
		fieldType := internal.fieldType()

		// Field is not empty but tree node is not set. It means this is a new field, and a node must be created.
		childNode := newNode(n.nodeBase, n, fieldN)
		childNode.ephemeral = internal.ephemeral || n.ephemeral
		childNode.initSerializedNode(fieldType)
		childNode.setValueState(valueStateNeedSerialize)

		// set node value after validation
		switch fieldType {
		case fieldTypeComponent:
			if err = assertStructPointer(reflect.TypeOf(fieldValue)); err != nil {
				return
			}
			if attachedNode, ok := n.valueToNode[fieldValue]; ok {
				// The component's subtree and metadata belong to its node, so a new field can't take over the
				// component, whether at another path or at the same one.
				err = softassert.UnexpectedInternalErr(
					n.logger,
					"component is already attached to the tree",
					fmt.Errorf(
						"field at path %v holds the component at path %v",
						append(n.path(), fieldN),
						attachedNode.path(),
					),
				)
				return
			}

			childNode.setValueState(valueStateNeedSyncStructure)

			// Set detached flag from field option or component type registration.
			componentAttr := childNode.serializedNode.GetMetadata().GetComponentAttributes()
			componentAttr.Detached = internal.detached
			if !componentAttr.Detached {
				if rc, ok := n.registry.componentFor(fieldValue); ok {
					componentAttr.Detached = rc.IsDetached()
				}
			}
		case fieldTypeData:
			if err = assertStructPointer(reflect.TypeOf(fieldValue)); err != nil {
				return
			}
		case fieldTypePointer:
			if _, ok := fieldValue.([]string); !ok {
				err = softassert.UnexpectedInternalErr(
					n.logger,
					"value must be of type []string for the field of pointer type",
					fmt.Errorf("got %T", fieldValue))
				return
			}
		case fieldTypeDeferredPointer:
			n.needsPointerResolution = true
		default:
			err = softassert.UnexpectedInternalErr(
				n.logger,
				"unexpected field type",
				fmt.Errorf("%d", fieldType),
			)
			return
		}

		if oldChildNode, ok := n.children[fieldN]; ok {
			// The field's value was replaced. The new node may not overwrite the replaced node's whole subtree, or any
			// of it if the new node is ephemeral, so delete the subtree. Paths that the new node writes are removed
			// from DeletedNodes when it's serialized.
			if err = oldChildNode.delete(false); err != nil {
				return
			}
		}
		childNode.setValue(fieldValue)

		n.children[fieldN] = childNode
		internal.node = childNode

		updatedFieldV = reflect.New(fieldV.Type()).Elem()
		updatedFieldV.FieldByName(internalFieldName).Set(reflect.ValueOf(internal))
	}

	if internal.fieldType() == fieldTypeComponent && internal.value() != nil {
		err = internal.node.syncSubComponents()
		if err != nil {
			return
		}
	}

	return true, updatedFieldV, nil
}

func (n *Node) deleteChildren(
	childrenToKeep map[string]struct{},
) error {
	for childName, childNode := range n.children {
		if _, childToKeep := childrenToKeep[childName]; !childToKeep {
			if err := childNode.delete(false); err != nil {
				return err
			}
		}
	}
	return nil
}

// serializeDataNode serializes the data node.
// If this method is updated to modify serialized fields beyond Data and
// LastUpdateVersionedTransition, the skip-if-clean revert logic in
// closeTransactionSerializeNodes must be updated accordingly.
func (n *Node) serializeDataNode() error {
	protoValue, ok := n.value.(proto.Message)
	if !ok {
		return serviceerror.NewInternal("only support proto.Message as chasm data")
	}

	var blob *commonpb.DataBlob
	if protoValue != nil {
		var err error
		if blob, err = n.encodeValue(protoValue); err != nil {
			return err
		}
	}
	n.serializedNode.Data = blob
	n.updateLastUpdateVersionedTransition()
	n.setValueState(valueStateSynced)

	return nil
}

// encodeValue encodes the value of a component's data field or of a data node, reusing the encoding from
// CloseTransactionIfClean if the node's value hasn't changed since.
func (n *Node) encodeValue(value proto.Message) (*commonpb.DataBlob, error) {
	if n.encodedNodeValue != nil {
		return n.encodedNodeValue, nil
	}
	return encodeChasmBlob(value)
}

// serializeCollectionNode serializes the collection node.
// If this method is updated to modify serialized fields beyond
// LastUpdateVersionedTransition, the skip-if-clean revert logic in
// closeTransactionSerializeNodes must be updated accordingly.
func (n *Node) serializeCollectionNode() error {
	// The collection node has no data; therefore, only metadata needs to be updated.
	n.updateLastUpdateVersionedTransition()
	n.setValueState(valueStateSynced)
	return nil
}

// serializePointerNode doesn't serialize anything but named this way for consistency.
func (n *Node) serializePointerNode() error {
	path, isPathValid := n.value.([]string)
	if !isPathValid {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"pointer path is not []string",
			fmt.Errorf("got %T for node %s", n.value, n.nodeName))
	}

	n.serializedNode.GetMetadata().GetPointerAttributes().NodePath = path
	n.updateLastUpdateVersionedTransition()
	n.setValueState(valueStateSynced)

	return nil
}

func (n *Node) updateLastUpdateVersionedTransition() {
	if n.serializedNode.GetMetadata().GetLastUpdateVersionedTransition() == nil {
		n.serializedNode.GetMetadata().LastUpdateVersionedTransition = &persistencespb.VersionedTransition{}
	}
	n.serializedNode.GetMetadata().GetLastUpdateVersionedTransition().TransitionCount = n.backend.NextTransitionCount()
	n.serializedNode.GetMetadata().GetLastUpdateVersionedTransition().NamespaceFailoverVersion = n.backend.GetCurrentVersion()
}

// deserialize initializes the node's value from its serializedNode.
// If a value is of the component type, it initializes every chasm.Field of it and sets serializedNode field but not value field,
// i.e., it doesn't deserialize recursively and must be called on every node separately.
// valueT must be a pointer to a concrete type (not interface). To support deserialization of a component to interface,
// a registry lookup must be done outside the deserialize method.
func (n *Node) deserialize(
	valueT reflect.Type,
) error {
	if err := assertStructPointer(valueT); err != nil {
		return err
	}

	if n.valueState != valueStateNeedDeserialize && reflect.TypeOf(n.value) == valueT {
		return nil
	}

	switch n.serializedNode.GetMetadata().GetAttributes().(type) {
	case *persistencespb.ChasmNodeMetadata_ComponentAttributes:
		return n.deserializeComponentNode(valueT)
	case *persistencespb.ChasmNodeMetadata_DataAttributes:
		return n.deserializeDataNode(valueT)
	case *persistencespb.ChasmNodeMetadata_CollectionAttributes:
		softassert.Fail(
			n.logger,
			"deserialize shouldn't be called on the collection node because it is deserialized with the parent component.")
	case *persistencespb.ChasmNodeMetadata_PointerAttributes:
		return n.deserializePointerNode()
	}
	return nil
}

func (n *Node) deserializeComponentNode(
	valueT reflect.Type,
) error {
	// valueT is guaranteed to be a pointer to the struct because it was already validated by the assertStructPointer method.
	valueV := reflect.New(valueT.Elem())

	for field := range fieldsOf(valueV) {
		if field.err != nil {
			return field.err
		}

		switch field.kind {
		case fieldKindUnspecified:
			softassert.Fail(
				n.logger,
				"field.kind can be unspecified only if err is not nil, and there is a check for it above",
				tag.String("node name", n.nodeName))
		case fieldKindData:
			value, err := unmarshalProto(n.serializedNode.GetData(), field.typ)
			if err != nil {
				return err
			}
			field.val.Set(value)
		case fieldKindSubField:
			if childNode, found := n.children[field.name]; found {
				chasmFieldV := reflect.New(field.typ).Elem()
				internalValue := reflect.ValueOf(newFieldInternalWithNode(childNode))
				chasmFieldV.FieldByName(internalFieldName).Set(internalValue)
				field.val.Set(chasmFieldV)
			}
		case fieldKindSubMap:
			if collectionNode, found := n.children[field.name]; found {
				mapFieldV := field.val
				if mapFieldV.IsNil() {
					mapFieldV = reflect.MakeMapWithSize(field.typ, field.val.Len())
					field.val.Set(mapFieldV)
				}

				for collectionItemName, collectionItemNode := range collectionNode.children {
					// field.typ.Elem() is a go type of map item: Field[T]
					chasmFieldV := reflect.New(field.typ.Elem()).Elem()
					internalValue := reflect.ValueOf(newFieldInternalWithNode(collectionItemNode))
					chasmFieldV.FieldByName(internalFieldName).Set(internalValue)
					mapKeyV, err := n.stringToMapKey(field.name, collectionItemName, mapFieldV.Type().Key())
					if err != nil {
						return err
					}
					mapFieldV.SetMapIndex(mapKeyV, chasmFieldV)
				}
			} else if field.val.IsNil() {
				field.val.Set(reflect.MakeMap(field.typ))
			}
		case fieldKindMutableState:
			field.val.Set(reflect.ValueOf(NewMSPointer(n.backend)))
		case fieldKindParentPtr:
			parentPtrV := reflect.New(field.typ).Elem()
			parentPtrV.FieldByName(parentPtrInternalFieldName).Set(reflect.ValueOf(parentPtrInternal{
				currentNode: n,
			}))
			field.val.Set(parentPtrV)
		}
	}

	n.setValue(valueV.Interface())
	n.setValueState(valueStateSynced)
	return nil
}

func (n *Node) deserializeDataNode(
	valueT reflect.Type,
) error {
	value, err := unmarshalProto(n.serializedNode.GetData(), valueT)
	if err != nil {
		return err
	}

	n.setValue(value.Interface())
	n.setValueState(valueStateSynced)
	return nil
}

// deserializePointerNode doesn't deserialize anything but named this way for consistency.
func (n *Node) deserializePointerNode() error {
	n.setValue(n.serializedNode.GetMetadata().GetPointerAttributes().GetNodePath())
	n.setValueState(valueStateSynced)
	return nil
}

func unmarshalProto(
	dataBlob *commonpb.DataBlob,
	valueT reflect.Type,
) (reflect.Value, error) {
	if !valueT.AssignableTo(protoMessageT) {
		return reflect.Value{}, serviceerror.NewInternal("only support proto.Message as chasm data")
	}

	value := reflect.New(valueT.Elem())

	if dataBlob == nil || len(dataBlob.Data) == 0 {
		// If the original data is the zero value of its type, the dataBlob loaded from persistence layer will be nil.
		// But we know for component & data nodes, they won't get persisted in the first place if there's no data,
		// so it must be a zero value.
		dataBlob = &commonpb.DataBlob{
			EncodingType: enumspb.ENCODING_TYPE_PROTO3,
			Data:         []byte{},
		}
	}

	if err := serialization.Decode(dataBlob, value.Interface().(proto.Message)); err != nil {
		return reflect.Value{}, err
	}

	return value, nil
}

// Ref implements the CHASM Context interface
func (n *Node) Ref(
	component Component,
) ([]byte, error) {
	ref, err := n.structuredRef(component)
	if err != nil {
		return nil, err
	}
	// A component created by a pending speculative transition has a creation version that isn't
	// persisted. A later transition can give another component at the same path the same version.
	if n.speculativeTransitionPending && ref.componentInitialVT != nil {
		if savedVT := n.backend.CurrentVersionedTransition(); savedVT != nil &&
			transitionhistory.Compare(ref.componentInitialVT, savedVT) > 0 {
			return nil, ErrSpeculativeComponentRef
		}
	}
	return ref.Serialize(n.registry)
}

// structuredRef returns a ComponentRef for the node.
func (n *Node) structuredRef(
	component Component,
) (ComponentRef, error) {
	// No need to update tree structure here. If a Component can only be found after
	// syncSubComponents() is called, it means the component is created in the
	// current transition and don't have a reference yet.

	refNode, ok := n.valueToNode[component]
	if !ok || !refNode.isComponent() {
		return ComponentRef{}, errComponentNotFound
	}

	componentPath := refNode.path()
	workflowKey := refNode.backend.GetWorkflowKey()
	return ComponentRef{
		ExecutionKey: ExecutionKey{
			NamespaceID: workflowKey.NamespaceID,
			BusinessID:  workflowKey.WorkflowID,
			RunID:       workflowKey.RunID,
		},
		archetypeID: n.ArchetypeID(),
		// TODO: Consider using node's LastUpdateVersionedTransition for checking staleness here.
		// Using VersionedTransition of the entire tree might be too strict.
		executionLastUpdateVT: transitionhistory.CopyVersionedTransition(refNode.backend.CurrentVersionedTransition()),
		componentPath:         componentPath,
		componentInitialVT: refComponentInitialVT(
			componentPath,
			refNode.serializedNode.GetMetadata().GetInitialVersionedTransition(),
		),
	}, nil

}

// refComponentInitialVT returns the InitialVersionedTransition to embed in a ref for the component at
// the given path. It is omitted for the root component: the root can't be deleted and recreated within
// a run, so the execution key and archetype already identify it. The persisted value is also not
// trustworthy for a Workflow root synthesized while loading an execution with no CHASM nodes, since
// the root is created before the mutable state's current version is known.
func refComponentInitialVT(
	componentPath []string,
	initialVT *persistencespb.VersionedTransition,
) *persistencespb.VersionedTransition {
	if isRootPath(componentPath) {
		return nil
	}
	return initialVT
}

// componentPath returns the path of the given component relative to the root of the tree, or nil if
// the component is not (yet) registered as a node.
func (n *Node) componentPath(component Component) []string {
	refNode, ok := n.valueToNode[component]
	if !ok || !refNode.isComponent() {
		return nil
	}
	return refNode.path()
}

// componentLinks returns the union of links across all requests stored on the
// given component's metadata. Pending writes staged in the current transaction
// replace persisted entries for the same request ID (matching the read
// semantics of componentRequestLinks), so a caller staging an update doesn't
// observe stale + new entries side-by-side.
func (n *Node) componentLinks(component Component) []*commonpb.Link {
	var links []*commonpb.Link
	pending := n.pendingRequestLinks[component]

	for _, ls := range pending {
		links = append(links, ls...)
	}

	if refNode, ok := n.valueToNode[component]; ok && refNode.isComponent() {
		for requestID, req := range refNode.serializedNode.GetMetadata().GetComponentAttributes().GetRequests() {
			if _, overridden := pending[requestID]; overridden {
				continue
			}
			links = append(links, req.GetLinks()...)
		}
	}

	return links
}

// setComponentRequestLinks records the links contributed by the given request
// on the component, replacing any prior entry for the same request ID. Passing
// nil/empty links removes the entry. The write is staged and applied during
// CloseTransaction, so it works for components that have not yet been
// registered as nodes. An empty requestID is rejected to avoid silent
// collisions across callers.
func (n *Node) setComponentRequestLinks(component Component, requestID string, links []*commonpb.Link) error {
	if requestID == "" {
		return serviceerror.NewInvalidArgument("requestID is required when setting per-request links")
	}
	perRequest, ok := n.pendingRequestLinks[component]
	if !ok {
		perRequest = make(map[string][]*commonpb.Link)
		n.pendingRequestLinks[component] = perRequest
	}
	perRequest[requestID] = links
	return nil
}

// componentRequestLinks returns the links stored on the given component's
// metadata for the specific requestID, preferring a pending write staged in
// the current transaction. Returns nil if no entry exists.
func (n *Node) componentRequestLinks(component Component, requestID string) ([]*commonpb.Link, error) {
	if requestID == "" {
		return nil, serviceerror.NewInvalidArgument("requestID is required when reading per-request links")
	}
	if pending, ok := n.pendingRequestLinks[component]; ok {
		if links, ok := pending[requestID]; ok {
			return links, nil
		}
	}
	if refNode, ok := n.valueToNode[component]; ok && refNode.isComponent() {
		if req, ok := refNode.serializedNode.GetMetadata().GetComponentAttributes().GetRequests()[requestID]; ok {
			return req.GetLinks(), nil
		}
	}
	return nil, nil
}

// componentUserMetadata returns the user metadata stored on the given
// component, preferring a pending write staged in the current transaction.
func (n *Node) componentUserMetadata(component Component) *sdkpb.UserMetadata {
	if md, ok := n.pendingUserMetadata[component]; ok {
		return md
	}
	if refNode, ok := n.valueToNode[component]; ok && refNode.isComponent() {
		return refNode.serializedNode.GetMetadata().GetComponentAttributes().GetUserMetadata()
	}
	return nil
}

// setComponentUserMetadata stages a user-metadata write for the given component.
// Applied during CloseTransaction.
func (n *Node) setComponentUserMetadata(component Component, md *sdkpb.UserMetadata) error {
	n.pendingUserMetadata[component] = md
	return nil
}

// closeTransactionApplyPendingComponentMetadata walks the tree and applies any
// staged framework metadata (request links, user metadata) to each component
// node, marking touched nodes as updated for replication. Pending entries that
// reference a component that was never registered as a node are dropped and
// logged at warn level to surface caller misuse.
func (n *Node) closeTransactionApplyPendingComponentMetadata() error {
	if len(n.pendingRequestLinks) == 0 && len(n.pendingUserMetadata) == 0 {
		return nil
	}
	for _, node := range n.andAllChildren() {
		if !node.applyPendingComponentMetadata() || node.ephemeral {
			continue
		}
		if err := n.markMetadataUpdated(node); err != nil {
			return err
		}
	}
	if len(n.pendingRequestLinks) > 0 || len(n.pendingUserMetadata) > 0 {
		n.logger.Warn(
			"chasm: dropped staged component metadata for components that were never registered as nodes",
			tag.NewInt("orphan-request-link-components", len(n.pendingRequestLinks)),
			tag.NewInt("orphan-user-metadata-components", len(n.pendingUserMetadata)),
		)
	}
	n.pendingRequestLinks = make(map[any]map[string][]*commonpb.Link)
	n.pendingUserMetadata = make(map[any]*sdkpb.UserMetadata)
	return nil
}

// markMetadataUpdated adds a node whose metadata changed after serialization
// to the transaction's mutation so the change is persisted and replicated.
func (n *Node) markMetadataUpdated(node *Node) error {
	encodedPath, err := node.getEncodedPath()
	if err != nil {
		return err
	}
	if _, exists := n.mutation.UpdatedNodes[encodedPath]; !exists {
		node.updateLastUpdateVersionedTransition()
		n.mutation.UpdatedNodes[encodedPath] = node.serializedNode
		delete(n.mutation.DeletedNodes, encodedPath)
	}
	return nil
}

// closeTransactionRecordPrincipals records the caller's principal on the root component
// when this transaction creates or closes the execution. Both principals are write-once:
// rootCreated and rootClosed are only true for the transaction that first creates or
// closes the execution.
func (n *Node) closeTransactionRecordPrincipals(
	ctx context.Context,
	isActive bool,
	rootCreated bool,
	rootClosed bool,
) error {
	if !isActive || (!rootCreated && !rootClosed) {
		// Standby clusters receive the principals through replication.
		return nil
	}
	principal := headers.GetPrincipal(ctx)
	if principal == nil || !n.recordsPrincipals() {
		return nil
	}
	root := n.root()
	attrs := root.serializedNode.GetMetadata().GetComponentAttributes()
	if attrs == nil {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"root node is not a component",
			fmt.Errorf("%v", root.serializedNode.GetMetadata().GetAttributes()))
	}
	updated := false
	if rootCreated && attrs.StartedByPrincipal == nil {
		attrs.StartedByPrincipal = principal
		updated = true
	}
	if rootClosed && attrs.ClosedByPrincipal == nil {
		attrs.ClosedByPrincipal = principal
		updated = true
	}
	if !updated {
		return nil
	}
	return n.markMetadataUpdated(root)
}

// recordsPrincipals reports whether the execution's archetype should record principals.
func (n *Node) recordsPrincipals() bool {
	archetypeID := n.ArchetypeID()
	if archetypeID == UnspecifiedArchetypeID {
		return false
	}
	rc, ok := n.registry.ComponentByID(archetypeID)
	return ok && rc.recordPrincipals != nil && rc.recordPrincipals(n.backend.GetNamespaceEntry())
}

// applyPendingComponentMetadata writes staged per-component framework metadata
// (request links and user metadata) onto the node's ChasmComponentAttributes.
// Returns true if the node was mutated.
func (n *Node) applyPendingComponentMetadata() bool {
	if n.value == nil {
		return false
	}
	attrs := n.serializedNode.GetMetadata().GetComponentAttributes()
	if attrs == nil {
		return false
	}
	dirty := false

	if pending, ok := n.pendingRequestLinks[n.value]; ok {
		if attrs.Requests == nil && len(pending) > 0 {
			attrs.Requests = make(map[string]*persistencespb.ChasmComponentAttributes_RequestMetadata)
		}
		for requestID, links := range pending {
			if len(links) == 0 {
				if _, exists := attrs.Requests[requestID]; exists {
					delete(attrs.Requests, requestID)
					dirty = true
				}
				continue
			}
			attrs.Requests[requestID] = &persistencespb.ChasmComponentAttributes_RequestMetadata{Links: links}
			dirty = true
		}
		delete(n.pendingRequestLinks, n.value)
	}

	if md, ok := n.pendingUserMetadata[n.value]; ok {
		attrs.UserMetadata = md
		dirty = true
		delete(n.pendingUserMetadata, n.value)
	}

	return dirty
}

// componentNodePath implements the CHASM Context interface
func (n *Node) componentNodePath(
	component Component,
) ([]string, error) {
	// It's unnecessary to deserialize entire tree as calling this method means
	// caller already have the deserialized value.

	refNode, ok := n.valueToNode[component]
	if !ok || !refNode.isComponent() {
		return nil, errComponentNotFound
	}

	return refNode.path(), nil
}

// dataNodePath implements the CHASM Context interface
func (n *Node) dataNodePath(
	data proto.Message,
) ([]string, error) {
	// It's unnecessary to deserialize entire tree as calling this method means
	// caller already have the deserialized value.

	refNode, ok := n.valueToNode[data]
	if !ok || !refNode.isData() {
		return nil, errDataNotFound
	}

	return refNode.path(), nil
}

// Now implements the CHASM Context interface
func (n *Node) Now(
	_ Component,
) time.Time {
	// TODO: Now() could be different for components after we support Pause for CHASM components.
	return n.backend.Now()
}

// AddTask implements the CHASM MutableContext interface
func (n *Node) AddTask(
	component Component,
	taskAttributes TaskAttributes,
	task any,
) {
	rt, ok := n.registry.taskFor(task)
	if ok && rt.isPureTask && taskAttributes.IsImmediate() {
		// Those tasks will be executed in the current transaction.
		n.immediatePureTasks[component] = append(n.immediatePureTasks[component], taskWithAttributes{
			task:       task,
			attributes: taskAttributes,
		})
		return
	}

	n.newTasks[component] = append(n.newTasks[component], taskWithAttributes{
		task:       task,
		attributes: taskAttributes,
	})
}

// CloseTransaction is used by MutableState to close the transaction and
// track changes made in the current transaction.
//
// isActive reports whether the transaction runs on the active cluster. The principal
// in ctx, if any, is the caller whose request is being committed. For archetypes
// registered with WithRecordPrincipals, it is recorded on the root component when an
// active transaction creates or closes the execution; standby clusters receive it
// through replication.
func (n *Node) CloseTransaction(ctx context.Context, isActive bool) (NodesMutation, error) {
	if err := n.PrepareCloseTransaction(ctx, isActive); err != nil {
		return NodesMutation{}, err
	}
	return n.FinishCloseTransaction(ctx, isActive)
}

// PrepareCloseTransaction synchronizes and serializes component state, removes invalid
// logical tasks, and adds pending logical tasks. Physical tasks are generated by
// FinishCloseTransaction. A successful preparation must be followed by
// FinishCloseTransaction. Callers must discard the tree on error, except when a passive transaction is
// rejected because speculative changes are pending. That rejection leaves the tree unchanged.
func (n *Node) PrepareCloseTransaction(ctx context.Context, isActive bool) (retErr error) {
	// Speculative changes are never replicated, so a passive transaction must not persist them.
	// The tree is left unchanged.
	if !isActive && n.speculativeTransitionPending {
		return serviceerror.NewUnavailable("passive transaction cannot persist a pending speculative CHASM transition")
	}

	defer func() {
		if retErr != nil {
			n.cleanupTransaction()
		}
	}()

	if n.preparedCloseTransaction != nil {
		return softassert.UnexpectedInternalErr(n.logger, "CHASM close transaction is already prepared", nil)
	}
	if err := n.executeImmediatePureTasks(); err != nil {
		return err
	}

	if err := n.syncSubComponents(); err != nil {
		return err
	}

	if n.needsPointerResolution {
		if err := n.resolveDeferredPointers(); err != nil {
			return err
		}
	}

	nextVersionedTransition := &persistencespb.VersionedTransition{
		NamespaceFailoverVersion: n.backend.GetCurrentVersion(),
		TransitionCount:          n.backend.NextTransitionCount(),
	}

	immutableContext := NewContext(context.TODO(), n)
	rootLifecycleChanged, rootClosed, err := n.closeTransactionHandleRootLifecycleChange(immutableContext)
	if err != nil {
		return err
	}

	if n.subtreeIsDirty {
		if err := n.closeTransactionForceUpdateVisibility(immutableContext, rootLifecycleChanged); err != nil {
			return err
		}
	}

	// The root has no LastUpdateVersionedTransition until it is first persisted, so this
	// must be read before serialization.
	rootCreated := n.root().serializedNode.GetMetadata().GetLastUpdateVersionedTransition() == nil

	if err := n.closeTransactionSerializeNodes(); err != nil {
		return err
	}

	if err := n.closeTransactionUpdateComponentTasks(nextVersionedTransition); err != nil {
		return err
	}

	n.preparedCloseTransaction = &preparedCloseTransaction{
		immutableContext: immutableContext,
		rootCreated:      rootCreated,
		rootClosed:       rootClosed,
	}
	return nil
}

// FinishCloseTransaction serializes event-ID bookkeeping, applies pending metadata, and
// generates physical tasks using the final time-skipping offset. It returns the mutation
// before clearing transaction state and requires a successful PrepareCloseTransaction.
// Workflow event-ID bookkeeping may update component state after preparation.
// Callers must not add tasks or change component structure between the two phases.
// Callers must discard the tree on error.
func (n *Node) FinishCloseTransaction(ctx context.Context, isActive bool) (NodesMutation, error) {
	defer n.cleanupTransaction()

	prepared := n.preparedCloseTransaction
	if prepared == nil {
		return NodesMutation{}, softassert.UnexpectedInternalErr(n.logger, "CHASM close transaction is not prepared", nil)
	}
	// Event preparation may have filled in CHASM signal event IDs since preparation.
	if err := n.syncSubComponents(); err != nil {
		return NodesMutation{}, err
	}
	if err := n.closeTransactionSerializeNodes(); err != nil {
		return NodesMutation{}, err
	}

	if err := n.closeTransactionApplyPendingComponentMetadata(); err != nil {
		return NodesMutation{}, err
	}

	if err := n.closeTransactionRecordPrincipals(ctx, isActive, prepared.rootCreated, prepared.rootClosed); err != nil {
		return NodesMutation{}, err
	}

	if err := n.closeTransactionGeneratePhysicalTasks(); err != nil {
		return NodesMutation{}, err
	}
	// Physical task generation scans backward and stops at the first created task, assuming all earlier tasks are created.
	// Run time skipping afterward so timer regeneration does not break this assumption.
	if err := n.closeTransactionHandleTimeSkipping(prepared.immutableContext, isActive); err != nil {
		return NodesMutation{}, err
	}

	// Both user & system data mutation need to be returned and persisted.
	maps.Copy(n.mutation.UpdatedNodes, n.systemMutation.UpdatedNodes)
	maps.Copy(n.mutation.DeletedNodes, n.systemMutation.DeletedNodes)

	return n.mutation, nil
}

// ApplySpeculativeTransition runs the in-memory part of CloseTransaction for a transition.
func (n *Node) ApplySpeculativeTransition(_ context.Context) error {
	if err := n.applySpeculativeTransition(); err != nil {
		return err
	}
	if n.autoPersistDue(n.backend.Now()) {
		return nil
	}
	return n.ScheduleMemoryWakeup()
}

func (n *Node) applySpeculativeTransition() error {
	if err := n.executeImmediatePureTasks(); err != nil {
		return err
	}

	if err := n.syncSubComponents(); err != nil {
		return err
	}

	// Resolved pointers become regular pointers, so resolving again at CloseTransaction is a no-op.
	if n.needsPointerResolution {
		if err := n.resolveDeferredPointers(); err != nil {
			return err
		}
	}

	if len(n.newTasks) != 0 && n.speculativeTasksEnabled() {
		if err := n.pruneSpeculativeTasks(); err != nil {
			return err
		}
	}

	if !n.speculativeTransitionPending {
		if autoPersist, ok := n.autoPersistOptions(); ok {
			n.autoPersistDeadline = n.backend.Now().Add(autoPersist.MaxUnpersistedDuration)
		}
	}
	n.speculativeTransitionPending = true
	n.speculativeTransitionFailoverVersion = n.backend.GetCurrentVersion()
	return nil
}

// pruneSpeculativeTasks drops pending tasks that are invalid or replaced by a singleton task, as
// CloseTransaction does for the tasks it saves.
func (n *Node) pruneSpeculativeTasks() error {
	validateContext := NewContext(NewContextWithOperationIntent(context.Background(), OperationIntentProgress), n)
	for component, componentTasks := range n.newTasks {
		node, ok := n.findAttachedNode(component)
		if !ok {
			delete(n.newTasks, component)
			continue
		}

		if node.ephemeral {
			// we currently do not support empermal tasks
			return node.ephemeralTaskError()
		}

		validTasks, err := node.validateSpeculativeTasks(validateContext, componentTasks)
		if err != nil {
			return err
		}
		kept, err := node.filterSpeculativeTasks(validateContext, validTasks)
		if err != nil {
			return err
		}
		if len(kept) == 0 {
			delete(n.newTasks, component)
		} else {
			n.newTasks[component] = kept
		}
	}
	return nil
}

func (n *Node) validateSpeculativeTasks(ctx Context, componentTasks []taskWithAttributes) ([]taskWithAttributes, error) {
	validTasks := componentTasks[:0]
	for _, task := range componentTasks {
		valid, err := n.validateNewTask(ctx, task)
		if err != nil {
			return nil, err
		}
		if valid {
			validTasks = append(validTasks, task)
		}
	}
	clear(componentTasks[len(validTasks):])
	return validTasks, nil
}

func (n *Node) filterSpeculativeTasks(ctx Context, componentTasks []taskWithAttributes) ([]taskWithAttributes, error) {
	kept := componentTasks[:0]
	singletons := make(map[uint32]int)
	for _, task := range componentTasks {
		rt, ok := n.registry.taskFor(task.task)
		if !ok {
			continue
		}
		if rt.singletonMode == 0 {
			kept = append(kept, task)
			continue
		}
		index, exists := singletons[rt.taskTypeID]
		if !exists {
			keptExistingSingleton, err := n.resolveSpeculativeSingleton(ctx, rt)
			if err != nil {
				return nil, err
			}
			if keptExistingSingleton {
				continue
			}
			singletons[rt.taskTypeID] = len(kept)
			kept = append(kept, task)
		} else if rt.singletonMode == SingletonTaskModeReplace {
			kept[index] = task
		}
	}
	clear(componentTasks[len(kept):])
	return kept, nil
}

// OutboundKey identifies the task's outbound group, namespace, and destination.
func (t SpeculativeTask) OutboundKey(namespaceID string) tasks.TaskGroupNamespaceIDAndDestination {
	return tasks.TaskGroupNamespaceIDAndDestination{
		TaskGroup: t.taskGroup, NamespaceID: namespaceID, Destination: t.attributes.Destination,
	}
}

// resolveSpeculativeSingleton applies a valid singleton to the component's cached logical task list.
func (n *Node) resolveSpeculativeSingleton(ctx Context, rt *RegistrableTask) (keptExistingSingleton bool, err error) {
	componentAttr := n.serializedNode.GetMetadata().GetComponentAttributes()
	taskList := &componentAttr.SideEffectTasks
	if rt.isPureTask {
		taskList = &componentAttr.PureTasks
	}
	index := singletonTaskIndex(*taskList, rt)
	if index < 0 {
		return false, nil
	}

	existingTask := (*taskList)[index]
	if rt.singletonMode == SingletonTaskModeIgnore {
		valid, err := n.validatePersistedTask(ctx, existingTask)
		if err != nil || valid {
			return valid, err
		}
	}

	n.removeLogicalTask(taskList, index)
	if n.speculativeTaskRemovals == nil {
		n.speculativeTaskRemovals = make(map[*Node]bool)
	}
	n.speculativeTaskRemovals[n] = true
	n.markSubtreeDirty()
	return false, nil
}

// findAttachedNode returns the component's indexed node if it still occupies its tree path.
func (n *Node) findAttachedNode(component any) (*Node, bool) {
	node, ok := n.valueToNode[component]
	if !ok {
		return nil, false
	}
	if found, ok := n.findNode(node.path()); !ok || found != node {
		return nil, false
	}
	return node, true
}

// autoPersistOptions returns the [SpeculativeOptions.AutoPersist] of the execution's archetype for its
// namespace. The bool is false when auto persist is off.
func (n *Node) autoPersistOptions() (AutoPersistOptions, bool) {
	archetypeID := n.ArchetypeID()
	if archetypeID == UnspecifiedArchetypeID {
		return AutoPersistOptions{}, false
	}
	rc, ok := n.registry.ComponentByID(archetypeID)
	if !ok {
		return AutoPersistOptions{}, false
	}
	autoPersist := rc.SpeculativeOptions(n.backend.GetNamespaceEntry()).AutoPersist
	return autoPersist, autoPersist.MaxUnpersistedDuration > 0
}

// autoPersistDue reports whether the pending speculative transition has reached its auto persist
// deadline.
func (n *Node) autoPersistDue(now time.Time) bool {
	deadline := n.autoPersistDeadline
	return n.speculativeTransitionPending && !deadline.IsZero() && !deadline.After(now)
}

// SpeculativeTransitionFailoverVersion returns the namespace failover version of the pending speculative
// transition. The bool is false when none is pending.
func (n *Node) SpeculativeTransitionFailoverVersion() (int64, bool) {
	return n.speculativeTransitionFailoverVersion, n.speculativeTransitionPending
}

// takeSpeculativeTasks removes the selected tasks and prepares side effects for their workers.
func (n *Node) takeSpeculativeTasks(candidates []dueSpeculativeTask, maxSideEffectTasks int) ([]SpeculativeTask, error) {
	var due []SpeculativeTask
	taken := make(map[any][]bool)
	sideEffectTasks := 0
	for _, c := range candidates {
		if !c.task.isPure {
			if maxSideEffectTasks > 0 && sideEffectTasks >= maxSideEffectTasks {
				continue
			}
			if err := n.prepareSideEffectPayloads(&c.task); err != nil {
				return nil, err
			}
			sideEffectTasks++
		}
		due = append(due, c.task)
		if taken[c.component] == nil {
			taken[c.component] = make([]bool, len(n.newTasks[c.component]))
		}
		taken[c.component][c.componentTaskIndex] = true
	}
	for component, isTaken := range taken {
		var remaining []taskWithAttributes
		for i, t := range n.newTasks[component] {
			if !isTaken[i] {
				remaining = append(remaining, t)
			}
		}
		if len(remaining) == 0 {
			delete(n.newTasks, component)
		} else {
			n.newTasks[component] = remaining
		}
	}
	return due, nil
}

// dueSpeculativeTask is a due task and where it sits in newTasks.
type dueSpeculativeTask struct {
	component          any
	componentTaskIndex int
	dueTime            time.Time
	task               SpeculativeTask
}

// dueSpeculativeTasks returns the due tasks oldest first, without removing them. Tasks of components
// no longer in the tree are dropped.
func (n *Node) dueSpeculativeTasks(now time.Time) ([]dueSpeculativeTask, error) {
	if len(n.newTasks) == 0 || !n.speculativeTasksEnabled() {
		return nil, nil
	}
	if err := n.syncSubComponents(); err != nil {
		return nil, err
	}

	var due []dueSpeculativeTask
	for component, componentTasks := range n.newTasks {
		node, ok := n.findAttachedNode(component)
		if !ok {
			delete(n.newTasks, component)
			continue
		}
		for i, t := range componentTasks {
			dueTime := t.speculativeDueTime()
			if dueTime.After(now) {
				continue
			}
			rt, _ := n.registry.taskFor(t.task)
			due = append(due, dueSpeculativeTask{
				component:          component,
				componentTaskIndex: i,
				dueTime:            dueTime,
				task: SpeculativeTask{
					node:              node,
					path:              node.path(),
					archetypeID:       n.ArchetypeID(),
					task:              t.task,
					attributes:        t.attributes,
					attempt:           t.attempt,
					BreakerRejections: t.breakerRejections,
					isPure:            rt.isPureTask,
					taskGroup:         rt.TaskGroup(),
				},
			})
		}
	}
	slices.SortStableFunc(due, func(a, b dueSpeculativeTask) int {
		return a.dueTime.Compare(b.dueTime)
	})
	return due, nil
}

// nextSpeculativeTaskTime returns the earliest scheduled time among the tasks that
// a memory wake-up would take. An immediate task returns the zero time.
func (n *Node) nextSpeculativeTaskTime() (time.Time, bool) {
	var next time.Time
	found := false
	if len(n.newTasks) == 0 || !n.speculativeTasksEnabled() {
		return next, found
	}
	for component, componentTasks := range n.newTasks {
		if _, ok := n.findAttachedNode(component); !ok {
			continue
		}
		for _, t := range componentTasks {
			if dueTime := t.speculativeDueTime(); !found || dueTime.Before(next) {
				next = dueTime
				found = true
			}
		}
	}
	return next, found
}

// ScheduleMemoryWakeup asks the backend for an in-memory timer at the execution's next in-memory work.
func (n *Node) ScheduleMemoryWakeup() error {
	fireTime, ok := n.nextMemoryWakeupTime()
	if !ok {
		return nil
	}
	return n.backend.ScheduleChasmMemoryTimer(fireTime)
}

// RunMemoryWakeup runs due pure tasks and returns the side effects and persistence decision.
func (n *Node) RunMemoryWakeup(ctx context.Context, now time.Time, maxSideEffectTasks int) (MemoryWakeupResult, error) {
	if n.autoPersistDue(now) {
		return MemoryWakeupResult{Decision: TransitionDecision{PersistNow: true}}, nil
	}

	due, err := n.dueSpeculativeTasks(now)
	if err != nil {
		return MemoryWakeupResult{}, err
	}
	var result MemoryWakeupResult
	isPure := func(candidate dueSpeculativeTask) bool { return candidate.task.isPure }
	if slices.ContainsFunc(due, isPure) {
		pure := slices.DeleteFunc(due, func(candidate dueSpeculativeTask) bool { return !isPure(candidate) })
		decision, err := n.runDueSpeculativePureTasks(ctx, pure)
		if err != nil {
			return MemoryWakeupResult{}, err
		}
		result.Decision = decision
		if decision.PersistNow {
			return result, nil
		}
		// Pure tasks may have removed components or replaced pending side effects.
		due, err = n.dueSpeculativeTasks(now)
		if err != nil {
			return MemoryWakeupResult{}, err
		}
		due = slices.DeleteFunc(due, isPure)
	}
	result.SideEffectTasks, err = n.takeSpeculativeTasks(due, maxSideEffectTasks)
	return result, err
}

func (n *Node) runDueSpeculativePureTasks(ctx context.Context, candidates []dueSpeculativeTask) (TransitionDecision, error) {
	due, err := n.takeSpeculativeTasks(candidates, 0)
	if err != nil {
		return TransitionDecision{}, err
	}
	pureTasksRan := false
	needsSync := false
	for _, task := range due {
		// An earlier pure task may have removed this task's component.
		if needsSync {
			if err := n.syncSubComponents(); err != nil {
				return TransitionDecision{}, err
			}
		}
		// Skip tasks whose component was removed or replaced.
		if node, ok := n.findAttachedNode(task.node.value); !ok || node != task.node {
			continue
		}
		executed, err := task.node.ExecutePureTask(ctx, task.attributes, task.task)
		if err != nil {
			return TransitionDecision{}, err
		}
		needsSync = executed
		pureTasksRan = pureTasksRan || executed
	}

	if !pureTasksRan {
		return TransitionDecision{}, nil
	}
	if err := n.applySpeculativeTransition(); err != nil {
		return TransitionDecision{}, err
	}
	return n.SpeculativeTransitionDecision(ctx)
}

// nextMemoryWakeupTime returns the earliest time of pending in-memory work.
func (n *Node) nextMemoryWakeupTime() (time.Time, bool) {
	next, hasTask := n.nextSpeculativeTaskTime()
	if n.speculativeTransitionPending && !n.autoPersistDeadline.IsZero() {
		autoPersistAt := n.autoPersistDeadline.Add(autoPersistWakeupBuffer)
		if !hasTask || autoPersistAt.Before(next) {
			return autoPersistAt, true
		}
	}
	return next, hasTask
}

// speculativeDueTime returns when an in-memory task may run. The zero time means now.
func (t taskWithAttributes) speculativeDueTime() time.Time {
	if t.notBefore.After(t.attributes.ScheduledTime) {
		return t.notBefore
	}
	return t.attributes.ScheduledTime
}

// RequeueSpeculativeTask puts a failed side-effect task back to run again at the given time. It
// returns false and drops the task when it already failed a retry or its component is gone.
func (n *Node) RequeueSpeculativeTask(task SpeculativeTask, at time.Time) bool {
	if task.retryPayload == nil {
		// check if we want a metric here in the future
		return false
	}
	task.task = task.retryPayload
	task.BreakerRejections = 0
	task.attempt++
	return n.DeferSpeculativeTask(task, at)
}

// DeferSpeculativeTask restores a task that is waiting for a worker without counting an attempt.
func (n *Node) DeferSpeculativeTask(task SpeculativeTask, at time.Time) bool {
	if node, ok := n.findAttachedNode(task.node.value); !ok || node != task.node {
		return false
	}
	// A newer singleton may have been staged or persisted while the handler was running.
	if rt, ok := n.registry.taskFor(task.task); ok && rt.singletonMode != 0 {
		persisted := task.node.serializedNode.GetMetadata().GetComponentAttributes().GetSideEffectTasks()
		if singletonTaskIndex(persisted, rt) >= 0 || slices.ContainsFunc(n.newTasks[task.node.value], func(t taskWithAttributes) bool {
			return reflect.TypeOf(t.task) == rt.goType
		}) {
			return false
		}
	}
	n.newTasks[task.node.value] = append(n.newTasks[task.node.value], taskWithAttributes{
		task:              task.task,
		attributes:        task.attributes,
		attempt:           task.attempt,
		breakerRejections: task.BreakerRejections,
		notBefore:         at,
	})
	return true
}

// prepareSideEffectPayloads copies the handler and retry inputs under the execution lock.
func (n *Node) prepareSideEffectPayloads(task *SpeculativeTask) error {
	handlerPayload, err := n.cloneSideEffectPayload(task.task)
	if err != nil {
		return err
	}
	if task.attempt == 0 {
		task.retryPayload, err = n.cloneSideEffectPayload(task.task)
		if err != nil {
			return err
		}
	}
	task.task = handlerPayload
	return nil
}

// cloneSideEffectPayload preserves the registered Go type, including named protobuf types.
func (n *Node) cloneSideEffectPayload(task any) (any, error) {
	rt, ok := n.registry.taskFor(task)
	if !ok {
		return nil, softassert.UnexpectedInternalErr(n.logger, "task type for goType is not registered", fmt.Errorf("%T", task))
	}
	if msg, ok := task.(proto.Message); ok {
		cloned := reflect.ValueOf(proto.Clone(msg))
		if cloned.IsValid() && cloned.CanConvert(rt.goType) {
			return cloned.Convert(rt.goType).Interface(), nil
		}
	}
	blob, err := serializeTask(rt, reflect.ValueOf(task))
	if err != nil {
		return nil, err
	}
	value, err := deserializeTask(rt, blob)
	if err != nil {
		return nil, err
	}
	return value.Interface(), nil
}

// ExecuteSpeculativeSideEffectTask runs the handler of a side-effect task returned by [Node.RunMemoryWakeup].
// The handler gets a ref that resolves only while the task's component is still in the tree.
func (n *Node) ExecuteSpeculativeSideEffectTask(
	ctx context.Context,
	executionKey ExecutionKey,
	task SpeculativeTask,
	validate func(NodeBackend, Context, Component) error,
) (retErr error) {
	if engineFromContext(ctx) == nil {
		return serviceerror.NewInternal("no CHASM engine set on context")
	}
	registrableTask, ok := n.registry.taskFor(task.task)
	if !ok || registrableTask.isPureTask {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"ExecuteSpeculativeSideEffectTask called on an unregistered or pure task",
			fmt.Errorf("%T", task.task))
	}

	taskValue := reflect.ValueOf(task.task)
	ref := ComponentRef{
		ExecutionKey:  executionKey,
		archetypeID:   task.archetypeID,
		componentPath: task.path,
		inMemoryNode:  task.node,
		// TaskInvocation attempts start at 1.
		validationFn: makeValidationFn(registrableTask, validate, task.attempt+1, task.attributes, taskValue),
	}

	ctx = NewContextWithOperationIntent(ctx, OperationIntentProgress)

	defer log.CapturePanic(n.logger, &retErr)

	return registrableTask.sideEffectTaskExecuteFn(ctx, ref, task.attributes, task.task)
}

func (n *Node) speculativeTasksEnabled() bool {
	rc, ok := n.registry.ComponentByID(n.ArchetypeID())
	return ok && rc.speculativeOptions != nil && rc.SpeculativeOptions(n.backend.GetNamespaceEntry()).EnableTasks
}

// TransitionDecision describes the engine's actions for a transition.
type TransitionDecision struct {
	// PersistNow requires saving the transition before the update returns.
	PersistNow bool
	// NotifyPollers wakes PollComponent waiters when the transition stays in memory.
	NotifyPollers bool
}

// SpeculativeTransitionDecision returns how the engine handles the current speculative transition.
// Call it after ApplySpeculativeTransition.
func (n *Node) SpeculativeTransitionDecision(ctx context.Context) (TransitionDecision, error) {
	closes, err := n.speculativeTransitionClosesExecution(ctx)
	if err != nil {
		return TransitionDecision{}, err
	}
	return TransitionDecision{
		PersistNow:    closes || n.autoPersistDue(n.backend.Now()),
		NotifyPollers: true,
	}, nil
}

// speculativeTransitionClosesExecution reports whether the root is closed in memory while the
// persisted execution is still open.
func (n *Node) speculativeTransitionClosesExecution(ctx context.Context) (bool, error) {
	if n.backend.IsWorkflow() ||
		n.backend.GetExecutionState().State == enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED {
		return false, nil
	}
	if n.terminated {
		return true, nil
	}
	immutableContext := NewContext(ctx, n)
	rootComponent, err := n.Component(immutableContext, ComponentRef{})
	if err != nil {
		return false, err
	}
	return rootComponent.LifecycleState(immutableContext).IsClosed(), nil
}

// CloseTransactionIfClean closes the transaction without a mutation if it has nothing to persist, e.g. because it only
// read components or only changed ephemeral components. Otherwise it returns false and leaves the transaction open, in
// which case the caller must close it with CloseTransaction, which reuses the values already encoded here. Only the
// tree is checked: the caller must check its own state, including changes the tree made through the backend, such as
// the time-skipping config. This method should only be invoked on the root node.
//
// With verifyOnly, a clean transaction is left open as well, and true is returned. The caller then closes it with
// CloseTransaction, which writes none of the values verified here, so its mutation is what skipping the transaction
// would have dropped.
func (n *Node) CloseTransactionIfClean(verifyOnly bool) (bool, error) {
	// Syncing the structure is repeatable, so CloseTransaction can still be called if the transaction isn't clean.
	if err := n.syncSubComponents(); err != nil {
		return false, err
	}
	if n.hasPendingWrites() {
		return false, nil
	}

	// Return as soon as the transaction is known not to be clean. CloseTransaction encodes the values that weren't
	// encoded here, so stopping early costs no extra encoding.
	var unchangedNodes []*Node
	for _, node := range n.andAllChildren() {
		if node.terminated {
			return false, nil
		}
		if node.valueState < valueStateNeedSerialize {
			continue
		}
		if node.shouldPersist() {
			unchanged, err := node.encodeAndCompareValue()
			if err != nil || !unchanged {
				return false, err
			}
		}
		unchangedNodes = append(unchangedNodes, node)
	}

	if verifyOnly {
		for _, node := range unchangedNodes {
			node.verifiedUnchanged = true
		}
		return true, nil
	}
	for _, node := range unchangedNodes {
		node.setValueState(valueStateSynced)
	}
	n.cleanupTransaction()
	return true, nil
}

// encodeAndCompareValue encodes the node's value for CloseTransaction and reports whether it matches the persisted
// value.
func (n *Node) encodeAndCompareValue() (bool, error) {
	if n.serializedNode.GetMetadata().GetLastUpdateVersionedTransition() == nil {
		// The node was never persisted.
		return false, nil
	}

	switch attributes := n.serializedNode.GetMetadata().GetAttributes().(type) {
	case *persistencespb.ChasmNodeMetadata_ComponentAttributes:
		for field := range n.valueFields() {
			if field.err != nil {
				return false, field.err
			}
			if field.kind != fieldKindData {
				continue
			}
			if field.val.IsNil() {
				return n.serializedNode.GetData() == nil, nil
			}
			return n.encodeAndCompareData(field.val.Interface().(proto.Message))
		}
		return n.serializedNode.GetData() == nil, nil
	case *persistencespb.ChasmNodeMetadata_DataAttributes:
		protoValue, ok := n.value.(proto.Message)
		if !ok {
			return false, serviceerror.NewInternal("only support proto.Message as chasm data")
		}
		if protoValue == nil {
			return n.serializedNode.GetData() == nil, nil
		}
		return n.encodeAndCompareData(protoValue)
	case *persistencespb.ChasmNodeMetadata_CollectionAttributes:
		// Collections have no value. Added and removed items are nodes of their own.
		return true, nil
	case *persistencespb.ChasmNodeMetadata_PointerAttributes:
		path, ok := n.value.([]string)
		return ok && slices.Equal(path, attributes.PointerAttributes.GetNodePath()), nil
	default:
		return false, softassert.UnexpectedInternalErr(n.logger, "unknown node type", nil)
	}
}

func (n *Node) encodeAndCompareData(value proto.Message) (bool, error) {
	blob, err := encodeChasmBlob(value)
	if err != nil {
		return false, err
	}
	n.encodedNodeValue = blob
	return bytes.Equal(blob.GetData(), n.serializedNode.GetData().GetData()), nil
}

func (n *Node) executeImmediatePureTasks() error {

	// We must sync structure before running any tasks here because,
	// those tasks might be for a newly created component which doesn't even have a node yet.
	// And we want to make sure we only run tasks for components that are still part of the tree.
	syncStructure := true
	var err error

	for len(n.immediatePureTasks) != 0 {
		// Create a map in case more immediate pure tasks get
		// added while existing ones are executed.
		immediatePureTasks := n.immediatePureTasks
		n.immediatePureTasks = make(map[any][]taskWithAttributes)

		for component, pureTasks := range immediatePureTasks {
			for _, task := range pureTasks {
				if syncStructure {
					if err := n.syncSubComponents(); err != nil {
						return err
					}
				}

				// The corresponding Node may not be found due to several reasons:
				// 1. This function is executed at the end of a transaction which could contain multiple transitions.
				// So it's possible that a task added for a component in one transition and in a later transition that component get removed.
				// 2. Previous pure task for the node deleted the node itself via a (parent) pointer.
				// This is also why this check is done in the inner for loop.
				taskNode, ok := n.valueToNode[component]
				if !ok {
					break
				}
				if taskNode.ephemeral {
					return taskNode.ephemeralTaskError()
				}

				// Only syncStructure on next iteration if task is executed (the first return value).
				syncStructure, err = taskNode.ExecutePureTask(context.Background(), task.attributes, task.task)
				if err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// closeTransactionHandleRootLifecycleChange syncs the execution state and status
// with the root component's lifecycle state. executionClosed is true only for the
// transaction that closes the execution.
func (n *Node) closeTransactionHandleRootLifecycleChange(
	immutableContext Context,
) (lifecycleChanged bool, executionClosed bool, err error) {
	if n.backend.IsWorkflow() {
		// Workflow manages its lifecycle directly in mutable state.
		return false, false, nil
	}

	if n.valueState != valueStateNeedSerialize {
		return false, false, nil
	}

	if n.backend.GetExecutionState().State == enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED {
		// Already in completed state, no need to update lifecycle state.
		return false, false, nil
	}

	if n.terminated {
		return n.updateRootStateStatus(
			enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		)
	}

	rootComponent, err := n.Component(immutableContext, ComponentRef{})
	if err != nil {
		return false, false, err
	}
	lifecycleState := rootComponent.LifecycleState(immutableContext)

	var newState enumsspb.WorkflowExecutionState
	var newStatus enumspb.WorkflowExecutionStatus
	switch lifecycleState {
	case LifecycleStateRunning, LifecycleStatePaused:
		// Paused is an OPEN state; the execution remains RUNNING from the persistence perspective.
		newState = enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING
		newStatus = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	case LifecycleStateCompleted:
		newState = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
		newStatus = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	case LifecycleStateFailed:
		newState = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
		newStatus = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	default:
		return false, false, softassert.UnexpectedInternalErr(
			n.logger,
			"unknown component lifecycle state",
			fmt.Errorf("%v", lifecycleState))
	}

	return n.updateRootStateStatus(newState, newStatus)
}

// updateRootStateStatus applies the new execution state and status. executionClosed
// reports whether the execution moved to the completed state. Callers only reach this
// when the execution is not already completed.
func (n *Node) updateRootStateStatus(
	state enumsspb.WorkflowExecutionState,
	status enumspb.WorkflowExecutionStatus,
) (lifecycleChanged bool, executionClosed bool, err error) {
	lifecycleChanged, err = n.backend.UpdateWorkflowStateStatus(state, status)
	if err != nil {
		return false, false, err
	}
	return lifecycleChanged, lifecycleChanged && state == enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, nil
}

func (n *Node) closeTransactionForceUpdateVisibility(
	immutableContext Context,
	rootLifecycleChanged bool,
) error {
	if n.deleteAfterClose {
		return nil
	}

	if !rootLifecycleChanged &&
		n.backend.GetExecutionState().State == enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED {
		return nil
	}

	needUpdate := rootLifecycleChanged

	rootComponent, err := n.Component(immutableContext, ComponentRef{})
	if err != nil {
		return err
	}

	saProvider, ok := rootComponent.(VisibilitySearchAttributesProvider)
	if ok {
		saSlice := saProvider.SearchAttributes(immutableContext)
		newSA := searchAttributeKeyValuesToMap(saSlice)
		if !maps.EqualFunc(n.currentSA, newSA, isVisibilityValueEqual) {
			needUpdate = true
		}
		n.currentSA = newSA
	}

	memoProvider, ok := rootComponent.(VisibilityMemoProvider)
	if ok {
		newMemo := memoProvider.Memo(immutableContext)
		if !proto.Equal(n.currentMemo, newMemo) {
			needUpdate = true
		}
		n.currentMemo = proto.Clone(newMemo)
	}

	if !needUpdate {
		return nil
	}

	var visibilityNode *Node
	for _, child := range n.children {
		if !child.isComponent() {
			continue
		}

		if child.valueState == valueStateNeedSerialize {
			if rc, ok := n.registry.componentFor(child.value); ok && rc.fqType() == visibilityComponentType {
				visibilityNode = child
				break
			}
		} else if child.serializedNode.Metadata.GetComponentAttributes().TypeId == visibilityComponentTypeID {
			visibilityNode = child
			break
		}
	}

	if visibilityNode == nil {
		return nil
	}

	visComponent, err := visibilityNode.Component(immutableContext, ComponentRef{})
	if err != nil {
		return err
	}

	visibility, ok := visComponent.(*Visibility)
	if !ok {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"expected visibility component for component type",
			fmt.Errorf("type: %s, but got %T", visibilityComponentType, visComponent))
	}

	// Generate a task and mark the node as dirty.
	//
	// NOTE: generateTask() will create a new logical task for the visibility component. But it also
	// invalidates all previous logical tasks at the end of the transaction, and only one physical task
	// will be created in the visibility queue.
	mutableContext := NewMutableContext(context.TODO(), n)
	visibility.generateTask(mutableContext)
	visibilityNode.setValueState(valueStateNeedSerialize)

	// We don't need to sync tree structure here for the visiblity node because we only generated a task without
	// changing any component fields.
	return nil
}

func (n *Node) closeTransactionSerializeNodes() error {
	skipPersistenceIfClean := n.backend.ChasmSkipPersistenceEnabled()
	for nodePath, node := range n.andAllChildren() {
		if node.valueState > valueStateNeedSerialize {
			return serviceerror.NewInternalf("invalid valueState for serializing: %v", node.valueState)
		}

		if node.valueState < valueStateNeedSerialize {
			continue
		}

		if !node.shouldPersist() || node.verifiedUnchanged {
			// The in-memory value is the only copy of the node, or CloseTransactionIfClean verified that the
			// persisted value matches it.
			node.setValueState(valueStateSynced)
			continue
		}

		encodedPath, err := node.getEncodedPath()
		if err != nil {
			return err
		}

		// Skip writing nodes whose serialized content hasn't changed. A nil
		// LastUpdateVersionedTransition means the node is brand new and must be written.
		// prevData captures the pre-serialize blob pointer; serialize() allocates a new
		// blob, leaving prevData pointing at the original for comparison.
		prevVersionedTransition := common.CloneProto(
			node.serializedNode.GetMetadata().GetLastUpdateVersionedTransition(),
		)
		skipIfClean := skipPersistenceIfClean &&
			(node.isComponent() || node.isData() || node.isMap()) &&
			prevVersionedTransition != nil &&
			!node.hasNewTransactionSideEffects()
		var prevData *commonpb.DataBlob
		if skipIfClean {
			prevData = node.serializedNode.Data
		}

		if err := node.serialize(); err != nil {
			return err
		}

		// Data bytes unchanged: revert the versioned transition bump and skip persistence.
		if skipIfClean && bytes.Equal(prevData.GetData(), node.serializedNode.Data.GetData()) {
			node.serializedNode.GetMetadata().LastUpdateVersionedTransition = prevVersionedTransition
			continue
		}

		// A root persisted for the first time may have been synthesized while loading an execution with
		// no CHASM nodes, before the backend's current version was known. Stamp its creation with the
		// transition that actually persists it.
		if node.parent == nil && prevVersionedTransition == nil {
			node.serializedNode.GetMetadata().InitialVersionedTransition = common.CloneProto(
				node.serializedNode.GetMetadata().GetLastUpdateVersionedTransition(),
			)
		}

		if componentAttr := node.serializedNode.GetMetadata().GetComponentAttributes(); componentAttr != nil &&
			componentAttr.TypeId == visibilityComponentTypeID &&
			len(nodePath) != 1 {
			return softassert.UnexpectedInternalErr(
				n.logger,
				"CHASM visibility component must be immediate child of the root node",
				fmt.Errorf("found at path %s", nodePath))
		}

		n.mutation.UpdatedNodes[encodedPath] = node.serializedNode
		// DeletedNodes map is populated when syncing tree structure. However, since we may sync tree structure
		// multiple times in one transaction, if node at the same path was previously deleted, have structure synced,
		// then get re-created, the same encoded path will exists in both UpdatedNodes and DeletedNodes maps.
		//
		// The node at this encoded path exists after serialization,
		// remove it from the DeletedNodes map.
		delete(n.mutation.DeletedNodes, encodedPath)
	}

	return nil
}

// closeTransactionUpdateComponentTasks removes invalid logical tasks and adds pending logical tasks.
// It does not generate physical tasks; FinishCloseTransaction calls closeTransactionGeneratePhysicalTasks.
func (n *Node) closeTransactionUpdateComponentTasks(
	nextVersionedTransition *persistencespb.VersionedTransition,
) error {
	taskOffset := int64(1)
	taskValidationContext := NewContext(NewContextWithOperationIntent(context.Background(), OperationIntentProgress), n)

	for _, node := range n.andAllChildren() {
		// no-op if node is not a component
		componentAttr := node.serializedNode.Metadata.GetComponentAttributes()
		if componentAttr == nil {
			continue
		}

		if node.ephemeral {
			if len(n.newTasks[node.value]) > 0 {
				return node.ephemeralTaskError()
			}
			continue
		}

		// First update component logical tasks.

		// Even if a node is not touched in this transaction, its task can still become invalid due to, e.g.
		// - child component state update
		// - parent component closing (access rule)
		// - a pointer field pointing to an updated component (pointers are ancestors-only)
		// markSubtreeDirty propagates to both ancestors and descendants at mutation time,
		// so we skip validation only for nodes with no dirty node anywhere in their lineage.
		if node.subtreeIsDirty {
			// Ensure this node's component value is hydrated before cleaning up tasks.
			if err := node.prepareComponentValue(taskValidationContext); err != nil {
				return err
			}

			cleanedUp, err := node.closeTransactionCleanupInvalidTasks(taskValidationContext)
			if err != nil {
				return err
			}

			if cleanedUp || n.speculativeTaskRemovals[node] {
				if err := n.markMetadataUpdated(node); err != nil {
					return err
				}
			}
		}

		// The conditions excludes replication logic (applyMutation/Snapshot) which sets
		// valueState to valueStateNeedDeserialize.
		//
		// Do NOT use condition node.valueState == valueStateNeedSerialize.
		// This method is called after the closeTransactionSerializeNodes which sets valueState
		// to valueStateSynced.
		if transitionhistory.Compare(
			node.serializedNode.GetMetadata().LastUpdateVersionedTransition,
			nextVersionedTransition,
		) == 0 && node.valueState != valueStateNeedDeserialize {
			if err := node.closeTransactionHandleNewTasks(
				nextVersionedTransition,
				taskValidationContext,
				&taskOffset,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

// closeTransactionGeneratePhysicalTasks generates physical tasks for pending logical tasks.
// The reverse scan of side-effect tasks assumes that all tasks preceding the first created task
// are also created.
func (n *Node) closeTransactionGeneratePhysicalTasks() error {
	archetypeID := n.ArchetypeID()

	var firstPureTask *persistencespb.ChasmComponentAttributes_Task
	var firstPureTaskNode *Node

	// Keyed by task type ID and aggregated across the whole execution. Stays nil unless a
	// type opted in.
	var taskCounts map[uint32]int

	for nodePath, node := range n.andAllChildren() {
		// no-op if node is not a component
		componentAttr := node.serializedNode.Metadata.GetComponentAttributes()
		if componentAttr == nil {
			continue
		}

		// Invalid tasks are removed and new tasks added by this point, so counts are final.
		taskCounts = n.countLogicalTasks(componentAttr, taskCounts)

		sideEffectTasks := componentAttr.GetSideEffectTasks()
		for _, sideEffectTask := range slices.Backward(sideEffectTasks) {
			if sideEffectTask.PhysicalTaskStatus == physicalTaskStatusCreated {
				break
			}

			node.closeTransactionGeneratePhysicalSideEffectTask(
				sideEffectTask,
				nodePath,
				archetypeID,
			)
		}

		// Find the first pure task in the entire tree,
		// regardless if the pure task is newly added or existing.
		pureTasks := componentAttr.GetPureTasks()
		if len(pureTasks) == 0 {
			continue
		}

		if firstPureTask == nil ||
			comparePureTasks(pureTasks[0], firstPureTask) < 0 {
			firstPureTask = pureTasks[0]
			firstPureTaskNode = node
		}
	}

	n.emitLogicalTaskCountMetrics(taskCounts, archetypeID)

	// TODO: We cannot simply assert that all tasks in n.nodeBase.newTasks are processed.
	// That should be the case when only one transition for each transaction.
	// However, when processing pure tasks, we run multiple pure tasks, thus multiple transitions
	// in one transaction. This means it's possible that task generated for a component in the first
	// task, and that component get deleted by the second task.

	return n.closeTransactionGeneratePhysicalPureTask(
		firstPureTask,
		firstPureTaskNode,
		archetypeID,
	)
}

// countLogicalTasks adds componentAttr's logical task counts, keyed by task type ID, into
// counts, tracking only task types opted into the task count metrics, and returns the
// possibly reallocated map.
func (n *Node) countLogicalTasks(
	componentAttr *persistencespb.ChasmComponentAttributes,
	counts map[uint32]int,
) map[uint32]int {
	if _, ok := n.registry.taskCountMetricComponentIDs[componentAttr.GetTypeId()]; !ok {
		return counts
	}

	for _, componentTasks := range [2][]*persistencespb.ChasmComponentAttributes_Task{
		componentAttr.GetPureTasks(),
		componentAttr.GetSideEffectTasks(),
	} {
		for _, componentTask := range componentTasks {
			registrableTask, ok := n.registry.TaskByID(componentTask.GetTypeId())
			if !ok || !registrableTask.taskCountMetricEnabled() {
				continue
			}
			if counts == nil {
				counts = make(map[uint32]int)
			}
			counts[componentTask.GetTypeId()]++
		}
	}

	return counts
}

// emitLogicalTaskCountMetrics records the task count metrics for each task type over threshold.
func (n *Node) emitLogicalTaskCountMetrics(
	counts map[uint32]int,
	archetypeID ArchetypeID,
) {
	if len(counts) == 0 {
		return
	}

	// Allocated on the first breach only.
	var metricsHandler metrics.Handler

	for taskTypeID, count := range counts {
		registrableTask, ok := n.registry.TaskByID(taskTypeID)
		if !ok {
			continue
		}
		taskFqn := registrableTask.fqType()
		threshold := registrableTask.resolveTaskCountMetricThreshold(
			n.backend.ChasmLogicalTaskCountAlertThreshold(taskFqn),
		)
		if threshold <= 0 || count <= threshold {
			continue
		}
		if metricsHandler == nil {
			archetypeTag := metrics.ArchetypeTag("")
			if name, ok := n.registry.ArchetypeDisplayName(archetypeID); ok {
				archetypeTag = metrics.ArchetypeTag(name)
			}
			metricsHandler = n.metricsHandler.WithTags(archetypeTag)
		}

		taskTypeTag := metrics.ChasmTaskTypeTag(taskFqn)
		metrics.ChasmLogicalTaskCount.With(metricsHandler).Record(int64(count), taskTypeTag)
		metrics.ChasmLogicalTaskCountExceeded.With(metricsHandler).Record(1, taskTypeTag)
	}
}

func (n *Node) deserializeComponentTask(
	componentTask *persistencespb.ChasmComponentAttributes_Task,
) (any, error) {
	registableTask, ok := n.registry.TaskByID(componentTask.TypeId)
	if !ok {
		return nil, softassert.UnexpectedInternalErr(
			n.logger,
			"unknown task type id",
			fmt.Errorf("%d", componentTask.TypeId))
	}

	taskValue, err := n.deserializeTaskWithCache(registableTask, componentTask.Data)
	if err != nil {
		return nil, err
	}

	return taskValue.Interface(), nil
}

// validateTask runs taskInstance's registered validation handler.
// This method assumes component value is already hydrated.
func (n *Node) validateTask(
	validateContext Context,
	taskInvocation TaskInvocation,
	taskInstance any,
) (_ bool, retErr error) {
	registableTask, ok := n.registry.taskFor(taskInstance)
	if !ok {
		return false, softassert.UnexpectedInternalErr(
			n.logger,
			"task type for goType is not registered",
			fmt.Errorf("%T", taskInstance))
	}

	// checkPaused=true: a single ancestor walk invalidates tasks for both
	// closed ancestors and paused components (self or non-detached ancestor).
	if err := n.validateAccess(validateContext, true); err != nil {
		if errors.Is(err, errAccessCheckFailed) {
			return false, nil
		}
		return false, err
	}

	defer log.CapturePanic(n.logger, &retErr)

	return registableTask.validateFn(
		validateContext,
		n.value,
		taskInvocation,
		taskInstance,
		n.registry,
	)
}

func (n *Node) validatePersistedTask(ctx Context, task *persistencespb.ChasmComponentAttributes_Task) (bool, error) {
	instance, err := n.deserializeComponentTask(task)
	if err != nil {
		return false, err
	}
	return n.validateTask(ctx, TaskInvocation{TaskAttributes: TaskAttributes{
		ScheduledTime: task.GetScheduledTime().AsTime(),
		Destination:   task.GetDestination(),
	}}, instance)
}

func (n *Node) closeTransactionCleanupInvalidTasks(validateContext Context) (bool, error) {
	// Validate existing tasks and remove invalid ones.
	var validationErr error
	cleanedUp := false
	deleteFunc := func(existingTask *persistencespb.ChasmComponentAttributes_Task) bool {
		valid, err := n.validatePersistedTask(validateContext, existingTask)
		if err != nil {
			validationErr = err
			return false
		}
		if !valid {
			cleanedUp = true
			delete(n.taskValueCache, existingTask.Data)
		}
		return !valid
	}

	componentAttr := n.serializedNode.Metadata.GetComponentAttributes()
	componentAttr.SideEffectTasks = slices.DeleteFunc(componentAttr.SideEffectTasks, deleteFunc)
	if validationErr != nil {
		return false, validationErr
	}
	componentAttr.PureTasks = slices.DeleteFunc(componentAttr.PureTasks, deleteFunc)
	if validationErr != nil {
		return false, validationErr
	}
	return cleanedUp, nil
}

// applySingletonMode enforces singleton semantics for tasks registered with [WithSingletonTask].
// It is called after task validation, so only valid new tasks reach this point.
// Returns true if the new task should be skipped (SingletonTaskModeIgnore with existing task).
func (n *Node) applySingletonMode(
	rt *RegistrableTask,
	taskList *[]*persistencespb.ChasmComponentAttributes_Task,
) (skip bool) {
	if rt.singletonMode == 0 {
		return false
	}

	idx := singletonTaskIndex(*taskList, rt)
	if idx == -1 {
		return false
	}

	switch rt.singletonMode {
	case SingletonTaskModeReplace:
		n.removeLogicalTask(taskList, idx)
		return false
	case SingletonTaskModeIgnore:
		return true
	default:
		return false
	}
}

func singletonTaskIndex(taskList []*persistencespb.ChasmComponentAttributes_Task, rt *RegistrableTask) int {
	return slices.IndexFunc(taskList, func(task *persistencespb.ChasmComponentAttributes_Task) bool {
		return task.GetTypeId() == rt.taskTypeID
	})
}

func (n *Node) removeLogicalTask(taskList *[]*persistencespb.ChasmComponentAttributes_Task, index int) {
	delete(n.taskValueCache, (*taskList)[index].GetData())
	*taskList = slices.Delete(*taskList, index, index+1)
}

func (n *Node) ephemeralTaskError() error {
	return softassert.UnexpectedInternalErr(n.logger, "tasks can't be added to ephemeral components", fmt.Errorf("node %s", n.nodeName))
}

func (n *Node) validateNewTask(ctx Context, task taskWithAttributes) (bool, error) {
	if !task.attributes.IsValid() {
		return false, softassert.UnexpectedInternalErr(
			n.logger,
			"task attributes cannot have both destination and scheduled specified",
			fmt.Errorf("attributes: %v", task.attributes))
	}
	return n.validateTask(ctx, TaskInvocation{TaskAttributes: task.attributes}, task.task)
}

func (n *Node) closeTransactionHandleNewTasks(
	nextVersionedTransition *persistencespb.VersionedTransition,
	validateContext Context,
	taskOffset *int64,
) error {
	newTasks, ok := n.newTasks[n.value]
	if !ok {
		return nil
	}

	componentAttr := n.serializedNode.Metadata.GetComponentAttributes()
	sortPureTasks := false

	for _, newTask := range newTasks {
		valid, err := n.validateNewTask(validateContext, newTask)
		if err != nil {
			return err
		}
		if !valid {
			continue
		}

		registrableTask, ok := n.registry.taskFor(newTask.task)
		if !ok {
			return softassert.UnexpectedInternalErr(
				n.logger,
				"task type is not registered",
				fmt.Errorf("%s", reflect.TypeOf(newTask.task).String()))
		}

		taskBlob, err := n.serializeTaskWithCache(registrableTask, reflect.ValueOf(newTask.task))
		if err != nil {
			return err
		}

		componentTask := &persistencespb.ChasmComponentAttributes_Task{
			TypeId:                    registrableTask.taskTypeID,
			Destination:               newTask.attributes.Destination,
			ScheduledTime:             timestamppb.New(newTask.attributes.ScheduledTime),
			Data:                      taskBlob,
			VersionedTransition:       nextVersionedTransition,
			VersionedTransitionOffset: *taskOffset,
			PhysicalTaskStatus:        physicalTaskStatusNone,
		}

		if registrableTask.isPureTask {
			if skip := n.applySingletonMode(registrableTask, &componentAttr.PureTasks); skip {
				continue
			}
			componentAttr.PureTasks = append(componentAttr.PureTasks, componentTask)
			sortPureTasks = true
		} else {
			if skip := n.applySingletonMode(registrableTask, &componentAttr.SideEffectTasks); skip {
				continue
			}
			componentAttr.SideEffectTasks = append(componentAttr.SideEffectTasks, componentTask)
		}

		*taskOffset++
	}

	if sortPureTasks {
		// pure tasks are sorted by scheduled time.
		slices.SortFunc(componentAttr.PureTasks, comparePureTasks)
	}

	return nil
}

func (n *Node) closeTransactionGeneratePhysicalSideEffectTask(
	sideEffectTask *persistencespb.ChasmComponentAttributes_Task,
	nodePath []string,
	archetypeID ArchetypeID,
) {
	n.backend.AddTasks(&tasks.ChasmTask{
		WorkflowKey:         n.backend.GetWorkflowKey(),
		VisibilityTimestamp: sideEffectTask.ScheduledTime.AsTime(),
		Destination:         sideEffectTask.Destination,
		Category:            taskCategory(sideEffectTask),
		Info: &persistencespb.ChasmTaskInfo{
			ComponentInitialVersionedTransition:    n.serializedNode.Metadata.InitialVersionedTransition,
			ComponentLastUpdateVersionedTransition: n.serializedNode.Metadata.LastUpdateVersionedTransition,
			Path:                                   nodePath,
			TypeId:                                 sideEffectTask.TypeId,
			Data:                                   sideEffectTask.Data,
			ArchetypeId:                            archetypeID,
			TaskVersionedTransition:                sideEffectTask.VersionedTransition,
			TaskVersionedTransitionOffset:          sideEffectTask.VersionedTransitionOffset,
		},
	})
	sideEffectTask.PhysicalTaskStatus = physicalTaskStatusCreated
}

func (n *Node) closeTransactionGeneratePhysicalPureTask(
	firstPureTask *persistencespb.ChasmComponentAttributes_Task,
	firstTaskNode *Node,
	archetypeID ArchetypeID,
) error {
	if firstPureTask == nil {
		n.backend.DeletePhysicalCHASMPureTasks(tasks.MaximumKey.FireTime)
		return nil
	}

	firstPureTaskScheduledTime := firstPureTask.ScheduledTime.AsTime()
	n.backend.DeletePhysicalCHASMPureTasks(firstPureTaskScheduledTime)

	if firstPureTask.PhysicalTaskStatus == physicalTaskStatusCreated {
		return nil
	}

	n.backend.AddTasks(&tasks.ChasmTaskPure{
		WorkflowKey:         n.backend.GetWorkflowKey(),
		VisibilityTimestamp: firstPureTaskScheduledTime,
		ArchetypeID:         archetypeID,
	})

	// We need to persist the task status change as well, so add the node
	// to the list of updated nodes.
	// However, since task status is a cluster local field, we don't really
	// update LastUpdateVersionedTransition for this node, and the change won't be replicated.
	firstPureTask.PhysicalTaskStatus = physicalTaskStatusCreated
	encodedPath, err := firstTaskNode.getEncodedPath()
	if err != nil {
		return err
	}
	n.systemMutation.UpdatedNodes[encodedPath] = firstTaskNode.serializedNode
	return nil
}

// resolveDeferredPointers resolves all deferred pointers in the tree.
// Returns error if any deferred pointer cannot be resolved, as deferred pointers
// cannot be persisted after transaction close.
func (n *Node) resolveDeferredPointers() error {
	for _, node := range n.andAllChildren() {
		if node.value == nil || !node.isComponent() {
			continue
		}

		for field := range node.valueFields() {
			if field.err != nil {
				return field.err
			}

			if field.kind != fieldKindSubField {
				continue
			}

			internalV := field.val.FieldByName(internalFieldName)
			internal, _ := internalV.Interface().(fieldInternal) //nolint:revive

			if internal.fieldType() == fieldTypeDeferredPointer && internal.value() != nil {
				// Must resolve the deferred pointer or fail the transaction.
				var resolvedPath []string
				var err error

				switch value := internal.value().(type) {
				case Component:
					resolvedPath, err = n.componentNodePath(value)
					if err == nil {
						targetNode := n.valueToNode[value]
						if !targetNode.isAncestorOf(node) {
							err = fmt.Errorf(
								"pointer target is not an ancestor of component at path %v",
								node.path(),
							)
						}
					}
				case proto.Message:
					resolvedPath, err = n.dataNodePath(value)
					// Component pointers target ancestors, so only data pointers can outlive an ephemeral target.
					if err == nil && n.valueToNode[value].ephemeral && !internal.node.ephemeral {
						err = fmt.Errorf(
							"pointer at path %v targets ephemeral data at path %v",
							internal.node.path(),
							resolvedPath,
						)
					}
				default:
					err = softassert.UnexpectedInternalErr(
						n.logger,
						"unable to create a deferred pointer for values of type",
						fmt.Errorf("%T", value))
				}
				if err != nil {
					return softassert.UnexpectedInternalErr(
						n.logger,
						"failed to resolve deferred pointer during transaction close",
						err)
				}

				// Update the field to be a regular pointer, reusing the existing serializedNode,
				// and update the serializedNode's value.
				newInternal := newFieldInternalWithValue(fieldTypePointer, resolvedPath)
				newInternal.node = internal.node
				newInternal.node.setValue(resolvedPath)
				internalV.Set(reflect.ValueOf(newInternal))
			}
		}
	}
	return nil
}

// andAllChildren returns a sequence of all nodes in the tree starting from n, including n itself.
// The sequence is depth-first, pre-order traversal.
func (n *Node) andAllChildren() iter.Seq2[[]string, *Node] {
	return func(yield func([]string, *Node) bool) {
		var walk func([]string, *Node) bool
		walk = func(path []string, node *Node) bool {
			if node == nil {
				return true
			}
			if !yield(path, node) {
				return false
			}
			for _, child := range node.children {
				childPath := make([]string, len(path)+1)
				copy(childPath, path)
				childPath[len(path)] = child.nodeName
				if !walk(childPath, child) {
					return false
				}
			}
			return true
		}
		walk(nil, n)
	}
}

func (n *Node) cleanupTransaction() {
	n.clearTransactionState()
	// The shard's in-memory queue retains timer tasks even when the mutable state is discarded.
	// Cancel them on both success and failure. Scheduled fire times may also use an old time-skipping offset.
	n.backend.CancelChasmMemoryTimers()

	// Reset per-node transaction state on all nodes in the tree.
	for _, node := range n.andAllChildren() {
		node.subtreeIsDirty = false
		node.encodedNodeValue = nil
		node.verifiedUnchanged = false
	}
}

func newTransactionState() transactionState {
	return transactionState{
		mutation: NodesMutation{
			UpdatedNodes: make(map[string]*persistencespb.ChasmNode),
			DeletedNodes: make(map[string]struct{}),
		},
		systemMutation: NodesMutation{
			UpdatedNodes: make(map[string]*persistencespb.ChasmNode),
			DeletedNodes: make(map[string]struct{}),
		},
		newTasks:            make(map[any][]taskWithAttributes),
		immediatePureTasks:  make(map[any][]taskWithAttributes),
		pendingRequestLinks: make(map[any]map[string][]*commonpb.Link),
		pendingUserMetadata: make(map[any]*sdkpb.UserMetadata),
	}
}

// clearTransactionState clears the transaction state for the next transaction. Maps that are usually empty are reused.
func (s *transactionState) clearTransactionState() {
	s.mutation = NodesMutation{
		UpdatedNodes: make(map[string]*persistencespb.ChasmNode),
		DeletedNodes: make(map[string]struct{}),
	}
	if len(s.systemMutation.UpdatedNodes) != 0 {
		s.systemMutation.UpdatedNodes = make(map[string]*persistencespb.ChasmNode)
	}
	if len(s.systemMutation.DeletedNodes) != 0 {
		s.systemMutation.DeletedNodes = make(map[string]struct{})
	}

	s.newTasks = make(map[any][]taskWithAttributes)
	s.speculativeTaskRemovals = nil
	if len(s.immediatePureTasks) != 0 {
		// immediatePureTasks should already be empty after executeImmediatePureTasks() unless there's an error.
		s.immediatePureTasks = make(map[any][]taskWithAttributes)
	}
	if len(s.pendingRequestLinks) != 0 {
		s.pendingRequestLinks = make(map[any]map[string][]*commonpb.Link)
	}
	if len(s.pendingUserMetadata) != 0 {
		s.pendingUserMetadata = make(map[any]*sdkpb.UserMetadata)
	}

	s.preparedCloseTransaction = nil
	s.needsPointerResolution = false
	s.totalTimeSkippedUpdatedInPassive = false
	s.needsTimeSkippingTaskRegenForWorkflows = false
	s.speculativeTransitionPending = false
	s.speculativeTransitionFailoverVersion = 0
	s.autoPersistDeadline = time.Time{}
}

// hasPendingWrites reports whether the transaction has anything to persist other than changed node values.
func (s *transactionState) hasPendingWrites() bool {
	return len(s.mutation.UpdatedNodes) != 0 ||
		len(s.mutation.DeletedNodes) != 0 ||
		len(s.systemMutation.UpdatedNodes) != 0 ||
		len(s.systemMutation.DeletedNodes) != 0 ||
		len(s.newTasks) != 0 ||
		len(s.speculativeTaskRemovals) != 0 ||
		len(s.immediatePureTasks) != 0 ||
		len(s.pendingRequestLinks) != 0 ||
		len(s.pendingUserMetadata) != 0 ||
		s.preparedCloseTransaction != nil ||
		s.needsPointerResolution ||
		s.totalTimeSkippedUpdatedInPassive ||
		s.needsTimeSkippingTaskRegenForWorkflows ||
		s.speculativeTransitionPending
}

// Snapshot returns all nodes in the tree that have been modified after the given min versioned transition.
// A nil exclusiveMinVT will be treated as the same as the zero versioned transition and returns all nodes in the tree.
// This method should only be invoked on root CHASM node when IsDirty() is false.
func (n *Node) Snapshot(
	exclusiveMinVT *persistencespb.VersionedTransition,
) NodesSnapshot {
	if !softassert.That(n.logger, n.parent == nil, "chasm.Snapshot() should only be called on the root node") {
		panic(fmt.Sprintf("chasm.Snapshot() called on child node: %+v", n))
	}

	// TODO: add assertion on IsDirty() once implemented

	nodes := make(map[string]*persistencespb.ChasmNode)
	n.snapshotInternal(exclusiveMinVT, nodes)

	return NodesSnapshot{
		Nodes: nodes,
	}
}

func (n *Node) snapshotInternal(
	exclusiveMinVT *persistencespb.VersionedTransition,
	nodes map[string]*persistencespb.ChasmNode,
) {
	if n == nil || !n.shouldPersist() {
		return
	}

	if transitionhistory.Compare(n.serializedNode.Metadata.LastUpdateVersionedTransition, exclusiveMinVT) > 0 {
		encodedPath, err := n.getEncodedPath()
		if !softassert.That(n.logger, err == nil, "chasm path encoding should always succeed on clean tree") {
			panic(fmt.Sprintf("failed to encode chasm path on clean tree: %v", err))
		}
		nodes[encodedPath] = n.serializedNode
	}

	for _, childNode := range n.children {
		childNode.snapshotInternal(
			exclusiveMinVT,
			nodes,
		)
	}
}

// PartitionedSnapshot returns the tree's state split into two parts:
//   - A NodesSnapshot with cluster-local fields (physical task statuses) zeroed, safe to
//     upload to object storage or replicate to another cluster.
//   - A ChasmLocalState capturing the extracted cluster-local fields, keyed by encoded
//     node path. Only nodes that carry such metadata are present.
//
// The returned snapshot has the same node keys as Snapshot would: PartitionedSnapshot only
// zeroes field values, it never adds or removes nodes. The live in-memory tree is left
// untouched: nodes whose cluster-local fields are zeroed are deep-copied first, since
// Snapshot returns the tree's live node references.
//
// The returned ChasmLocalState has an empty Nodes map when no node carries cluster-local
// fields; MergeClusterLocalState treats an empty (or nil) state as a no-op.
func (n *Node) PartitionedSnapshot(
	exclusiveMinVT *persistencespb.VersionedTransition,
) (NodesSnapshot, *persistencespb.ChasmLocalState) {
	snapshot := n.Snapshot(exclusiveMinVT)
	localState := &persistencespb.ChasmLocalState{
		Nodes: make(map[string]*persistencespb.ChasmNodeLocalState),
	}
	for path, node := range snapshot.Nodes {
		componentAttr := node.GetMetadata().GetComponentAttributes()
		if componentAttr == nil {
			continue
		}
		if len(componentAttr.SideEffectTasks)+len(componentAttr.PureTasks) == 0 {
			continue
		}
		// Deep-copy only the metadata (where physical task statuses live); the Data payload is
		// read-only in a snapshot, so share its pointer rather than copying component payloads.
		clean := &persistencespb.ChasmNode{Metadata: proto.CloneOf(node.GetMetadata()), Data: node.GetData()}
		cleanAttr := clean.GetMetadata().GetComponentAttributes()
		localState.Nodes[path] = &persistencespb.ChasmNodeLocalState{
			SideEffectTaskStatuses: extractAndZeroTaskStatuses(cleanAttr.SideEffectTasks),
			PureTaskStatuses:       extractAndZeroTaskStatuses(cleanAttr.PureTasks),
		}
		snapshot.Nodes[path] = clean
	}
	return snapshot, localState
}

// extractAndZeroTaskStatuses records each task's physical task status in order and zeroes
// it in place. The caller must pass tasks from a node copy, not the live tree.
func extractAndZeroTaskStatuses(taskList []*persistencespb.ChasmComponentAttributes_Task) []int32 {
	if len(taskList) == 0 {
		return nil
	}
	statuses := make([]int32, len(taskList))
	for i, t := range taskList {
		statuses[i] = t.PhysicalTaskStatus
		t.PhysicalTaskStatus = physicalTaskStatusNone
	}
	return statuses
}

// ClusterLocalStateMergeResult reports, per direction, how many nodes had a task/status count
// mismatch during MergeClusterLocalState. The two directions differ in significance, so they are
// tracked separately rather than as a single count.
type ClusterLocalStateMergeResult struct {
	// NodesWithUncoveredTasks counts nodes that had more tasks than stored statuses. The extra
	// tasks keep their zeroed status (physicalTaskStatusNone) and get a physical task created on
	// the next transaction. Benign and self-healing — typically the writer's captured state was
	// slightly behind the authoritative snapshot.
	NodesWithUncoveredTasks int
	// NodesWithExtraStatuses counts nodes that had more stored statuses than tasks. The surplus
	// statuses have no task to apply to and are dropped. Suspicious: the stored state referenced
	// tasks absent from the authoritative snapshot, which can indicate cluster divergence (e.g.
	// split-brain). Detecting and resolving true divergence belongs to the replication conflict
	// path; this count is a diagnostic signal, not the resolution.
	NodesWithExtraStatuses int
}

// MergeClusterLocalState restores cluster-local metadata into the snapshot, inverting the
// extraction performed by PartitionedSnapshot. Nodes present in both the snapshot and the
// state are updated; nodes in the state but not the snapshot are silently skipped (the node
// may have been deleted). Statuses are matched to tasks by position; a length mismatch applies
// only the overlapping prefix. It returns per-direction counts of nodes whose status count didn't
// match the task count (see ClusterLocalStateMergeResult), so callers can react to a (usually
// stale-data) merge and escalate the suspicious direction.
//
// The merge performs no version/ordering checks; callers must apply it only against a final local
// tree (e.g. defer until the execution is completed and its close version has caught up to the
// source), so a length mismatch signals real divergence rather than normal replication lag.
func (s *NodesSnapshot) MergeClusterLocalState(state *persistencespb.ChasmLocalState) ClusterLocalStateMergeResult {
	var result ClusterLocalStateMergeResult
	for path, nodeState := range state.GetNodes() {
		node, ok := s.Nodes[path]
		if !ok {
			continue
		}
		componentAttr := node.GetMetadata().GetComponentAttributes()
		if componentAttr == nil {
			continue
		}
		seDiff := mergeTaskStatuses(componentAttr.SideEffectTasks, nodeState.GetSideEffectTaskStatuses())
		pureDiff := mergeTaskStatuses(componentAttr.PureTasks, nodeState.GetPureTaskStatuses())
		if seDiff > 0 || pureDiff > 0 {
			result.NodesWithUncoveredTasks++
		}
		if seDiff < 0 || pureDiff < 0 {
			result.NodesWithExtraStatuses++
		}
	}
	return result
}

// mergeTaskStatuses applies statuses to tasks by position and returns len(taskList) - len(statuses)
// (>0: extra tasks left zeroed; <0: surplus statuses dropped).
func mergeTaskStatuses(taskList []*persistencespb.ChasmComponentAttributes_Task, statuses []int32) int {
	for i := 0; i < len(taskList) && i < len(statuses); i++ {
		taskList[i].PhysicalTaskStatus = statuses[i]
	}
	return len(taskList) - len(statuses)
}

// ApplySystemMutation should only used by internal persistence layer logic to force apply
// cluster specific chasm tree changes.
// DO NOT USE if you don't know why this method is introduced.
func (n *Node) ApplySystemMutation(
	mutation NodesMutation,
) error {
	if err := n.applyDeletions(mutation.DeletedNodes, true); err != nil {
		return err
	}

	return n.applyUpdates(mutation.UpdatedNodes, true)
}

// ApplyMutation is used by replication stack to apply node
// mutations from the source cluster.
//
// NOTE: It will be an error if UpdatedNodes and DeletedNodes have overlapping keys,
// as the CHASM tree does not have enough information to tell if the deletion happens
// before or after the update.
func (n *Node) ApplyMutation(
	mutation NodesMutation,
) error {
	if err := n.applyDeletions(mutation.DeletedNodes, false); err != nil {
		return err
	}

	if err := n.applyUpdates(mutation.UpdatedNodes, false); err != nil {
		return err
	}

	// For replication case, we only update the search attributes and memo
	// but not force updating the visibility component itself to generate a task.
	//
	// This is because the visibility component is already force updated in the active
	// cluster and that forced update will be replicated as well. Standby cluster
	// only needs to track the current SA and memo to prevent generating an unnecessary
	// visibility component update & task if there is a failover.
	//
	// TODO: combine this with the logic in CloseTransactionForceUpdateVisibility
	// right that force update logic only applies to the active cluster.
	immutableContext := NewContext(context.TODO(), n)
	rootComponent, err := n.root().Component(immutableContext, ComponentRef{})
	if err != nil {
		return err
	}
	saProvider, ok := rootComponent.(VisibilitySearchAttributesProvider)
	if ok {
		saSlice := saProvider.SearchAttributes(immutableContext)
		n.currentSA = searchAttributeKeyValuesToMap(saSlice)
	}
	memoProvider, ok := rootComponent.(VisibilityMemoProvider)
	if ok {
		n.currentMemo = proto.Clone(memoProvider.Memo(immutableContext))
	}

	return nil
}

// ApplySnapshot is used by replication stack to apply node
// snapshot from the source cluster.
//
// If we simply substituting the entire CHASM tree, we will be
// forced to close the transaction as snapshot and potentially
// write extra data to persistence.
// This method will instead figure out the mutations needed to
// bring the current tree to the be the same as the snapshot,
// thus allowing us to close the transaction as mutation.
func (n *Node) ApplySnapshot(
	incomingSnapshot NodesSnapshot,
) error {
	currentSnapshot := n.Snapshot(nil)

	mutation := NodesMutation{
		UpdatedNodes: make(map[string]*persistencespb.ChasmNode),
		DeletedNodes: make(map[string]struct{}),
	}

	for encodedPath := range currentSnapshot.Nodes {
		if _, ok := incomingSnapshot.Nodes[encodedPath]; !ok {
			mutation.DeletedNodes[encodedPath] = struct{}{}
		}
	}

	for encodedPath, incomingNode := range incomingSnapshot.Nodes {
		currentNode, ok := currentSnapshot.Nodes[encodedPath]
		if !ok {
			mutation.UpdatedNodes[encodedPath] = incomingNode
			continue
		}

		if transitionhistory.Compare(
			currentNode.Metadata.LastUpdateVersionedTransition,
			incomingNode.Metadata.LastUpdateVersionedTransition,
		) != 0 {
			mutation.UpdatedNodes[encodedPath] = incomingNode
		}
	}

	return n.ApplyMutation(mutation)
}

func (n *Node) applyDeletions(
	deletedNodes map[string]struct{},
	isSystemUpdates bool,
) error {
	for encodedPath := range deletedNodes {
		path, err := n.pathEncoder.Decode(encodedPath)
		if err != nil {
			return err
		}

		node, ok := n.findNode(path)
		if !ok {
			// Already deleted.
			// This could happen when:
			// - If the mutations passed in include changes
			// older than the current state of the tree.
			// - We are already applied the deletion on a parent node.
			continue
		}

		if node == n.root() {
			// Root node can never be deleted
			// This can happen when:
			// 1. CHASM framework is disabled in source cluster and sends an
			// empty snapshot to the standby cluster. If the standby cluster
			// has a non-empty chasm tree, the root node will be marked for
			// deletion and we will lose archetype information for the execution,
			// and hit other undefined issues when root is deleted.
			// Disabled CHASM framework itself is already an undefined situation
			// for non-workflow chasm executions, and we are ok with not deleting
			// the root node.
			//
			// 2. CHASM is enabled but the execution is a workflow which doesn't
			// have any chasm nodes. In this case, again an empty snapshot will be sent to
			// standby cluster.
			// In this case, we can actually choose to delete the root itself because empty
			// chasm tree is assume to be a Workflow. However, given chasm workflow component's
			// state is an empty proto, skipping deletion is fine as well. All other child nodes
			// will still be deleted.
			continue
		}

		parent := node.parent
		if err := node.delete(isSystemUpdates); err != nil {
			return err
		}
		n.clearAncestorNodeValues(parent)
	}

	return nil
}

func (n *Node) applyUpdates(
	updatedNodes map[string]*persistencespb.ChasmNode,
	isSystemUpdates bool,
) error {
	for encodedPath, updatedNode := range updatedNodes {
		path, err := n.pathEncoder.Decode(encodedPath)
		if err != nil {
			return err
		}

		if err := n.deleteEphemeralNodeOnPath(path, isSystemUpdates); err != nil {
			return err
		}

		node, ok := n.findNode(path)
		if !ok {
			// Node doesn't exist, we need to create it.
			newNode := n.setSerializedNode(path, encodedPath, updatedNode)
			newNode.resetTaskStatus()
			n.clearAncestorNodeValues(newNode.parent)
			if isSystemUpdates {
				n.systemMutation.UpdatedNodes[encodedPath] = newNode.serializedNode
				delete(n.systemMutation.DeletedNodes, encodedPath)
			} else {
				n.mutation.UpdatedNodes[encodedPath] = newNode.serializedNode
				delete(n.mutation.DeletedNodes, encodedPath)
			}
			continue
		}

		// An empty node may be created when child update is applied before the parent,
		// in which case node.serializedNode will be nil.
		if node.serializedNode == nil || transitionhistory.Compare(
			node.serializedNode.Metadata.LastUpdateVersionedTransition,
			updatedNode.Metadata.LastUpdateVersionedTransition,
		) != 0 {
			localComponentAttr := node.serializedNode.GetMetadata().GetComponentAttributes()
			updatedComponentAttr := updatedNode.GetMetadata().GetComponentAttributes()
			// Task statuses are cluster local, so incoming statuses are never kept. A node
			// without local tasks (e.g. a placeholder) gets every incoming status reset.
			n.carryOverTaskStatus(
				localComponentAttr.GetSideEffectTasks(),
				updatedComponentAttr.GetSideEffectTasks(),
				compareSideEffectTasks,
			)
			n.carryOverTaskStatus(
				localComponentAttr.GetPureTasks(),
				updatedComponentAttr.GetPureTasks(),
				comparePureTasks,
			)

			if isSystemUpdates {
				n.systemMutation.UpdatedNodes[encodedPath] = updatedNode
				delete(n.systemMutation.DeletedNodes, encodedPath)
			} else {
				n.mutation.UpdatedNodes[encodedPath] = updatedNode
				delete(n.mutation.DeletedNodes, encodedPath)
			}
			node.setValue(nil)
			node.setValueState(valueStateNeedDeserialize)
			node.serializedNode = updatedNode
			n.clearAncestorNodeValues(node.parent)
		}
	}

	return nil
}

// deleteEphemeralNodeOnPath deletes the first ephemeral node on the path, along with its subtree, so that a replicated
// node at the path replaces it rather than ending up under it. This can happen when the source cluster created a node
// at the same path after a failover, while the mutable state that holds the ephemeral node stayed loaded.
func (n *Node) deleteEphemeralNodeOnPath(
	path []string,
	isSystemUpdates bool,
) error {
	node := n
	for _, childName := range path {
		childNode, ok := node.children[childName]
		if !ok {
			return nil
		}
		if childNode.ephemeral {
			if err := childNode.delete(isSystemUpdates); err != nil {
				return err
			}
			n.clearAncestorNodeValues(node)
			return nil
		}
		node = childNode
	}
	return nil
}

func (n *Node) RefreshTasks() error {
	// A full refresh regenerates every physical task, including skip-adjusted timers (fire
	// times are converted against the current accumulated skip in backend.AddTasks). It
	// therefore subsumes any pending replication-driven time-skipping re-stamp, so clear the
	// flag to avoid generating those timer tasks twice in the same CloseTransaction.
	n.totalTimeSkippedUpdatedInPassive = false
	n.needsTimeSkippingTaskRegenForWorkflows = false

	for _, node := range n.andAllChildren() {
		// Only reset task status here, the actual task generation will be done when
		// CloseTransaction() is called to persist the changes.
		if reset := node.resetTaskStatus(); !reset {
			continue
		}

		encodedPath, err := node.getEncodedPath()
		if err != nil {
			return err
		}

		// Task status is a cluster local field and changes to it doesn't need to be replicated.
		// Recording changes in systemMutation so that:
		// 1. it can be persisted.
		// 2. n.IsStateDirty() can still return false so that mutable state's transition history
		// won't be updated.
		n.systemMutation.UpdatedNodes[encodedPath] = node.serializedNode
	}

	return nil
}

// MarkTotalTimeSkippedUpdatedInPassive marks timer tasks for regeneration after
// passive replication updates the accumulated skip duration.
func (n *Node) MarkTotalTimeSkippedUpdatedInPassive() {
	n.totalTimeSkippedUpdatedInPassive = true
}

func (n *Node) MarkNeedsTimeSkippingTaskRegenForWorkflows() {
	n.needsTimeSkippingTaskRegenForWorkflows = true
}

func (n *Node) resetTaskStatus() bool {
	if n.serializedNode == nil || n.serializedNode.GetMetadata() == nil {
		return false
	}

	componentAttr := n.serializedNode.GetMetadata().GetComponentAttributes()
	if componentAttr == nil {
		return false
	}

	reset := false
	for _, componentTasks := range [][]*persistencespb.ChasmComponentAttributes_Task{
		componentAttr.PureTasks,
		componentAttr.SideEffectTasks,
	} {
		for _, t := range componentTasks {
			if !reset && t.PhysicalTaskStatus == physicalTaskStatusCreated {
				reset = true
			}
			t.PhysicalTaskStatus = physicalTaskStatusNone
		}
	}

	return reset
}

func (n *Node) getEncodedPath() (string, error) {
	if n.encodedPath != nil {
		return *n.encodedPath, nil
	}
	encodePath, err := n.pathEncoder.Encode(n, n.path())
	if err == nil {
		n.encodedPath = &encodePath
	}
	return encodePath, err
}

func (n *Node) path() []string {
	if n.parent == nil {
		return []string{}
	}

	return append(n.parent.path(), n.nodeName)
}

func (n *Node) findNode(
	path []string,
) (*Node, bool) {
	if len(path) == 0 {
		return n, true
	}

	childName := path[0]
	childNode, ok := n.children[childName]
	if !ok {
		return nil, false
	}
	return childNode.findNode(path[1:])
}

// isAncestorOf returns true if n is a proper ancestor of descendant.
// It walks from descendant up through parent links to check if n is encountered.
func (n *Node) isAncestorOf(descendant *Node) bool {
	current := descendant.parent
	for current != nil {
		if current == n {
			return true
		}
		current = current.parent
	}
	return false
}

func (n *Node) delete(isSystemDelete bool) error {
	for _, childNode := range n.children {
		if err := childNode.delete(isSystemDelete); err != nil {
			return err
		}
	}

	// If a parent is about to be removed, it must not have any children.
	softassert.That(n.logger, len(n.children) == 0, "children must be empty when node is removed")

	if n.parent != nil {
		delete(n.parent.children, n.nodeName)
	}

	// Set value to nil which also deletes the value from valueToNode map.
	n.setValue(nil)

	encodedPath, err := n.getEncodedPath()
	if err != nil {
		return err
	}

	// Only record the deletion if the node was previously persisted.
	//
	// TODO: consider remove entries from UpdatedNodes map as well
	// if the same node is updated and then deleted in the same transaction.
	//
	// That's not a problem today though and DeletedNodes entries are always added
	// before UpdatedNodes entires.
	// - For active logic, DeletedNodes are added upon syncSubComponents(),
	//   and UpdatedNodes are added when closing transaction and serializing nodes.
	// - For standby replication logic, mutable state calls ApplyMutation() twice,
	//   first with a deletion only mutation for tombstone nodes, and then an
	//   update only mutation.
	if n.serializedNode.GetMetadata().GetLastUpdateVersionedTransition() != nil {
		if isSystemDelete {
			n.systemMutation.DeletedNodes[encodedPath] = struct{}{}
		} else {
			n.mutation.DeletedNodes[encodedPath] = struct{}{}
		}
	}

	n.cleanupCachedTasks()

	return nil
}

func (n *Node) cleanupCachedTasks() {
	if !n.isComponent() {
		return
	}

	componentAttr := n.serializedNode.GetMetadata().GetComponentAttributes()
	for _, task := range componentAttr.GetPureTasks() {
		delete(n.taskValueCache, task.Data)
	}
	for _, task := range componentAttr.GetSideEffectTasks() {
		delete(n.taskValueCache, task.Data)
	}
}

// IsDirty returns true if any node in the tree has been modified,
// and need to be persisted in DB.
// The result will be reset to false after a call to CloseTransaction().
func (n *Node) IsDirty() bool {
	if n.IsStateDirty() {
		return true
	}

	return len(n.systemMutation.UpdatedNodes) > 0 || len(n.systemMutation.DeletedNodes) > 0
}

// IsStateDirty returns true if any node in the tree has USER DATA modified,
// which need to be persisted to DB AND replicated to other clusters.
// The result will be reset to false after a call to CloseTransaction().
func (n *Node) IsStateDirty() bool {
	return n.subtreeIsDirty ||
		len(n.mutation.UpdatedNodes) > 0 ||
		len(n.mutation.DeletedNodes) > 0
}

func (n *Node) IsStale(
	ref ComponentRef,
) error {
	// The point of this method to access the private executionLastUpdateVT field in componentRef,
	// and avoid exposing it in the public CHASM interface.
	if ref.executionLastUpdateVT == nil {
		return nil
	}

	return transitionhistory.StalenessCheck(
		n.backend.GetExecutionInfo().TransitionHistory,
		ref.executionLastUpdateVT,
	)
}

func (n *Node) Terminate(
	request TerminateComponentRequest,
	forceTerminationReason metrics.ReasonString,
) error {
	if n.parent != nil {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"Terminate should only be called on the root node",
			fmt.Errorf("node path: %v", n.path()),
		)
	}

	mutableContext := NewMutableContext(context.TODO(), n.root())
	component, err := n.Component(mutableContext, ComponentRef{})
	if err != nil {
		return err
	}
	rootComponent, ok := component.(RootComponent)
	if !ok {
		return softassert.UnexpectedInternalErr(
			n.logger,
			"root node must implement RootComponent interface",
			fmt.Errorf("component type: %T", component),
		)
	}

	_, err = rootComponent.Terminate(mutableContext, request)
	if err != nil {
		return err
	}

	n.terminated = true
	namespaceName := ""
	namespaceEntry := n.backend.GetNamespaceEntry()
	if namespaceEntry != nil {
		namespaceName = namespaceEntry.Name().String()
	}

	archetypeID := n.ArchetypeID()
	archetypeName, ok := n.registry.ComponentFqnByID(archetypeID)
	if !ok {
		archetypeName = strconv.FormatUint(uint64(archetypeID), 10)
	}

	metrics.ExecutionForceTerminations.With(n.metricsHandler).Record(
		1,
		metrics.NamespaceTag(namespaceName),
		metrics.ArchetypeTag(archetypeName),
		metrics.ReasonTag(forceTerminationReason),
	)
	return nil
}

// SetDeleteAfterClose suppresses the close visibility task when an execution is being
// terminated as part of a delete operation. Must be called before a [Terminate] call, like in DeleteExecution.
func (n *Node) SetDeleteAfterClose(deleteAfterClose bool) {
	n.deleteAfterClose = deleteAfterClose
}

// ArchetypeID returns the framework's internal ID for the root component's fully qualified name.
func (n *Node) ArchetypeID() ArchetypeID {
	// Root must be a component.
	return n.root().serializedNode.Metadata.GetComponentAttributes().GetTypeId()
}

// executionType returns the execution type registered for the root component's archetype.
//
// The execution type comes from the *root* component of the tree, not from the current node, so
// every node of an execution reports the same value. May be [enumspb.EXECUTION_TYPE_UNSPECIFIED]
// if the root component was registered without a WithExecutionType option.
func (n *Node) executionType() enumspb.ExecutionType {
	// ArchetypeID() resolves the root of the tree, regardless of which node it is called on.
	archetypeID := n.ArchetypeID()
	if archetypeID == UnspecifiedArchetypeID {
		// The root component is not set yet, so the execution has no external representation.
		return enumspb.EXECUTION_TYPE_UNSPECIFIED
	}

	rc, ok := n.registry.ComponentByID(archetypeID)
	if !ok {
		softassert.Fail(n.logger, "unknown archetype id", tag.ArchetypeID(archetypeID))
		return enumspb.EXECUTION_TYPE_UNSPECIFIED
	}
	return rc.executionType
}

// Archetype returns the root component's fully qualified name.
// Deprecated: use ArchetypeID() instead, this method will be removed.
func (n *Node) Archetype() (Archetype, error) {
	archetypeID := n.ArchetypeID()

	fqn, ok := n.registry.ComponentFqnByID(archetypeID)
	if !ok {
		return "", softassert.UnexpectedInternalErr(
			n.logger,
			"unknown archetype id",
			fmt.Errorf("%d", archetypeID))
	}

	return Archetype(fqn), nil
}

func (n *Node) root() *Node {
	if n.parent == nil {
		return n
	}
	return n.parent.root()
}

// isComponentTaskExpired returns true when the task's scheduled time is equal
// or before the reference time. The caller should also make sure to account
// for skew between the physical task queue and the database by adjusting
// referenceTime in advance.
func isComponentTaskExpired(
	referenceTime time.Time,
	task *persistencespb.ChasmComponentAttributes_Task,
) bool {
	if task.ScheduledTime == nil {
		return false
	}

	scheduledTime := task.ScheduledTime.AsTime().Truncate(common.ScheduledTaskMinPrecision)
	referenceTime = referenceTime.Truncate(common.ScheduledTaskMinPrecision)

	return !scheduledTime.After(referenceTime)
}

// EachPureTask runs the callback for all expired/runnable pure tasks within the
// CHASM tree (including invalid tasks). The CHASM tree is left untouched, even
// if invalid tasks are detected (these are cleaned up as part of transaction
// close).
func (n *Node) EachPureTask(
	referenceTime time.Time,
	callback func(handler NodePureTask, taskAttributes TaskAttributes, taskInstance any) (bool, error),
) error {
	chasmContext := NewContext(context.Background(), n)

	// Because tree structure may change during the processing,
	// we first gather all nodes that have pure tasks that are ready for execution.
	var componentToProcess []any
	for _, node := range n.andAllChildren() {
		// Skip nodes that aren't serialized yet.
		if node.serializedNode == nil || node.serializedNode.Metadata == nil {
			continue
		}

		componentAttr := node.serializedNode.Metadata.GetComponentAttributes()
		// Skip nodes that aren't components.
		if componentAttr == nil {
			continue
		}

		if len(componentAttr.PureTasks) == 0 {
			continue
		}

		if !isComponentTaskExpired(referenceTime, componentAttr.PureTasks[0]) {
			continue
		}

		// This component node as a pure task that's ready to execute
		err := node.prepareComponentValue(chasmContext)
		if err != nil {
			return err
		}

		componentToProcess = append(componentToProcess, node.value)
	}

	for _, component := range componentToProcess {

		// Node get deleted when previous pure tasks of other components are executed.
		node, ok := n.valueToNode[component]
		if !ok {
			continue
		}

		componentAttr := node.serializedNode.Metadata.GetComponentAttributes()

		for _, task := range componentAttr.GetPureTasks() {
			if !isComponentTaskExpired(referenceTime, task) {
				break
			}

			// Node get deleted when previous pure tasks of the same component are executed.
			// e.g. via a (parent) pointer.
			_, ok := n.valueToNode[component]
			if !ok {
				break
			}

			taskInstance, err := node.deserializeComponentTask(task)
			if err != nil {
				return err
			}

			taskAttributes := TaskAttributes{
				ScheduledTime: task.ScheduledTime.AsTime(),
				Destination:   task.Destination,
			}

			executed, err := callback(node, taskAttributes, taskInstance)
			if err != nil {
				return err
			}

			if executed {
				if err := n.syncSubComponents(); err != nil {
					return err
				}
			}

			// Processed task should become invalid and will be removed upon CloseTransaction().

			// TODO: Add a validation for that and return an internal error if tasks is still valid after processing.
			// Alternatively, remove task from PureTasks slice after processing, but that requires persisting the
			// task changes as well even if the component itself is not changed.
		}
	}

	return nil
}

func newNode(
	base *nodeBase,
	parent *Node,
	nodeName string,
) *Node {
	return &Node{
		nodeBase: base,
		parent:   parent,
		children: make(map[string]*Node),
		nodeName: nodeName,
	}
}

func compareSideEffectTasks(a, b *persistencespb.ChasmComponentAttributes_Task) int {
	if cmpResult := transitionhistory.Compare(a.VersionedTransition, b.VersionedTransition); cmpResult != 0 {
		return cmpResult
	}
	return cmp.Compare(a.VersionedTransitionOffset, b.VersionedTransitionOffset)
}

func comparePureTasks(a, b *persistencespb.ChasmComponentAttributes_Task) int {
	if cmpResult := a.ScheduledTime.AsTime().Compare(b.ScheduledTime.AsTime()); cmpResult != 0 {
		return cmpResult
	}

	return compareSideEffectTasks(a, b)
}

func (n *Node) carryOverTaskStatus(
	sourceTasks, targetTasks []*persistencespb.ChasmComponentAttributes_Task,
	compareFn func(a, b *persistencespb.ChasmComponentAttributes_Task) int,
) {
	sourceIdx, targetIdx := 0, 0
	for sourceIdx < len(sourceTasks) && targetIdx < len(targetTasks) {
		sourceTask := sourceTasks[sourceIdx]
		targetTask := targetTasks[targetIdx]

		switch compareFn(sourceTask, targetTask) {
		case 0:
			// Task match, carry over status.
			targetTask.PhysicalTaskStatus = sourceTask.PhysicalTaskStatus
			// Use existing task data to avoid taskValueCache miss, since the cache uses
			// *DataBlob as the key.
			// Otherwise we have to clear cache for all tasks in the node, and re-deserialize
			// tasks later.
			targetTask.Data = sourceTask.Data
			sourceIdx++
			targetIdx++
		case -1:
			// Source task has a smaller key, meaning the task has been deleted.
			// Move on to the next source task.
			sourceIdx++
			delete(n.taskValueCache, sourceTask.Data)
		case 1:
			// Source task has a larger key, meaning there's a new task inserted.
			// Sanitize incoming task status.
			targetTask.PhysicalTaskStatus = physicalTaskStatusNone
			targetIdx++
		}
	}

	// Sanitize incoming task status for remaining tasks.
	for ; targetIdx < len(targetTasks); targetIdx++ {
		targetTasks[targetIdx].PhysicalTaskStatus = physicalTaskStatusNone
	}
	for ; sourceIdx < len(sourceTasks); sourceIdx++ {
		delete(n.taskValueCache, sourceTasks[sourceIdx].Data)
	}
}

func taskCategory(
	task *persistencespb.ChasmComponentAttributes_Task,
) tasks.Category {
	if task.TypeId == visibilityTaskTypeID {
		return tasks.CategoryVisibility
	}

	if task.Destination != "" {
		return tasks.CategoryOutbound
	}

	if task.ScheduledTime == nil ||
		task.ScheduledTime.AsTime().Equal(TaskScheduledTimeImmediate) {
		return tasks.CategoryTransfer
	}
	return tasks.CategoryTimer
}

func (n *Node) deserializeTaskWithCache(
	registrableTask *RegistrableTask,
	taskBlob *commonpb.DataBlob,
) (taskValue reflect.Value, retErr error) {
	if cachedValue, ok := n.taskValueCache[taskBlob]; ok {
		return cachedValue, nil
	}

	taskValue, err := deserializeTask(registrableTask, taskBlob)
	if err != nil {
		return reflect.Value{}, err
	}

	n.taskValueCache[taskBlob] = taskValue
	return taskValue, nil
}

func (n *Node) serializeTaskWithCache(
	registrableTask *RegistrableTask,
	taskValue reflect.Value,
) (*commonpb.DataBlob, error) {
	taskBlob, err := serializeTask(registrableTask, taskValue)
	if err != nil {
		return nil, err
	}

	n.taskValueCache[taskBlob] = taskValue
	return taskBlob, nil
}

func deserializeTask(
	registrableTask *RegistrableTask,
	taskBlob *commonpb.DataBlob,
) (taskValue reflect.Value, retErr error) {
	if registrableTask.goType.AssignableTo(protoMessageT) {
		taskValue, err := unmarshalProto(taskBlob, registrableTask.goType)
		if err != nil {
			return reflect.Value{}, err
		}
		return taskValue, nil
	}

	taskGoType := registrableTask.goType
	if taskGoType.Kind() == reflect.Pointer {
		taskGoType = taskGoType.Elem()
	}
	taskValue = reflect.New(taskGoType)

	// At this point taskGoType is guaranteed to be a struct and
	// taskValue is a pointer to struct.

	defer func() {
		if retErr == nil && registrableTask.goType.Kind() == reflect.Struct {
			taskValue = taskValue.Elem()
		}
	}()

	if taskGoType.NumField() == 0 {
		return taskValue, nil
	}

	// TODO: consider pre-calculating the proto field num when registring the task type.

	protoMessageFound := false
	for i := 0; i < taskGoType.NumField(); i++ {
		fieldV := taskValue.Elem().Field(i)
		fieldT := taskGoType.Field(i).Type
		if !fieldT.AssignableTo(protoMessageT) {
			continue
		}

		if protoMessageFound {
			return reflect.Value{}, serviceerror.NewInternal("only one proto field allowed in task struct")
		}
		protoMessageFound = true

		value, err := unmarshalProto(taskBlob, fieldT)
		if err != nil {
			return reflect.Value{}, err
		}

		fieldV.Set(value)
	}

	return taskValue, nil
}

func serializeTask(
	registrableTask *RegistrableTask,
	taskValue reflect.Value,
) (*commonpb.DataBlob, error) {
	protoValue, ok := taskValue.Interface().(proto.Message)
	if ok {
		return encodeChasmBlob(protoValue)
	}

	taskGoType := registrableTask.goType

	// Handle pointer to struct.
	if taskGoType.Kind() == reflect.Pointer {
		taskGoType = taskGoType.Elem()
		taskValue = taskValue.Elem()
	}

	// Handle empty task struct.
	if taskGoType.NumField() == 0 {
		return encodeChasmBlob(nil)
	}

	// TODO: consider pre-calculating the proto field num when registring the task type.

	var blob *commonpb.DataBlob
	protoMessageFound := false
	for i := 0; i < taskGoType.NumField(); i++ {
		fieldV := taskValue.Field(i)
		if !fieldV.Type().AssignableTo(protoMessageT) {
			continue
		}

		if protoMessageFound {
			return nil, serviceerror.NewInternalf("only one proto field allowed in task struct of type: %v", taskGoType.String())
		}
		protoMessageFound = true

		var err error
		blob, err = encodeChasmBlob(fieldV.Interface().(proto.Message))
		if err != nil {
			return nil, err
		}
	}

	if !protoMessageFound {
		return nil, serviceerror.NewInternal("no proto field found in task struct")
	}

	return blob, nil
}

// ExecutePureTask validates and then executes the given taskInstance against the
// node's component. Executing an invalid task is a no-op (no error returned).
func (n *Node) ExecutePureTask(
	baseCtx context.Context,
	taskAttributes TaskAttributes,
	taskInstance any,
) (_ bool, retErr error) {
	defer func() {
		if retErr == nil {
			// Mark this node dirty so CloseTransaction cleans up invalid tasks,
			// including the current one, even if the handler made no state mutations.
			n.markSubtreeDirty()
		}
	}()

	registrableTask, ok := n.registry.taskFor(taskInstance)
	if !ok {
		return false, fmt.Errorf("unknown task type for task instance goType '%s'", reflect.TypeOf(taskInstance).Name())
	}

	if !registrableTask.isPureTask {
		return false, fmt.Errorf("ExecutePureTask called on a SideEffect task '%s'", registrableTask.fqType())
	}

	progressIntentCtx := NewContextWithOperationIntent(baseCtx, OperationIntentProgress)
	validationContext := NewContext(progressIntentCtx, n)

	// Ensure this node's component value is hydrated before execution.
	if err := n.prepareComponentValue(validationContext); err != nil {
		return false, err
	}

	// Run the task's registered value before execution.
	valid, err := n.validateTask(validationContext, TaskInvocation{TaskAttributes: taskAttributes}, taskInstance)
	if err != nil {
		return false, err
	}
	if !valid {
		return false, nil
	}

	executionContext := NewMutableContext(progressIntentCtx, n)
	component, err := n.Component(executionContext, ComponentRef{})
	if err != nil {
		return false, err
	}

	defer log.CapturePanic(n.logger, &retErr)

	archetypeTag := metrics.ArchetypeTag("")
	if name, ok := n.registry.ArchetypeFqnByID(n.ArchetypeID()); ok {
		archetypeTag = metrics.ArchetypeTag(name)
	}
	chasmTaskTypeTag := metrics.ChasmTaskTypeTag(registrableTask.fqType())
	metricsHandler := n.metricsHandler.WithTags(archetypeTag)

	execErr := registrableTask.pureTaskExecuteFn(
		executionContext,
		component,
		taskAttributes,
		taskInstance,
		n.registry,
	)

	metrics.ChasmPureTaskRequests.With(metricsHandler).Record(1, chasmTaskTypeTag)

	if execErr != nil {
		metrics.ChasmPureTaskErrors.With(metricsHandler).Record(1, chasmTaskTypeTag)
		return true, execErr
	}

	if taskAttributes.IsImmediate() {
		return true, nil
	}

	// A scheduled pure task must be invalidated by its own successful execution, otherwise
	// the logical task stays in the tree with no physical task left to drive it. The metric
	// is always emitted so the condition can be observed before DLQ-ing is enabled.
	dlqEnabled := n.backend.ChasmDLQScheduledPureTaskOnValidationEnabled()
	valid, err = n.validateTask(validationContext, TaskInvocation{TaskAttributes: taskAttributes}, taskInstance)
	if err != nil {
		if dlqEnabled {
			return true, err
		}
		n.logger.Warn("chasm: failed to validate pure task after successful execution", tag.Error(err))
		return true, nil
	}
	if !valid {
		return true, nil
	}

	metrics.ChasmPureTaskNotInvalidated.With(metricsHandler).Record(1, chasmTaskTypeTag)

	archetypeID := n.ArchetypeID()
	archetype, _ := n.registry.ArchetypeDisplayName(archetypeID)
	encodedPath, _ := n.getEncodedPath()
	notInvalidatedErr := NewTaskNotInvalidatedErrorWithDetails("pure", TaskNotInvalidatedDetails{
		TaskType:             registrableTask.fqType(),
		TaskTypeID:           registrableTask.taskTypeID,
		Archetype:            archetype,
		ArchetypeID:          archetypeID,
		ComponentPath:        n.path(),
		EncodedComponentPath: encodedPath,
		TaskAttributes:       taskAttributes,
	})
	if dlqEnabled {
		return true, notInvalidatedErr
	}

	workflowKey := n.backend.GetWorkflowKey()
	n.logger.Warn(notInvalidatedErr.Error(), append([]tag.Tag{
		tag.WorkflowNamespaceID(workflowKey.NamespaceID),
		tag.WorkflowID(workflowKey.WorkflowID),
		tag.WorkflowRunID(workflowKey.RunID),
	}, notInvalidatedErr.LogTags()...)...)
	return true, nil
}

// ValidateSideEffectTask checks whether a side effect task should still be
// executed. Intended for use by standby handlers.
//
// It returns two booleans:
//   - isTaskInTree: true if the task's logical counterpart still exists in the
//     replicated tree state (node found, InitialVersionedTransition matches, and
//     logical task present in SideEffectTasks). A false value here means the
//     active cluster has definitively invalidated the task via replication — the
//     physical task should be dropped.
//   - isValidByComponent: true if the component's own Validate method approves
//     the task. Only meaningful when isTaskInTree is true. A false value here
//     may be a transient false-negative caused by a code deployment changing
//     validation logic without a corresponding state change.
//
// If an error is returned both booleans are false.
func (n *Node) ValidateSideEffectTask(
	ctx context.Context,
	chasmTask *tasks.ChasmTask,
) (isTaskInTree bool, isValidByComponent bool, retErr error) {

	taskInfo := chasmTask.Info
	taskTypeID := taskInfo.TypeId
	registrableTask, ok := n.registry.TaskByID(taskTypeID)
	if !ok {
		return false, false, softassert.UnexpectedInternalErr(
			n.logger,
			"unknown task type id",
			fmt.Errorf("%d", taskTypeID))
	}

	if registrableTask.isPureTask {
		return false, false, softassert.UnexpectedInternalErr(
			n.logger,
			"ValidateSideEffectTask called on a Pure task, task type: ",
			fmt.Errorf("%s", registrableTask.fqType()))
	}

	node, ok := n.findNode(taskInfo.Path)
	if !ok {
		return false, false, nil
	}

	// node.serializedNode should always be available when running a side effect task.
	if transitionhistory.Compare(
		taskInfo.ComponentInitialVersionedTransition,
		node.serializedNode.Metadata.InitialVersionedTransition,
	) != 0 {
		return false, false, nil
	}

	// Verify the logical task this physical task was generated from still exists,
	// and capture it so we can use its Data pointer for the deserialization cache.
	//
	// A logical task can be dropped mid-flight (e.g. component paused then unpaused)
	// without the physical task being cancelled. Checking existence here prevents
	// stale physical tasks from executing after their logical counterpart is gone.
	//
	// TaskVersionedTransition is unset on physical tasks created before this field
	// was added; skip the check in that case to preserve backward compatibility.
	var logicalTask *persistencespb.ChasmComponentAttributes_Task
	if taskInfo.TaskVersionedTransition != nil {
		componentAttr := node.serializedNode.Metadata.GetComponentAttributes()
		for _, t := range componentAttr.GetSideEffectTasks() {
			if transitionhistory.Compare(t.VersionedTransition, taskInfo.TaskVersionedTransition) == 0 &&
				t.VersionedTransitionOffset == taskInfo.TaskVersionedTransitionOffset {
				logicalTask = t
				break
			}
		}
		if logicalTask == nil {
			return false, false, nil
		}
	}

	// All structural checks passed — the task exists in the tree.

	// Component must be hydrated before the task's validator is called.
	validateCtx := NewContext(NewContextWithOperationIntent(ctx, OperationIntentProgress), n)
	if err := node.prepareComponentValue(validateCtx); err != nil {
		return false, false, err
	}

	defer func() {
		if rec := recover(); rec != nil {
			chasmTask.DeserializedTask = reflect.Value{}
			panic(rec) //nolint:forbidigo
		}
		if retErr != nil {
			chasmTask.DeserializedTask = reflect.Value{}
		}
	}()

	if !chasmTask.DeserializedTask.IsValid() {
		var err error
		if logicalTask != nil {
			// Use the logical task's Data pointer so deserialization shares the
			// node's taskValueCache with closeTransactionCleanupInvalidTasks.
			// The physical task's taskInfo.Data is a different pointer (freshly
			// allocated from the physical task row) and would always miss the cache.
			chasmTask.DeserializedTask, err = node.deserializeTaskWithCache(registrableTask, logicalTask.Data)
		} else {
			// Backward compatibility: physical task predates TaskVersionedTransition.
			chasmTask.DeserializedTask, err = deserializeTask(registrableTask, taskInfo.Data)
		}
		if err != nil {
			return false, false, err
		}
	}

	isValidByComponent, retErr = node.validateTask(
		validateCtx,
		TaskInvocation{
			TaskAttributes: TaskAttributes{
				ScheduledTime: chasmTask.GetVisibilityTime(),
				Destination:   chasmTask.Destination,
			},
			Attempt: chasmTask.Attempt,
		},
		chasmTask.DeserializedTask.Interface(),
	)
	return true, isValidByComponent, retErr
}

// ExecuteSideEffectTask executes the given ChasmTask on its associated node
// without holding the execution lock.
//
// WARNING: This method *must not* access the node's properties without first
// locking the execution.
//
// ctx should have a CHASM engine already set.
func (n *Node) ExecuteSideEffectTask(
	ctx context.Context,
	executionKey ExecutionKey,
	chasmTask *tasks.ChasmTask,
	validate func(NodeBackend, Context, Component) error,
) error {
	rt, err := n.lookupSideEffectTask(ctx, "ExecuteSideEffectTask", chasmTask)
	if err != nil {
		return err
	}
	return n.invokeSideEffectTaskFn(ctx, rt, executionKey, chasmTask, validate, rt.sideEffectTaskExecuteFn)
}

// ExecuteSideEffectDiscardTask executes the discard handler for the given ChasmTask. This is called on standby
// clusters when a side effect task has been pending past the discard delay, allowing custom discard behavior
// (e.g., spilling activity tasks to matching).
func (n *Node) ExecuteSideEffectDiscardTask(
	ctx context.Context,
	executionKey ExecutionKey,
	chasmTask *tasks.ChasmTask,
	validate func(NodeBackend, Context, Component) error,
) error {
	rt, err := n.lookupSideEffectTask(ctx, "ExecuteSideEffectDiscardTask", chasmTask)
	if err != nil {
		return err
	}
	return n.invokeSideEffectTaskFn(ctx, rt, executionKey, chasmTask, validate, rt.sideEffectTaskDiscardFn)
}

func (n *Node) lookupSideEffectTask(
	ctx context.Context,
	callerName string,
	chasmTask *tasks.ChasmTask,
) (*RegistrableTask, error) {
	if engineFromContext(ctx) == nil {
		return nil, serviceerror.NewInternal("no CHASM engine set on context")
	}

	taskTypeID := chasmTask.Info.TypeId
	registrableTask, ok := n.registry.TaskByID(taskTypeID)
	if !ok {
		return nil, softassert.UnexpectedInternalErr(
			n.logger,
			"unknown task type id",
			fmt.Errorf("%d", taskTypeID))
	}
	if registrableTask.isPureTask {
		return nil, softassert.UnexpectedInternalErr(
			n.logger,
			callerName+" called on a Pure task",
			fmt.Errorf("%s", registrableTask.fqType()))
	}
	return registrableTask, nil
}

func (n *Node) invokeSideEffectTaskFn(
	ctx context.Context,
	registrableTask *RegistrableTask,
	executionKey ExecutionKey,
	chasmTask *tasks.ChasmTask,
	validate func(NodeBackend, Context, Component) error,
	taskFn func(context.Context, ComponentRef, TaskAttributes, any) error,
) (retErr error) {
	taskInfo := chasmTask.Info

	defer func() {
		if rec := recover(); rec != nil {
			chasmTask.DeserializedTask = reflect.Value{}
			panic(rec) //nolint:forbidigo
		}
		if retErr != nil && !errors.As(retErr, new(*serviceerror.NotFound)) {
			chasmTask.DeserializedTask = reflect.Value{}
		}
	}()

	if !chasmTask.DeserializedTask.IsValid() {
		var err error
		// TODO: Change physical side effect task to reference logical task and
		// then use deserializeTaskWithCache as well.
		chasmTask.DeserializedTask, err = deserializeTask(registrableTask, taskInfo.Data)
		if err != nil {
			return err
		}
	}
	taskValue := chasmTask.DeserializedTask

	taskAttributes := TaskAttributes{
		ScheduledTime: chasmTask.GetVisibilityTime(),
		Destination:   chasmTask.Destination,
	}

	ref := ComponentRef{
		ExecutionKey:          executionKey,
		archetypeID:           ArchetypeID(taskInfo.GetArchetypeId()),
		executionLastUpdateVT: taskInfo.ComponentLastUpdateVersionedTransition,
		componentPath:         taskInfo.Path,
		componentInitialVT:    refComponentInitialVT(taskInfo.Path, taskInfo.ComponentInitialVersionedTransition),

		// Validate the Ref only once it is accessed by the task's handler.
		validationFn: makeValidationFn(registrableTask, validate, chasmTask.Attempt, taskAttributes, taskValue),
	}

	ctx = NewContextWithOperationIntent(ctx, OperationIntentProgress)

	defer log.CapturePanic(n.logger, &retErr)

	return taskFn(ctx, ref, taskAttributes, taskValue.Interface())
}

func (n *Node) ComponentByPath(
	chasmContext Context,
	path []string,
) (Component, error) {
	node, ok := n.findNode(path)
	if !ok {
		return nil, errComponentNotFound
	}

	if err := node.prepareComponentValue(chasmContext); err != nil {
		return nil, err
	}

	if node.value == nil {
		return nil, errComponentNotFound
	}
	componentValue, ok := node.value.(Component)
	if !ok {
		return nil, softassert.UnexpectedInternalErr(
			n.logger,
			"component value is not of type Component",
			fmt.Errorf("%s", reflect.TypeOf(node.value).String()))
	}

	return componentValue, nil
}

// makeValidationFn adapts the TaskValidator interface to the ComponentRef's
// validation callback format. Returns a validation function that wraps the
// given validation callback to be called before the RegistrableTask's registered
// validator callback. Intended for use to validate mutable state at access time.
func makeValidationFn(
	registrableTask *RegistrableTask,
	validate func(NodeBackend, Context, Component) error,
	attempt int,
	taskAttributes TaskAttributes,
	taskValue reflect.Value,
) func(NodeBackend, Context, Component, *Registry) error {
	return func(backend NodeBackend, ctx Context, component Component, registry *Registry) error {
		// Call the provided validation callback.
		err := validate(backend, ctx, component)
		if err != nil {
			return err
		}

		// Side effect's task validator is invoked inside the task handler,
		// so the panic wrapper ExecuteSideEffectTask() will cover this case.

		// Call the TaskValidator.
		valid, err := registrableTask.validateFn(
			ctx,
			component,
			TaskInvocation{TaskAttributes: taskAttributes, Attempt: attempt},
			taskValue.Interface(),
			registry,
		)
		if err != nil {
			return err
		}
		if !valid {
			return errTaskNotValid
		}
		return nil
	}
}

// encodeChasmBlob encodes CHASM data and task payloads through the env-aware
// serializer while preserving deterministic proto3 bytes for byte comparisons.
func encodeChasmBlob(m proto.Message) (*commonpb.DataBlob, error) {
	return serialization.Encode(m, serialization.WithDeterministicProto3)
}

func (n *Node) closeTransactionHandleTimeSkipping(immutableContext Context, isActive bool) error {

	if !isActive {
		// task regeneration works both for pure chasm-based executions
		// and workflows that is only partially on chasm
		if n.totalTimeSkippedUpdatedInPassive {
			if err := n.regenerateTimerTasksForTimeSkipping(); err != nil {
				return err
			}
		}
		return nil
	}

	// the following steps are long executed in active clusters:
	if n.parent != nil {
		n.logger.Warn("time skipping handler called on non-root component is no-op")
		return nil
	}

	if n.ArchetypeID() == WorkflowArchetypeID {
		// Mutable state handles Workflow time skipping and requests CHASM timer regeneration when needed.
		if n.needsTimeSkippingTaskRegenForWorkflows {
			return n.regenerateTimerTasksForTimeSkipping()
		}
		return nil
	}

	// early return for clean transactions
	if !n.subtreeIsDirty {
		return nil
	}

	// conf check
	tsi := n.backend.GetExecutionInfo().GetTimeSkippingInfo()
	if !tsi.GetConfig().GetEnabled() {
		return nil
	}
	if !n.backend.IsTimeSkippingFeatureEnabled(n.ArchetypeID()) {
		return nil
	}

	rootComponent, err := n.Component(immutableContext, ComponentRef{})
	if err != nil {
		return err
	}
	archetypeName, _ := n.registry.ArchetypeDisplayName(n.ArchetypeID())
	tsRoot, ok := rootComponent.(TimeSkippingRuntimeGate)
	if !ok {
		metrics.ExecutionTimeSkippingTransitionedErrorCounter.With(n.metricsHandler).Record(
			1,
			metrics.ArchetypeTag(archetypeName),
		)
		n.logger.Error(
			"root component does not implement TimeSkippingRuntimeGate when executions have turned on time skipping",
			tag.Error(fmt.Errorf("type: %s", reflect.TypeOf(rootComponent).Name())))
		return serviceerror.NewInternal("time skipping is not implemented for current execution type")
	}

	// runtime check
	if !tsRoot.IsExecutionSkippable(immutableContext) {
		n.logger.Debug("chasm time skipping skipped because the execution is not skippable",
			tag.Archetype(archetypeName))
		return nil
	}
	// immutableContext.Now() was frozen at PrepareCloseTransaction.
	transition := n.FindTimeSkippingTarget(NewContext(immutableContext.goContext(), n))
	if !transition.IsValid() {
		return nil
	}
	accumulatedDuration := tsi.GetAccumulatedSkippedDuration().AsDuration()
	maxDuration := n.backend.TimeSkippingMaxAccumulatedDuration()
	if transition.GetSkippedDuration() > maxDuration-accumulatedDuration {
		metrics.ExecutionTimeSkippingTransitionedErrorCounter.With(n.metricsHandler).Record(
			1, metrics.ArchetypeTag(archetypeName))
		n.logger.Warn("chasm time skipping exceeds maximum accumulated duration",
			tag.Archetype(archetypeName),
			tag.Duration("accumulated-skipped-duration", accumulatedDuration),
			tag.Duration("proposed-skipped-duration", transition.GetSkippedDuration()),
			tag.Duration("maximum-accumulated-skipped-duration", maxDuration))
		return nil
	}

	// state change
	n.backend.RecordTimeSkippingTransition(transition)
	n.logger.Debug("chasm time skipping transition recorded",
		tag.Archetype(archetypeName),
		tag.Time("current-time", transition.CurrentTime),
		tag.Time("target-time", transition.GetTargetTime()),
		tag.Duration("skipped-duration", transition.GetSkippedDuration()),
		tag.Bool("disabled-after-fast-forward", transition.DisabledAfterFastForward),
	)
	if transition.GetSkippedDuration() > 0 {
		return n.regenerateTimerTasksForTimeSkipping()
	}
	return nil
}

func (n *Node) regenerateTimerTasksForTimeSkipping() error {
	archetypeID := n.ArchetypeID()
	var firstPureTask *persistencespb.ChasmComponentAttributes_Task
	var firstPureTaskNode *Node

	for nodePath, node := range n.andAllChildren() {
		componentAttr := node.serializedNode.GetMetadata().GetComponentAttributes()
		if componentAttr == nil {
			continue
		}

		for _, sideEffectTask := range componentAttr.GetSideEffectTasks() {
			if taskCategory(sideEffectTask) != tasks.CategoryTimer {
				continue
			}
			sideEffectTask.PhysicalTaskStatus = physicalTaskStatusNone
			node.closeTransactionGeneratePhysicalSideEffectTask(sideEffectTask, nodePath, archetypeID)
		}

		// Find the earliest pure task in the entire tree. Pure tasks are sorted
		// by scheduled time, so pureTasks[0] is the earliest for this component.
		pureTasks := componentAttr.GetPureTasks()
		if len(pureTasks) == 0 {
			continue
		}

		if firstPureTask == nil || comparePureTasks(pureTasks[0], firstPureTask) < 0 {
			firstPureTask = pureTasks[0]
			firstPureTaskNode = node
		}
	}

	if firstPureTask != nil {
		// Pure tasks are represented by a single physical task, so we only need to
		// regenerate that one. The earliest pure task is already
		// physicalTaskStatusCreated from a prior transaction, and
		// closeTransactionGeneratePhysicalPureTask short-circuits on that status.
		// Reset it so backend.AddTask re-converts the fire time for the skipped time.
		firstPureTask.PhysicalTaskStatus = physicalTaskStatusNone
	}
	return n.closeTransactionGeneratePhysicalPureTask(firstPureTask, firstPureTaskNode, archetypeID)
}

// FindTimeSkippingTarget finds the earliest timer task from both pure and side-effect tasks
// and applies the fast-forward bound. Call after PrepareCloseTransaction has materialized
// pending tasks and removed invalid tasks. A due timer blocks skipping and returns nil.
// A non-nil invalid transition means there is no skip target.
func (n *Node) FindTimeSkippingTarget(ctx Context) *TimeSkippingTransition {
	transition := NewTimeSkippingTransition(ctx.Now(nil))
	for _, node := range n.andAllChildren() {
		componentAttr := node.serializedNode.GetMetadata().GetComponentAttributes()
		if componentAttr == nil {
			continue
		}
		for _, taskList := range [][]*persistencespb.ChasmComponentAttributes_Task{
			componentAttr.GetPureTasks(),
			componentAttr.GetSideEffectTasks(),
		} {
			for _, task := range taskList {
				if taskCategory(task) != tasks.CategoryTimer {
					continue
				}
				scheduledTime := task.GetScheduledTime().AsTime()
				if !scheduledTime.After(transition.CurrentTime) {
					taskType, _ := n.registry.TaskFqnByID(task.GetTypeId())
					archetypeName, _ := n.registry.ArchetypeDisplayName(n.ArchetypeID())
					n.logger.Debug("a pending task blocks chasm time skipping",
						tag.Archetype(archetypeName),
						tag.String("chasm-task-type", taskType))
					return nil
				}
				transition.TrackEarliestFutureTime(scheduledTime)
			}
		}
	}
	tsi := n.backend.GetExecutionInfo().GetTimeSkippingInfo()
	ff := tsi.GetFastForwardInfo()
	if ff != nil && !ff.HasReached {
		transition.GateByFastForward(ff)
	}
	return transition
}
