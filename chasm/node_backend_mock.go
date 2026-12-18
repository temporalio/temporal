package chasm

import (
	"context"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/nexus/nexusrpc"
	"go.temporal.io/server/service/history/tasks"
)

var _ NodeBackend = (*MockNodeBackend)(nil)

// MockNodeBackend is a lightweight manual mock for the NodeBackend interface.
// Methods may be stubbed by assigning the corresponding Handle fields. Update call history is recorded in the struct
// fields (thread-safe).
type MockNodeBackend struct {
	// Optional function overrides. If nil, methods return zero-values.
	HandleGetExecutionState                   func() *persistencespb.WorkflowExecutionState
	HandleGetExecutionInfo                    func() *persistencespb.WorkflowExecutionInfo
	HandleGetCurrentVersion                   func() int64
	HandleNextTransitionCount                 func() int64
	HandleGetApproximatePersistedSize         func() int
	HandleChasmSkipPersistenceEnabled         func() bool
	HandleChasmLogicalTaskCountAlertThreshold func(chasmTaskType string) int
	HandleCurrentVersionedTransition          func() *persistencespb.VersionedTransition
	HandleGetWorkflowKey                      func() definition.WorkflowKey
	HandleUpdateWorkflowStateStatus           func(state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) (bool, error)
	HandleIsWorkflow                          func() bool
	HandleGetNexusCompletion                  func(ctx context.Context, requestID string) (nexusrpc.CompleteOperationOptions, error)
	HandleGetNexusUpdateCompletion            func(ctx context.Context, updateID string, requestID string) (nexusrpc.CompleteOperationOptions, error)
	HandleAddHistoryEvent                     func(t enumspb.EventType, setAttributes func(*historypb.HistoryEvent)) *historypb.HistoryEvent
	HandleLoadHistoryEvent                    func(ctx context.Context, token []byte) (*historypb.HistoryEvent, error)
	HandleGenerateEventLoadToken              func(event *historypb.HistoryEvent) ([]byte, error)
	HandleHasAnyBufferedEvent                 func(filter func(*historypb.HistoryEvent) bool) bool
	HandleGetNamespaceEntry                   func() *namespace.Namespace
	HandleEndpointRegistry                    func() EndpointRegistry
	HandleSetTimeSkippingConfig               func(config *commonpb.TimeSkippingConfig)
	HandleIsTimeSkippingFeatureEnabled        func(archetypeID ArchetypeID) bool
	HandleTimeSkippingMaxAccumulatedDuration  func() time.Duration
	HandleNow                                 func() time.Time
	HandleRecordTimeSkippingTransition        func(transition *TimeSkippingTransition)
	HandleScheduleChasmMemoryTimer            func(fireTime time.Time) error
	HandleCancelChasmMemoryTimers             func()

	HandleChasmDLQScheduledPureTaskOnValidationEnabled func() bool

	HandlePrepareWorkflowActivity func(
		ctx context.Context,
		scheduledEventID int64,
		attempt WorkflowActivityAttempt,
	) (bool, error)
	HandleRecordWorkflowActivityEvent   func(ctx context.Context, event WorkflowActivityEvent) error
	HandleWorkflowActivityInfo          func(scheduledEventID int64) (WorkflowActivityTaskInfo, error)
	HandleRecordWorkflowActivityHandoff func(ctx context.Context, token *tokenspb.Task) (metrics.Handler, bool, error)
	HandleRetainWorkflowActivityFailure func(
		scheduledEventID int64,
		previous, failure *failurepb.Failure,
	) (*failurepb.Failure, error)

	// Recorded calls (protected by mu).
	mu                  sync.Mutex
	TasksByCategory     map[tasks.Category][]tasks.Task
	DeletePureTaskCalls []time.Time
	UpdateCalls         []struct {
		State  enumsspb.WorkflowExecutionState
		Status enumspb.WorkflowExecutionStatus
	}
}

func (m *MockNodeBackend) GetExecutionState() *persistencespb.WorkflowExecutionState {
	if m.HandleGetExecutionState != nil {
		return m.HandleGetExecutionState()
	}
	return &persistencespb.WorkflowExecutionState{}
}

func (m *MockNodeBackend) GetExecutionInfo() *persistencespb.WorkflowExecutionInfo {
	if m.HandleGetExecutionInfo != nil {
		return m.HandleGetExecutionInfo()
	}
	return &persistencespb.WorkflowExecutionInfo{}
}

func (m *MockNodeBackend) GetApproximatePersistedSize() int {
	if m.HandleGetApproximatePersistedSize != nil {
		return m.HandleGetApproximatePersistedSize()
	}
	return 0
}

func (m *MockNodeBackend) ChasmSkipPersistenceEnabled() bool {
	if m.HandleChasmSkipPersistenceEnabled != nil {
		return m.HandleChasmSkipPersistenceEnabled()
	}
	return false
}

func (m *MockNodeBackend) IsTimeSkippingFeatureEnabled(archetypeID ArchetypeID) bool {
	if m.HandleIsTimeSkippingFeatureEnabled != nil {
		return m.HandleIsTimeSkippingFeatureEnabled(archetypeID)
	}
	return false
}

func (m *MockNodeBackend) TimeSkippingMaxAccumulatedDuration() time.Duration {
	if m.HandleTimeSkippingMaxAccumulatedDuration != nil {
		return m.HandleTimeSkippingMaxAccumulatedDuration()
	}
	return 10 * 365 * 24 * time.Hour
}

func (m *MockNodeBackend) ChasmLogicalTaskCountAlertThreshold(chasmTaskType string) int {
	if m.HandleChasmLogicalTaskCountAlertThreshold != nil {
		return m.HandleChasmLogicalTaskCountAlertThreshold(chasmTaskType)
	}
	return 0
}

func (m *MockNodeBackend) ChasmDLQScheduledPureTaskOnValidationEnabled() bool {
	if m.HandleChasmDLQScheduledPureTaskOnValidationEnabled != nil {
		return m.HandleChasmDLQScheduledPureTaskOnValidationEnabled()
	}
	return false
}

func (m *MockNodeBackend) GetCurrentVersion() int64 {
	if m.HandleGetCurrentVersion != nil {
		return m.HandleGetCurrentVersion()
	}
	return 0
}

func (m *MockNodeBackend) NextTransitionCount() int64 {
	if m.HandleNextTransitionCount != nil {
		return m.HandleNextTransitionCount()
	}
	return 0
}

func (m *MockNodeBackend) CurrentVersionedTransition() *persistencespb.VersionedTransition {
	if m.HandleCurrentVersionedTransition != nil {
		return m.HandleCurrentVersionedTransition()
	}
	return nil
}

func (m *MockNodeBackend) GetWorkflowKey() definition.WorkflowKey {
	if m.HandleGetWorkflowKey != nil {
		return m.HandleGetWorkflowKey()
	}
	return definition.WorkflowKey{}
}

func (m *MockNodeBackend) AddTasks(ts ...tasks.Task) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.TasksByCategory == nil {
		m.TasksByCategory = make(map[tasks.Category][]tasks.Task, 1)
	}
	for _, task := range ts {
		category := task.GetCategory()
		m.TasksByCategory[category] = append(m.TasksByCategory[category], task)
	}
}

func (m *MockNodeBackend) ScheduleChasmMemoryTimer(fireTime time.Time) error {
	if m.HandleScheduleChasmMemoryTimer != nil {
		return m.HandleScheduleChasmMemoryTimer(fireTime)
	}
	return nil
}

func (m *MockNodeBackend) CancelChasmMemoryTimers() {
	if m.HandleCancelChasmMemoryTimers != nil {
		m.HandleCancelChasmMemoryTimers()
	}
}

func (m *MockNodeBackend) DeletePhysicalCHASMPureTasks(maxLogicalScheduledTime time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.DeletePureTaskCalls = append(m.DeletePureTaskCalls, maxLogicalScheduledTime)
}

func (m *MockNodeBackend) LastDeletePureTaskCall() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.DeletePureTaskCalls) == 0 {
		return time.Time{}
	}
	return m.DeletePureTaskCalls[len(m.DeletePureTaskCalls)-1]
}

func (m *MockNodeBackend) UpdateWorkflowStateStatus(
	state enumsspb.WorkflowExecutionState,
	status enumspb.WorkflowExecutionStatus,
) (bool, error) {
	if m.HandleUpdateWorkflowStateStatus != nil {
		ok, err := m.HandleUpdateWorkflowStateStatus(state, status)

		m.mu.Lock()
		m.UpdateCalls = append(m.UpdateCalls, struct {
			State  enumsspb.WorkflowExecutionState
			Status enumspb.WorkflowExecutionStatus
		}{State: state, Status: status})
		m.mu.Unlock()

		return ok, err
	}

	m.mu.Lock()
	m.UpdateCalls = append(m.UpdateCalls, struct {
		State  enumsspb.WorkflowExecutionState
		Status enumspb.WorkflowExecutionStatus
	}{State: state, Status: status})
	m.mu.Unlock()

	return false, nil
}

func (m *MockNodeBackend) LastUpdateWorkflowState() enumsspb.WorkflowExecutionState {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.UpdateCalls) == 0 {
		return enumsspb.WORKFLOW_EXECUTION_STATE_UNSPECIFIED
	}
	return m.UpdateCalls[len(m.UpdateCalls)-1].State
}

func (m *MockNodeBackend) LastUpdateWorkflowStatus() enumspb.WorkflowExecutionStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.UpdateCalls) == 0 {
		return enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	}
	return m.UpdateCalls[len(m.UpdateCalls)-1].Status
}

func (m *MockNodeBackend) IsWorkflow() bool {
	if m.HandleIsWorkflow != nil {
		return m.HandleIsWorkflow()
	}
	return false
}

func (m *MockNodeBackend) GetNexusCompletion(
	ctx context.Context,
	requestID string,
) (nexusrpc.CompleteOperationOptions, error) {
	if m.HandleGetNexusCompletion != nil {
		return m.HandleGetNexusCompletion(ctx, requestID)
	}
	return nexusrpc.CompleteOperationOptions{}, nil
}

func (m *MockNodeBackend) AddHistoryEvent(t enumspb.EventType, setAttributes func(*historypb.HistoryEvent)) *historypb.HistoryEvent {
	if m.HandleAddHistoryEvent != nil {
		return m.HandleAddHistoryEvent(t, setAttributes)
	}
	return nil
}

func (m *MockNodeBackend) GenerateEventLoadToken(event *historypb.HistoryEvent) ([]byte, error) {
	if m.HandleGenerateEventLoadToken != nil {
		return m.HandleGenerateEventLoadToken(event)
	}
	return []byte("test token"), nil
}

func (m *MockNodeBackend) LoadHistoryEvent(ctx context.Context, token []byte) (*historypb.HistoryEvent, error) {
	if m.HandleLoadHistoryEvent != nil {
		return m.HandleLoadHistoryEvent(ctx, token)
	}
	return nil, nil
}

func (m *MockNodeBackend) HasAnyBufferedEvent(filter func(*historypb.HistoryEvent) bool) bool {
	if m.HandleHasAnyBufferedEvent != nil {
		return m.HandleHasAnyBufferedEvent(filter)
	}
	return false
}

func (m *MockNodeBackend) GetNamespaceEntry() *namespace.Namespace {
	if m.HandleGetNamespaceEntry != nil {
		return m.HandleGetNamespaceEntry()
	}
	return nil
}

func (m *MockNodeBackend) EndpointRegistry() EndpointRegistry {
	if m.HandleEndpointRegistry != nil {
		return m.HandleEndpointRegistry()
	}
	return nil
}

func (m *MockNodeBackend) SetTimeSkippingConfig(config *commonpb.TimeSkippingConfig) {
	if m.HandleSetTimeSkippingConfig != nil {
		m.HandleSetTimeSkippingConfig(config)
	}
}

func (m *MockNodeBackend) Now() time.Time {
	if m.HandleNow != nil {
		return m.HandleNow()
	}
	return time.Time{}
}

func (m *MockNodeBackend) RecordTimeSkippingTransition(transition *TimeSkippingTransition) {
	if m.HandleRecordTimeSkippingTransition != nil {
		m.HandleRecordTimeSkippingTransition(transition)
	}
}

func (m *MockNodeBackend) GetNexusUpdateCompletion(
	ctx context.Context,
	updateID string,
	requestID string,
) (nexusrpc.CompleteOperationOptions, error) {
	if m.HandleGetNexusUpdateCompletion != nil {
		return m.HandleGetNexusUpdateCompletion(ctx, updateID, requestID)
	}
	return nexusrpc.CompleteOperationOptions{}, nil
}

func (m *MockNodeBackend) NumTasksAdded() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	count := 0
	for _, ts := range m.TasksByCategory {
		count += len(ts)
	}
	return count
}

func (m *MockNodeBackend) PrepareWorkflowActivity(
	ctx context.Context,
	scheduledEventID int64,
	attempt WorkflowActivityAttempt,
) (bool, error) {
	if m.HandlePrepareWorkflowActivity != nil {
		return m.HandlePrepareWorkflowActivity(ctx, scheduledEventID, attempt)
	}
	return false, nil
}

func (m *MockNodeBackend) RecordWorkflowActivityEvent(ctx context.Context, event WorkflowActivityEvent) error {
	if m.HandleRecordWorkflowActivityEvent != nil {
		return m.HandleRecordWorkflowActivityEvent(ctx, event)
	}
	return nil
}

func (m *MockNodeBackend) WorkflowActivityInfo(scheduledEventID int64) (WorkflowActivityTaskInfo, error) {
	if m.HandleWorkflowActivityInfo != nil {
		return m.HandleWorkflowActivityInfo(scheduledEventID)
	}
	return WorkflowActivityTaskInfo{}, nil
}

func (m *MockNodeBackend) RecordWorkflowActivityHandoff(
	ctx context.Context,
	token *tokenspb.Task,
) (metrics.Handler, bool, error) {
	if m.HandleRecordWorkflowActivityHandoff != nil {
		return m.HandleRecordWorkflowActivityHandoff(ctx, token)
	}
	return nil, false, nil
}

func (m *MockNodeBackend) RetainWorkflowActivityFailure(
	scheduledEventID int64,
	previous, failure *failurepb.Failure,
) (*failurepb.Failure, error) {
	if m.HandleRetainWorkflowActivityFailure != nil {
		return m.HandleRetainWorkflowActivityFailure(scheduledEventID, previous, failure)
	}
	return nil, nil
}
