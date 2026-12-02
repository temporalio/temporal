package visibility

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.uber.org/mock/gomock"
)

type VisibilityManagerSuite struct {
	*require.Assertions // override suite.Suite.Assertions with require.Assertions; this means that s.NotNil(nil) will stop the test, not merely log an error
	suite.Suite
	controller *gomock.Controller

	visibilityManager manager.VisibilityManager
	visibilityStore   *store.MockVisibilityStore
	metricsHandler    *metrics.MockHandler
}

var (
	testNamespaceUUID     = namespace.ID("fb15e4b5-356f-466d-8c6d-a29223e5c536")
	testNamespace         = namespace.Name("test-namespace")
	testWorkflowExecution = commonpb.WorkflowExecution{
		WorkflowId: "visibility-workflow-test",
		RunId:      "843f6fc7-102a-4c63-a2d4-7c653b01bf52",
	}
	testWorkflowTypeName = "visibility-workflow"
)

func TestVisibilityManagerSuite(t *testing.T) {
	suite.Run(t, new(VisibilityManagerSuite))
}

// testChasmComponent is a minimal component used to build a search attribute mapper.
type testChasmComponent struct {
	chasm.UnimplementedComponent
}

func (testChasmComponent) LifecycleState(chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

// TestConvertToChasmExecutionInfoSystemOverrides verifies that registered system search
// attribute overrides (e.g. ExecutionTime, TaskQueue) are surfaced from their dedicated columns
// only when the archetype registered the override.
func TestConvertToChasmExecutionInfoSystemOverrides(t *testing.T) {
	executionTime := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)

	// A mapper for an archetype that registers ExecutionTime + TaskQueue as system overrides.
	overrideMapper := chasm.NewRegistrableComponent[*testChasmComponent](
		"test_component",
		chasm.WithSearchAttributes(chasm.SearchAttributeExecutionTime, chasm.SearchAttributeTaskQueue),
	).SearchAttributesMapper()

	visibilityManager := &visibilityManagerImpl{
		searchAttributesMapperProvider: searchattribute.NewTestMapperProvider(nil),
	}
	convert := func(mapper *chasm.VisibilitySearchAttributesMapper, exec *store.InternalExecutionInfo) map[string]*commonpb.Payload {
		exec.SearchAttributes = &commonpb.SearchAttributes{}
		info, err := visibilityManager.convertToChasmExecutionInfo(exec, mapper, testNamespace)
		require.NoError(t, err)
		return info.GetChasmSearchAttributes().GetIndexedFields()
	}

	t.Run("registered ExecutionTime override is surfaced", func(t *testing.T) {
		fields := convert(overrideMapper, &store.InternalExecutionInfo{ExecutionTime: executionTime})
		payload, ok := fields[sadefs.ExecutionTime]
		require.True(t, ok)
		value, err := sadefs.DecodeValue(payload, enumspb.INDEXED_VALUE_TYPE_DATETIME, false)
		require.NoError(t, err)
		require.Equal(t, executionTime, value)
	})

	t.Run("registered TaskQueue override is surfaced", func(t *testing.T) {
		fields := convert(overrideMapper, &store.InternalExecutionInfo{TaskQueue: "my-task-queue"})
		payload, ok := fields[sadefs.TaskQueue]
		require.True(t, ok)
		value, err := sadefs.DecodeValue(payload, enumspb.INDEXED_VALUE_TYPE_KEYWORD, false)
		require.NoError(t, err)
		require.Equal(t, "my-task-queue", value)
	})

	t.Run("without registration nothing is surfaced", func(t *testing.T) {
		fields := convert(nil, &store.InternalExecutionInfo{ExecutionTime: executionTime, TaskQueue: "my-task-queue"})
		_, hasET := fields[sadefs.ExecutionTime]
		_, hasTQ := fields[sadefs.TaskQueue]
		require.False(t, hasET)
		require.False(t, hasTQ)
	})
}

// TestChasmSystemOverrideReadBridgeCoversOverridableFields guards against drift: every
// overridable system field must have a case in the read bridge, otherwise a registered override
// would silently not be surfaced.
func TestChasmSystemOverrideReadBridgeCoversOverridableFields(t *testing.T) {
	for field := range sadefs.ChasmOverridableSystem() {
		_, ok := chasmSystemOverrideValue(&store.InternalExecutionInfo{}, field)
		require.True(t, ok, "read bridge chasmSystemOverrideValue missing case for %q", field)
	}
}

func (s *VisibilityManagerSuite) SetupTest() {
	s.Assertions = require.New(s.T()) // Have to define our overridden assertions in the test setup. If we did it earlier, s.T() will return nil

	s.controller = gomock.NewController(s.T())
	s.visibilityStore = store.NewMockVisibilityStore(s.controller)
	s.visibilityStore.EXPECT().GetName().Return(mysql.PluginName).AnyTimes()
	s.visibilityStore.EXPECT().GetIndexName().Return("test-index-name").AnyTimes()
	s.metricsHandler = metrics.NewMockHandler(s.controller)
	s.visibilityManager = newVisibilityManager(
		s.visibilityStore,
		metrics.VisibilityPluginNameTag(s.visibilityStore.GetName()),
		metrics.VisibilityIndexNameTag(s.visibilityStore.GetIndexName()),
		&ManagerParams{
			MetricsHandler: s.metricsHandler,
			Logger:         log.NewNoopLogger(),
		},
		&ManagerConfig{
			MaxReadQPS:         dynamicconfig.GetIntPropertyFn(1),
			MaxWriteQPS:        dynamicconfig.GetIntPropertyFn(1),
			OperatorRPSRatio:   dynamicconfig.GetFloatPropertyFn(0.2),
			SlowQueryThreshold: dynamicconfig.GetDurationPropertyFn(time.Second),
		},
	)
}

func (s *VisibilityManagerSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *VisibilityManagerSuite) TestRecordWorkflowExecutionStarted() {
	startTime := time.Now().UTC()
	executionTime := startTime.Add(1 * time.Minute)
	request := &manager.RecordWorkflowExecutionStartedRequest{
		VisibilityRequestBase: &manager.VisibilityRequestBase{
			NamespaceID:      testNamespaceUUID,
			Namespace:        testNamespace,
			Execution:        &testWorkflowExecution,
			WorkflowTypeName: testWorkflowTypeName,
			StartTime:        startTime,
			ExecutionTime:    executionTime,
			Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		},
	}

	memoBlob, err := serializeMemo(request.Memo)
	s.NoError(err)

	s.visibilityStore.EXPECT().RecordWorkflowExecutionStarted(
		gomock.Any(),
		&store.InternalRecordWorkflowExecutionStartedRequest{
			InternalVisibilityRequestBase: &store.InternalVisibilityRequestBase{
				NamespaceID:      request.NamespaceID.String(),
				WorkflowID:       request.Execution.GetWorkflowId(),
				RunID:            request.Execution.GetRunId(),
				WorkflowTypeName: request.WorkflowTypeName,
				StartTime:        request.StartTime,
				ExecutionTime:    request.ExecutionTime,
				Status:           request.Status,
				Memo:             memoBlob,
			},
		},
	).Return(nil)
	s.metricsHandler.EXPECT().
		WithTags(
			metrics.OperationTag(metrics.VisibilityPersistenceRecordWorkflowExecutionStartedScope),
			metrics.VisibilityPluginNameTag(s.visibilityStore.GetName()),
			metrics.VisibilityIndexNameTag(s.visibilityStore.GetIndexName()),
		).
		Return(metrics.NoopMetricsHandler).Times(2)
	s.NoError(s.visibilityManager.RecordWorkflowExecutionStarted(context.Background(), request))

	// no remaining tokens
	err = s.visibilityManager.RecordWorkflowExecutionStarted(context.Background(), request)
	s.Error(err)
	s.ErrorIs(err, persistence.ErrPersistenceSystemLimitExceeded)
}

func (s *VisibilityManagerSuite) TestRecordWorkflowExecutionStarted_AddsPersistenceDurationToContext() {
	ctx := metrics.AddMetricsContext(context.Background())
	startTime := time.Now().UTC()
	executionTime := startTime.Add(1 * time.Minute)
	request := &manager.RecordWorkflowExecutionStartedRequest{
		VisibilityRequestBase: &manager.VisibilityRequestBase{
			NamespaceID:      testNamespaceUUID,
			Namespace:        testNamespace,
			Execution:        &testWorkflowExecution,
			WorkflowTypeName: testWorkflowTypeName,
			StartTime:        startTime,
			ExecutionTime:    executionTime,
			Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		},
	}

	memoBlob, err := serializeMemo(request.Memo)
	s.NoError(err)

	s.visibilityStore.EXPECT().RecordWorkflowExecutionStarted(
		gomock.Any(),
		&store.InternalRecordWorkflowExecutionStartedRequest{
			InternalVisibilityRequestBase: &store.InternalVisibilityRequestBase{
				NamespaceID:      request.NamespaceID.String(),
				WorkflowID:       request.Execution.GetWorkflowId(),
				RunID:            request.Execution.GetRunId(),
				WorkflowTypeName: request.WorkflowTypeName,
				StartTime:        request.StartTime,
				ExecutionTime:    request.ExecutionTime,
				Status:           request.Status,
				Memo:             memoBlob,
			},
		},
	).Return(nil)
	s.metricsHandler.EXPECT().
		WithTags(
			metrics.OperationTag(metrics.VisibilityPersistenceRecordWorkflowExecutionStartedScope),
			metrics.VisibilityPluginNameTag(s.visibilityStore.GetName()),
			metrics.VisibilityIndexNameTag(s.visibilityStore.GetIndexName()),
		).
		Return(metrics.NoopMetricsHandler).AnyTimes()

	s.NoError(s.visibilityManager.RecordWorkflowExecutionStarted(ctx, request))

	val, ok := metrics.ContextCounterGet(ctx, metrics.TaskPersistenceLatency.Name())
	s.True(ok, "context should have TaskPersistenceLatency accumulated")
	s.Positive(val, "persistence duration should be non-zero (nanoseconds)")
}

func (s *VisibilityManagerSuite) TestRecordWorkflowExecutionClosed() {
	startTime := time.Now().UTC()
	executionTime := startTime.Add(1 * time.Minute)
	closeTime := startTime.Add(2 * time.Minute)
	request := &manager.RecordWorkflowExecutionClosedRequest{
		VisibilityRequestBase: &manager.VisibilityRequestBase{
			NamespaceID:      testNamespaceUUID,
			Namespace:        testNamespace,
			Execution:        &testWorkflowExecution,
			WorkflowTypeName: testWorkflowTypeName,
			StartTime:        startTime,
			ExecutionTime:    executionTime,
			Status:           enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		},
		CloseTime:         closeTime,
		ExecutionDuration: closeTime.Sub(executionTime),
	}

	memoBlob, err := serializeMemo(request.Memo)
	s.NoError(err)

	s.visibilityStore.EXPECT().RecordWorkflowExecutionClosed(
		gomock.Any(),
		&store.InternalRecordWorkflowExecutionClosedRequest{
			InternalVisibilityRequestBase: &store.InternalVisibilityRequestBase{
				NamespaceID:      request.NamespaceID.String(),
				WorkflowID:       request.Execution.GetWorkflowId(),
				RunID:            request.Execution.GetRunId(),
				WorkflowTypeName: request.WorkflowTypeName,
				StartTime:        request.StartTime,
				ExecutionTime:    request.ExecutionTime,
				Status:           request.Status,
				Memo:             memoBlob,
			},
			CloseTime:         request.CloseTime,
			ExecutionDuration: request.ExecutionDuration,
		},
	).Return(nil)
	s.metricsHandler.EXPECT().
		WithTags(metrics.OperationTag(
			metrics.VisibilityPersistenceRecordWorkflowExecutionClosedScope),
			metrics.VisibilityPluginNameTag(s.visibilityStore.GetName()),
			metrics.VisibilityIndexNameTag(s.visibilityStore.GetIndexName()),
		).
		Return(metrics.NoopMetricsHandler).Times(2)
	s.NoError(s.visibilityManager.RecordWorkflowExecutionClosed(context.Background(), request))

	err = s.visibilityManager.RecordWorkflowExecutionClosed(context.Background(), request)
	s.Error(err)
	s.ErrorIs(err, persistence.ErrPersistenceSystemLimitExceeded)
}

func (s *VisibilityManagerSuite) TestGetWorkflowExecution() {
	request := &manager.GetWorkflowExecutionRequest{
		NamespaceID: testNamespaceUUID,
		Namespace:   testNamespace,
		RunID:       testWorkflowExecution.RunId,
		WorkflowID:  testWorkflowExecution.WorkflowId,
	}
	s.visibilityStore.EXPECT().GetWorkflowExecution(gomock.Any(), gomock.Any()).Return(
		&store.InternalGetWorkflowExecutionResponse{},
		nil,
	)
	s.metricsHandler.EXPECT().
		WithTags(
			metrics.OperationTag(metrics.VisibilityPersistenceGetWorkflowExecutionScope),
			metrics.VisibilityPluginNameTag(s.visibilityStore.GetName()),
			metrics.VisibilityIndexNameTag(s.visibilityStore.GetIndexName()),
		).
		Return(metrics.NoopMetricsHandler).Times(2)
	_, err := s.visibilityManager.GetWorkflowExecution(context.Background(), request)
	s.NoError(err)

	// no remaining tokens
	_, err = s.visibilityManager.GetWorkflowExecution(context.Background(), request)
	s.Equal(persistence.ErrPersistenceSystemLimitExceeded, err)
}

// TestTimeSkippingDecodedSearchAttributes verifies public booleans are decoded without mutating stored attributes.
func TestTimeSkippingDecodedSearchAttributes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		state       *commonpb.Payload
		enabled     bool
		hasDuration bool
		wantFlags   bool
		wantWarning bool
	}{
		{name: "missing"},
		{name: "null", state: sadefs.MustEncodeValue(nil, enumspb.INDEXED_VALUE_TYPE_KEYWORD)},
		{name: "disabled without duration", state: sadefs.MustEncodeValue("FF", enumspb.INDEXED_VALUE_TYPE_KEYWORD), wantFlags: true},
		{name: "disabled with duration", state: sadefs.MustEncodeValue("FT", enumspb.INDEXED_VALUE_TYPE_KEYWORD), hasDuration: true, wantFlags: true},
		{name: "enabled without duration", state: sadefs.MustEncodeValue("TF", enumspb.INDEXED_VALUE_TYPE_KEYWORD), enabled: true, wantFlags: true},
		{name: "enabled with duration", state: sadefs.MustEncodeValue("TT", enumspb.INDEXED_VALUE_TYPE_KEYWORD), enabled: true, hasDuration: true, wantFlags: true},
		{name: "invalid state", state: sadefs.MustEncodeValue("01", enumspb.INDEXED_VALUE_TYPE_KEYWORD), wantWarning: true},
		{name: "empty state", state: sadefs.MustEncodeValue("", enumspb.INDEXED_VALUE_TYPE_KEYWORD), wantWarning: true},
		{name: "whitespace state", state: sadefs.MustEncodeValue(" ", enumspb.INDEXED_VALUE_TYPE_KEYWORD), wantWarning: true},
		{name: "invalid payload type", state: sadefs.MustEncodeValue(true, enumspb.INDEXED_VALUE_TYPE_BOOL), wantWarning: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			paused := sadefs.MustEncodeValue(false, enumspb.INDEXED_VALUE_TYPE_BOOL)
			attributes := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{sadefs.TemporalSchedulePaused: paused}}
			if tc.state != nil {
				attributes.IndexedFields[sadefs.TemporalTimeSkippingState] = tc.state
			}
			workflowID := testWorkflowExecution.GetWorkflowId()
			runID := testWorkflowExecution.GetRunId()
			logger := log.NewMockLogger(gomock.NewController(t))
			if tc.wantWarning {
				logger.EXPECT().Warn("Unable to decode time-skipping visibility state", tag.WorkflowID(workflowID), tag.WorkflowRunID(runID), gomock.Any())
			}
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			visManager := newVisibilityManagerImpl(nil, logger, metricsHandler, searchattribute.NewTestMapperProvider(nil), nil, nil)
			response, err := visManager.convertInternalListResponse(&store.InternalListExecutionsResponse{
				Executions: []*store.InternalExecutionInfo{{
					WorkflowID:       workflowID,
					RunID:            runID,
					SearchAttributes: attributes,
				}},
			}, testNamespace)
			require.NoError(t, err)
			require.Len(t, response.Executions, 1)
			info := response.Executions[0]
			expected := map[string]*commonpb.Payload{sadefs.TemporalSchedulePaused: paused}
			if tc.wantFlags {
				expected[sadefs.TemporalTimeSkippingEnabled] = sadefs.MustEncodeValue(tc.enabled, enumspb.INDEXED_VALUE_TYPE_BOOL)
				expected[sadefs.TemporalTimeSkippingHasSkippedDuration] = sadefs.MustEncodeValue(tc.hasDuration, enumspb.INDEXED_VALUE_TYPE_BOOL)
			}
			require.Equal(t, expected, info.GetSearchAttributes().GetIndexedFields())
			require.NotContains(t, attributes.IndexedFields, sadefs.TemporalTimeSkippingHasSkippedDuration)
			require.NotContains(t, attributes.IndexedFields, sadefs.TemporalTimeSkippingEnabled)
			recordings := capture.SnapshotMetric(metrics.ExecutionTimeSkippingTransitionedErrorCounter.Name())
			if tc.wantWarning {
				require.Len(t, recordings, 1)
				require.Equal(t, int64(1), recordings[0].Value)
			} else {
				require.Empty(t, recordings)
			}
		})
	}
}
