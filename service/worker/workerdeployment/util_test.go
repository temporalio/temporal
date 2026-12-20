package workerdeployment

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/historyservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cache"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/history/consts"
	update2 "go.temporal.io/server/service/history/workflow/update"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// testMaxIDLengthLimit is the current default value used by dynamic config for
// MaxIDLengthLimit
const (
	testNamespace        = "deployment-test"
	testDeployment       = "A"
	testBuildID          = "xyz"
	testMaxIDLengthLimit = 1000
)

type (
	deploymentWorkflowClientSuite struct {
		suite.Suite
		*require.Assertions
		controller *gomock.Controller

		ns                 *namespace.Namespace
		mockNamespaceCache *namespace.MockRegistry
		mockHistoryClient  *historyservicemock.MockHistoryServiceClient
		VisibilityManager  *manager.MockVisibilityManager
		workerDeployment   *deploymentpb.Deployment
		deploymentClient   *ClientImpl
		sync.Mutex
	}
)

func (d *deploymentWorkflowClientSuite) SetupSuite() {
}

func (d *deploymentWorkflowClientSuite) TearDownSuite() {
}

func (d *deploymentWorkflowClientSuite) SetupTest() {
	d.Assertions = require.New(d.T())
	d.Lock()
	defer d.Unlock()
	d.controller = gomock.NewController(d.T())
	d.controller = gomock.NewController(d.T())
	d.ns, d.mockNamespaceCache = createMockNamespaceCache(d.controller, testNamespace)
	d.VisibilityManager = manager.NewMockVisibilityManager(d.controller)
	d.mockHistoryClient = historyservicemock.NewMockHistoryServiceClient(d.controller)
	d.workerDeployment = &deploymentpb.Deployment{
		SeriesName: testDeployment,
		BuildId:    testBuildID,
	}
	d.deploymentClient = &ClientImpl{
		logger:                        log.NewNoopLogger(),
		historyClient:                 d.mockHistoryClient,
		visibilityManager:             d.VisibilityManager,
		metricsHandler:                metrics.NoopMetricsHandler,
		highestRevSignaledToVersionWf: cache.New(128, nil),
	}

}

func createMockNamespaceCache(controller *gomock.Controller, nsName namespace.Name) (*namespace.Namespace, *namespace.MockRegistry) {
	ns := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: nsName.String()}, nil, "")
	mockNamespaceCache := namespace.NewMockRegistry(controller)
	mockNamespaceCache.EXPECT().GetNamespaceByID(gomock.Any()).Return(ns, nil).AnyTimes()
	mockNamespaceCache.EXPECT().GetNamespaceName(gomock.Any()).Return(ns.Name(), nil).AnyTimes()
	return ns, mockNamespaceCache
}

func (d *deploymentWorkflowClientSuite) newWorkerDeploymentVisibilityExecution(
	deploymentName string,
	runID string,
	startTime time.Time,
	createTime time.Time,
	currentVersion string,
) *workflowpb.WorkflowExecutionInfo {
	payload, err := sdk.PreferProtoDataConverter.ToPayload(&deploymentspb.WorkerDeploymentWorkflowMemo{
		DeploymentName: deploymentName,
		CreateTime:     timestamppb.New(createTime),
		RoutingConfig: &deploymentpb.RoutingConfig{
			CurrentVersion: currentVersion,
		},
	})
	d.Require().NoError(err)

	return &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{
			WorkflowId: GenerateDeploymentWorkflowID(deploymentName),
			RunId:      runID,
		},
		StartTime: timestamppb.New(startTime),
		Memo: &commonpb.Memo{
			Fields: map[string]*commonpb.Payload{
				WorkerDeploymentMemoField: payload,
			},
		},
	}
}

func TestDeploymentWorkflowClientSuite(t *testing.T) {
	d := new(deploymentWorkflowClientSuite)
	suite.Run(t, d)
}

func (d *deploymentWorkflowClientSuite) TestListWorkerDeployments_CollapsesDuplicateRunsWithinPage_NewestRunHasNoMemoYet() {
	createTime := time.Date(2026, time.July, 15, 12, 0, 0, 0, time.UTC)
	oldRunStartTime := createTime
	newRunStartTime := createTime.Add(time.Second)
	requestPageToken := []byte("request-page-token")
	nextPageToken := []byte("next-page-token")
	newExecution := d.newWorkerDeploymentVisibilityExecution(testDeployment, "new-run", newRunStartTime, createTime, "new-version")
	// The newest run is a freshly started execution that hasn't upserted its memo yet, so it
	// surfaces via the memo-nil fallback. Dedup still keeps it (newest start wins), and its summary
	// is the synthesized Unversioned placeholder, which is the correct transient state.
	newExecution.Memo = nil

	d.VisibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID:   d.ns.ID(),
		Namespace:     d.ns.Name(),
		PageSize:      10,
		NextPageToken: requestPageToken,
		Query:         WorkerDeploymentVisibilityBaseListQuery,
	}).Return(
		&manager.ListWorkflowExecutionsResponse{
			Executions: []*workflowpb.WorkflowExecutionInfo{
				newExecution,
				d.newWorkerDeploymentVisibilityExecution(testDeployment, "old-run", oldRunStartTime, createTime, "old-version"),
			},
			NextPageToken: nextPageToken,
		},
		nil,
	)

	summaries, actualNextPageToken, err := d.deploymentClient.ListWorkerDeployments(context.Background(), d.ns, 10, requestPageToken)
	d.Require().NoError(err)
	d.Require().Len(summaries, 1)
	d.Equal(testDeployment, summaries[0].GetName())
	d.Equal(newRunStartTime, summaries[0].GetCreateTime().AsTime())
	//nolint:staticcheck // SA1019: worker versioning v0.31
	d.Equal(worker_versioning.UnversionedVersionId, summaries[0].GetRoutingConfig().GetCurrentVersion())
	d.Equal(nextPageToken, actualNextPageToken)
}

func (d *deploymentWorkflowClientSuite) TestListWorkerDeployments_KeepsNewestRunAndPreservesOrderWithinPage() {
	oldCreateTime := time.Date(2026, time.July, 15, 12, 0, 0, 0, time.UTC)
	newCreateTime := oldCreateTime.Add(time.Hour)
	otherDeployment := testDeployment + "-other"
	oldExecution := d.newWorkerDeploymentVisibilityExecution(testDeployment, "old-run", oldCreateTime, oldCreateTime, "old-version")

	d.VisibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID: d.ns.ID(),
		Namespace:   d.ns.Name(),
		PageSize:    10,
		Query:       WorkerDeploymentVisibilityBaseListQuery,
	}).Return(
		&manager.ListWorkflowExecutionsResponse{
			Executions: []*workflowpb.WorkflowExecutionInfo{
				oldExecution,
				d.newWorkerDeploymentVisibilityExecution(otherDeployment, "other-run", oldCreateTime.Add(30*time.Minute), oldCreateTime, "other-version"),
				d.newWorkerDeploymentVisibilityExecution(testDeployment, "new-run", newCreateTime, newCreateTime, "new-version"),
			},
		},
		nil,
	)

	summaries, _, err := d.deploymentClient.ListWorkerDeployments(context.Background(), d.ns, 10, nil)
	d.Require().NoError(err)
	d.Require().Len(summaries, 2)
	d.Equal(testDeployment, summaries[0].GetName())
	d.Equal(newCreateTime, summaries[0].GetCreateTime().AsTime())
	//nolint:staticcheck // SA1019: worker versioning v0.31
	d.Equal("new-version", summaries[0].GetRoutingConfig().GetCurrentVersion())
	d.Equal(otherDeployment, summaries[1].GetName())
}

func (d *deploymentWorkflowClientSuite) TestListWorkerDeployments_DoesNotCollapseDuplicatesAcrossPages() {
	createTime := time.Date(2026, time.July, 15, 12, 0, 0, 0, time.UTC)
	nextPageToken := []byte("next-page-token")

	gomock.InOrder(
		d.VisibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), &manager.ListWorkflowExecutionsRequestV2{
			NamespaceID: d.ns.ID(),
			Namespace:   d.ns.Name(),
			PageSize:    1,
			Query:       WorkerDeploymentVisibilityBaseListQuery,
		}).Return(
			&manager.ListWorkflowExecutionsResponse{
				Executions: []*workflowpb.WorkflowExecutionInfo{
					d.newWorkerDeploymentVisibilityExecution(testDeployment, "new-run", createTime.Add(time.Second), createTime, "new-version"),
				},
				NextPageToken: nextPageToken,
			},
			nil,
		),
		d.VisibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), &manager.ListWorkflowExecutionsRequestV2{
			NamespaceID:   d.ns.ID(),
			Namespace:     d.ns.Name(),
			PageSize:      1,
			NextPageToken: nextPageToken,
			Query:         WorkerDeploymentVisibilityBaseListQuery,
		}).Return(
			&manager.ListWorkflowExecutionsResponse{
				Executions: []*workflowpb.WorkflowExecutionInfo{
					d.newWorkerDeploymentVisibilityExecution(testDeployment, "old-run", createTime, createTime, "old-version"),
				},
			},
			nil,
		),
	)

	firstPage, actualNextPageToken, err := d.deploymentClient.ListWorkerDeployments(context.Background(), d.ns, 1, nil)
	d.Require().NoError(err)
	d.Require().Len(firstPage, 1)
	//nolint:staticcheck // SA1019: worker versioning v0.31
	d.Equal("new-version", firstPage[0].GetRoutingConfig().GetCurrentVersion())
	d.Equal(nextPageToken, actualNextPageToken)

	secondPage, actualNextPageToken, err := d.deploymentClient.ListWorkerDeployments(context.Background(), d.ns, 1, actualNextPageToken)
	d.Require().NoError(err)
	d.Require().Len(secondPage, 1)
	d.Equal(testDeployment, secondPage[0].GetName())
	//nolint:staticcheck // SA1019: worker versioning v0.31
	d.Equal("old-version", secondPage[0].GetRoutingConfig().GetCurrentVersion())
	d.Empty(actualNextPageToken)
}

func (d *deploymentWorkflowClientSuite) TestValidateVersionWfParams() {
	testCases := []struct {
		Description   string
		FieldName     string
		Input         string
		ExpectedError error
	}{
		{
			Description:   "Empty Field",
			FieldName:     worker_versioning.WorkerDeploymentNameFieldName,
			Input:         "",
			ExpectedError: serviceerror.NewInvalidArgument("WorkerDeploymentName cannot be empty"),
		},
		{
			Description:   "Large Field",
			FieldName:     worker_versioning.WorkerDeploymentNameFieldName,
			Input:         strings.Repeat("s", 1000),
			ExpectedError: serviceerror.NewInvalidArgument("size of WorkerDeploymentName larger than the maximum allowed"),
		},
		{
			Description:   "Valid field",
			FieldName:     worker_versioning.WorkerDeploymentNameFieldName,
			Input:         "A",
			ExpectedError: nil,
		},
		{
			Description:   "Invalid buildID",
			FieldName:     worker_versioning.WorkerDeploymentBuildIDFieldName,
			Input:         "__unversioned__",
			ExpectedError: serviceerror.NewInvalidArgument("BuildID cannot start with '__'"),
		},
		{
			Description:   "Invalid buildID",
			FieldName:     worker_versioning.WorkerDeploymentNameFieldName,
			Input:         "__my_dep",
			ExpectedError: serviceerror.NewInvalidArgument("WorkerDeploymentName cannot start with '__'"),
		},
		{
			Description:   "Valid buildID",
			FieldName:     worker_versioning.WorkerDeploymentBuildIDFieldName,
			Input:         "valid_build__id",
			ExpectedError: nil,
		},
		{
			Description:   "Invalid deploymentName",
			FieldName:     worker_versioning.WorkerDeploymentNameFieldName,
			Input:         "A/B",
			ExpectedError: nil,
		},
		{
			Description:   "Invalid deploymentName",
			FieldName:     worker_versioning.WorkerDeploymentNameFieldName,
			Input:         "A.B",
			ExpectedError: serviceerror.NewInvalidArgument("worker deployment name cannot contain '.'"),
		},
	}

	for _, test := range testCases {
		fieldName := test.FieldName
		field := test.Input
		err := validateVersionWfParams(fieldName, field, testMaxIDLengthLimit)

		if test.ExpectedError == nil {
			d.NoError(err)
			continue
		}

		var invalidArgument *serviceerror.InvalidArgument
		d.ErrorAs(err, &invalidArgument)
		d.Equal(test.ExpectedError.Error(), err.Error())
	}
}

func TestDecodeWorkerDeploymentMemoTolerateUnknownFields(t *testing.T) {
	t.Parallel()
	decodeAndValidateMemo(t, "testdata/memo_with_last_current_time.json", "test-deployment", "build-1")
}

func TestDecodeWorkerDeploymentMemoTolerateMissingFields(t *testing.T) {
	t.Parallel()
	decodeAndValidateMemo(t, "testdata/memo_without_last_current_time.json", "test-deployment", "build-1")
}

func decodeAndValidateMemo(t *testing.T, filePath, deploymentName, buildID string) {
	jsonData, err := os.ReadFile(filePath)
	require.NoError(t, err)

	// Create a payload with json/protobuf encoding (matching SDK's ProtoJSONPayloadConverter)
	payload := &commonpb.Payload{
		Metadata: map[string][]byte{
			"encoding":    []byte("json/protobuf"),
			"messageType": []byte("temporal.server.api.deployment.v1.WorkerDeploymentWorkflowMemo"),
		},
		Data: jsonData,
	}

	// Create a memo with the payload
	memo := &commonpb.Memo{
		Fields: map[string]*commonpb.Payload{
			WorkerDeploymentMemoField: payload,
		},
	}

	// Decode should succeed even if the payload contains unknown fields
	result, err := DecodeWorkerDeploymentMemo(memo)
	require.NoError(t, err)
	require.NotNil(t, result)

	// Verify known fields are decoded correctly
	require.Equal(t, deploymentName, result.DeploymentName)
	require.NotNil(t, result.CreateTime)
	require.NotNil(t, result.RoutingConfig)
	require.Equal(t, deploymentName, result.RoutingConfig.GetCurrentDeploymentVersion().GetDeploymentName())
	require.Equal(t, buildID, result.RoutingConfig.GetCurrentDeploymentVersion().GetBuildId())
}

func TestMakeStartRequestSetsHighPriority(t *testing.T) {
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Name: testNamespace},
		nil,
		"",
	)

	request := makeStartRequest("request-id", "workflow-id", "identity", "workflow-type", ns, nil, nil)

	require.Equal(t, int32(workerDeploymentWorkflowPriorityKey), request.GetPriority().GetPriorityKey())
}

// Regression test for #11402.
func TestDefaultActivityOptionsBoundScheduleToClose(t *testing.T) {
	t.Parallel()

	// Every attempt should be able to run to its full timeout.
	retryBudget := time.Duration(defaultActivityOptions.RetryPolicy.MaximumAttempts) * defaultActivityOptions.StartToCloseTimeout
	require.Greater(t, defaultActivityOptions.ScheduleToCloseTimeout, retryBudget)
}

func TestIsRetryableUpdateError(t *testing.T) {
	t.Run("returns true for errUpdateInProgress", func(t *testing.T) {
		require.True(t, isRetryableUpdateError(errUpdateInProgress))
	})

	t.Run("returns true for errWorkflowHistoryTooLong", func(t *testing.T) {
		require.True(t, isRetryableUpdateError(errWorkflowHistoryTooLong))
	})

	t.Run("returns true for ErrWorkflowClosing", func(t *testing.T) {
		// consts.ErrWorkflowClosing is the actual error that matches by string comparison
		require.True(t, isRetryableUpdateError(consts.ErrWorkflowClosing))
	})

	t.Run("returns true for AbortedByServerErr", func(t *testing.T) {
		// update2.AbortedByServerErr is the actual error that matches by string comparison
		require.True(t, isRetryableUpdateError(update2.AbortedByServerErr))
	})

	t.Run("returns true for ResourceExhausted with CONCURRENT_LIMIT cause", func(t *testing.T) {
		err := &serviceerror.ResourceExhausted{
			Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT,
		}
		require.True(t, isRetryableUpdateError(err))
	})

	t.Run("returns true for ResourceExhausted with BUSY_WORKFLOW cause", func(t *testing.T) {
		err := &serviceerror.ResourceExhausted{
			Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
		}
		require.True(t, isRetryableUpdateError(err))
	})

	t.Run("returns false for ResourceExhausted with other causes", func(t *testing.T) {
		err := &serviceerror.ResourceExhausted{
			Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
		}
		require.False(t, isRetryableUpdateError(err))
	})

	t.Run("returns true for WorkflowNotReady error", func(t *testing.T) {
		err := serviceerror.NewWorkflowNotReady("test message")
		require.True(t, isRetryableUpdateError(err))
	})

	t.Run("handles MultiOperationExecution with nil entries without panic", func(t *testing.T) {
		// This is the critical test case - MultiOperationExecution can have nil entries
		// when one operation succeeds and another fails
		err := serviceerror.NewMultiOperationExecution("multi-op failed", []error{
			nil, // Start operation succeeded
			serviceerror.NewInvalidArgument("update failed"),
		})
		// Should not panic and should return false (InvalidArgument is not retryable)
		require.False(t, isRetryableUpdateError(err))
	})

	t.Run("returns true for MultiOperationExecution with retryable ResourceExhausted", func(t *testing.T) {
		err := serviceerror.NewMultiOperationExecution("multi-op failed", []error{
			serviceerror.NewInvalidArgument("start failed"),
			&serviceerror.ResourceExhausted{
				Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT,
			},
		})
		require.True(t, isRetryableUpdateError(err))
	})

	t.Run("handles MultiOperationExecution with mix of nil and retryable errors", func(t *testing.T) {
		err := serviceerror.NewMultiOperationExecution("multi-op failed", []error{
			nil, // First operation succeeded
			&serviceerror.ResourceExhausted{
				Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
			},
		})
		require.True(t, isRetryableUpdateError(err))
	})

	t.Run("returns true for MultiOperationExecution with ErrWorkflowClosing", func(t *testing.T) {
		err := serviceerror.NewMultiOperationExecution("multi-op failed", []error{
			nil, // Start operation succeeded
			consts.ErrWorkflowClosing,
		})
		require.True(t, isRetryableUpdateError(err))
	})

	t.Run("returns true for MultiOperationExecution with AbortedByServerErr", func(t *testing.T) {
		err := serviceerror.NewMultiOperationExecution("multi-op failed", []error{
			serviceerror.NewInvalidArgument("start failed"),
			update2.AbortedByServerErr,
		})
		require.True(t, isRetryableUpdateError(err))
	})

	t.Run("returns false for non-retryable errors", func(t *testing.T) {
		err := serviceerror.NewInvalidArgument("test error")
		require.False(t, isRetryableUpdateError(err))
	})
}

func TestIsRetryableQueryError(t *testing.T) {
	t.Run("returns false for Internal error", func(t *testing.T) {
		// Internal errors are considered retryable by api.IsRetryableError
		// but isRetryableQueryError explicitly excludes them
		err := serviceerror.NewInternal("internal error")
		require.False(t, isRetryableQueryError(err))
	})

	t.Run("returns true for Unavailable error", func(t *testing.T) {
		// Unavailable is retryable and not Internal
		err := serviceerror.NewUnavailable("service unavailable")
		require.True(t, isRetryableQueryError(err))
	})

	t.Run("returns true for consts.ErrStaleState", func(t *testing.T) {
		// This is one of the errors that api.IsRetryableError considers retryable
		require.True(t, isRetryableQueryError(consts.ErrStaleState))
	})

	t.Run("returns true for consts.ErrLocateCurrentWorkflowExecution", func(t *testing.T) {
		require.True(t, isRetryableQueryError(consts.ErrLocateCurrentWorkflowExecution))
	})

	t.Run("returns true for consts.ErrBufferedQueryCleared", func(t *testing.T) {
		require.True(t, isRetryableQueryError(consts.ErrBufferedQueryCleared))
	})

	t.Run("returns false for non-retryable errors", func(t *testing.T) {
		// InvalidArgument is not retryable
		err := serviceerror.NewInvalidArgument("invalid argument")
		require.False(t, isRetryableQueryError(err))
	})

	t.Run("returns false for NotFound error", func(t *testing.T) {
		err := serviceerror.NewNotFound("not found")
		require.False(t, isRetryableQueryError(err))
	})

	t.Run("returns false for AlreadyExists error", func(t *testing.T) {
		err := serviceerror.NewAlreadyExists("already exists")
		require.False(t, isRetryableQueryError(err))
	})

	t.Run("returns false for FailedPrecondition error", func(t *testing.T) {
		err := serviceerror.NewFailedPrecondition("failed precondition")
		require.False(t, isRetryableQueryError(err))
	})

	t.Run("returns false for wrapped Internal error", func(t *testing.T) {
		// Even if wrapped, Internal errors should be excluded
		internalErr := serviceerror.NewInternal("internal error")
		wrappedErr := fmt.Errorf("wrapped: %w", internalErr)
		require.False(t, isRetryableQueryError(wrappedErr))
	})

	t.Run("returns true for MultiOperationExecution with Unavailable error", func(t *testing.T) {
		// MultiOperationExecution with Unavailable (retryable, not Internal)
		err := serviceerror.NewMultiOperationExecution("multi-op", []error{
			serviceerror.NewUnavailable("unavailable"),
			nil,
		})
		require.True(t, isRetryableQueryError(err))
	})

	t.Run("returns true for MultiOperationExecution with Internal error", func(t *testing.T) {
		// api.IsRetryableError returns true for MultiOp with Internal errors
		err := serviceerror.NewMultiOperationExecution("multi-op", []error{
			serviceerror.NewInternal("internal error"),
			nil,
		})
		require.True(t, isRetryableQueryError(err))
	})

	t.Run("returns false for MultiOperationExecution with non-retryable errors", func(t *testing.T) {
		err := serviceerror.NewMultiOperationExecution("multi-op", []error{
			serviceerror.NewInvalidArgument("invalid"),
			serviceerror.NewNotFound("not found"),
		})
		require.False(t, isRetryableQueryError(err))
	})
}

func TestDescribeVersionFailedPrecondition(t *testing.T) {
	version := "deployment.build-id"
	testCases := []struct {
		name        string
		err         error
		expectedMsg string
	}{
		{
			name:        "version not found",
			err:         serviceerror.NewNotFound("Worker Deployment Version not found"),
			expectedMsg: "Version deployment.build-id not found in deployment",
		},
		{
			name: "describe failed",
			err: &serviceerror.ResourceExhausted{
				Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
				Message: "too many requests issued to Worker Deployment 'deployment'",
			},
			expectedMsg: "Failed to describe version deployment.build-id while checking for missing task queues: too many requests issued to Worker Deployment 'deployment'",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := describeVersionFailedPrecondition(version, tc.err)

			var failedPrecondition *serviceerror.FailedPrecondition
			require.ErrorAs(t, err, &failedPrecondition)
			require.EqualError(t, err, tc.expectedMsg)
		})
	}
}

// TestSignalVersionReactivation_RequestIdFormat verifies that SignalVersionReactivation
// produces a deterministic UUID v5 RequestId derived from the revision number. Every
// history pod that observes the same revisionNumber must produce the same RequestId so
// the receiver collapses concurrent signals on the same dedup key.
func (d *deploymentWorkflowClientSuite) TestSignalVersionReactivation_RequestIdFormat() {
	testCases := []struct {
		name           string
		deploymentName string
		buildID        string
		revisionNumber int64
	}{
		{
			name:           "non-zero revision",
			deploymentName: "my-deployment",
			buildID:        "build-42",
			revisionNumber: 7,
		},
		{
			// Distinct (deployment, build) from other cases so per-pod dedup in the client
			// doesn't skip this call. Only the RequestId format is under test here.
			name:           "zero revision (legacy format / never synced)",
			deploymentName: "legacy-deployment",
			buildID:        "legacy-build",
			revisionNumber: 0,
		},
		{
			name:           "same revision, different deployment/build — same RequestId (workflow scoping comes from WorkflowID)",
			deploymentName: "other-deployment",
			buildID:        "build-1",
			revisionNumber: 7,
		},
	}

	uuidRe := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	reqIDsByRevision := map[int64]string{}

	for _, tc := range testCases {
		d.Run(tc.name, func() {
			var capturedReqID string
			d.mockHistoryClient.EXPECT().
				SignalWorkflowExecution(gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, req *historyservice.SignalWorkflowExecutionRequest, _ ...grpc.CallOption) (*historyservice.SignalWorkflowExecutionResponse, error) {
					capturedReqID = req.GetSignalRequest().GetRequestId()
					d.Equal(ReactivateVersionSignalName, req.GetSignalRequest().GetSignalName())
					d.Equal(GenerateVersionWorkflowID(tc.deploymentName, tc.buildID), req.GetSignalRequest().GetWorkflowExecution().GetWorkflowId())
					return &historyservice.SignalWorkflowExecutionResponse{}, nil
				})

			err := d.deploymentClient.SignalVersionReactivation(
				context.Background(),
				d.ns,
				tc.deploymentName,
				tc.buildID,
				tc.revisionNumber,
			)
			d.NoError(err)

			// RequestId must be a UUID v5 (the "5" in the third group marks name-based SHA-1).
			d.Regexp(uuidRe, capturedReqID)

			// Determinism: identical revisionNumber across calls must produce identical RequestIds,
			// regardless of deploymentName/buildID.
			if prev, ok := reqIDsByRevision[tc.revisionNumber]; ok {
				d.Equal(prev, capturedReqID)
			} else {
				reqIDsByRevision[tc.revisionNumber] = capturedReqID
			}
		})
	}
}

// TestSignalVersionReactivation_DedupsByRevision verifies the per-pod dedup in
// SignalVersionReactivation: once a revision (or higher) has been signaled for a given
// version workflow, subsequent calls at the same-or-lower revision skip the RPC.
func (d *deploymentWorkflowClientSuite) TestSignalVersionReactivation_DedupsByRevision() {
	const (
		dep   = "my-deployment"
		build = "build-1"
	)

	// First call fires.
	d.mockHistoryClient.EXPECT().
		SignalWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&historyservice.SignalWorkflowExecutionResponse{}, nil).
		Times(1)
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 5))

	// Same revision → skip (no mock call expected; gomock fails if called).
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 5))

	// Lower revision → skip.
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 3))

	// Higher revision → fires again.
	d.mockHistoryClient.EXPECT().
		SignalWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&historyservice.SignalWorkflowExecutionResponse{}, nil).
		Times(1)
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 7))

	// Same-or-lower after the higher rev → still skipped.
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 7))
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 5))
}

// TestSignalVersionReactivation_DedupIsolatedPerVersion verifies the dedup key includes
// (namespaceID, deploymentName, buildID) — different version workflows do not share state.
func (d *deploymentWorkflowClientSuite) TestSignalVersionReactivation_DedupIsolatedPerVersion() {
	d.mockHistoryClient.EXPECT().
		SignalWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&historyservice.SignalWorkflowExecutionResponse{}, nil).
		Times(3)

	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, "dep-a", "build-1", 5))
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, "dep-b", "build-1", 5))
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, "dep-a", "build-2", 5))
}

// TestSignalVersionReactivation_FailureAllowsRetry verifies that a failed signal does NOT
// record the revision in the cache — a subsequent call for the same revision retries.
func (d *deploymentWorkflowClientSuite) TestSignalVersionReactivation_FailureAllowsRetry() {
	const (
		dep   = "my-deployment"
		build = "build-1"
	)

	// First attempt fails.
	failErr := serviceerror.NewUnavailable("downstream unavailable")
	d.mockHistoryClient.EXPECT().
		SignalWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(nil, failErr).
		Times(1)
	err := d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 5)
	d.Error(err)

	// Retry at the same revision must hit the wire again (cache not recorded on failure).
	d.mockHistoryClient.EXPECT().
		SignalWorkflowExecution(gomock.Any(), gomock.Any()).
		Return(&historyservice.SignalWorkflowExecutionResponse{}, nil).
		Times(1)
	d.NoError(d.deploymentClient.SignalVersionReactivation(context.Background(), d.ns, dep, build, 5))
}

func TestDeploymentLimitReachedMetricIsEmitted(t *testing.T) {
	for _, tc := range []struct {
		name          string
		failureType   string
		wantLimitType string
	}{
		{name: "task queues per version", failureType: errMaxTaskQueuesInVersionType, wantLimitType: "task_queues"},
		{name: "versions per deployment", failureType: errTooManyVersions, wantLimitType: "versions"},
		{name: "deployments per namespace", wantLimitType: "deployments"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			client := &ClientImpl{metricsHandler: handler}
			var err error
			if tc.failureType != "" {
				// Task-queue and version limits arrive as typed workflow failures.
				outcome := &updatepb.Outcome{Value: &updatepb.Outcome_Failure{Failure: &failurepb.Failure{
					Message: "limit exceeded",
					FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
						ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: tc.failureType},
					},
				}}}
				err = client.handleRegisterVersionFailures("ns-limit-test", outcome)
			} else {
				// Deployment creation rejects the request when the namespace is already at its limit.
				controller := gomock.NewController(t)
				historyClient := historyservicemock.NewMockHistoryServiceClient(controller)
				visibility := manager.NewMockVisibilityManager(controller)
				client.logger = log.NewNoopLogger()
				client.historyClient = historyClient
				client.visibilityManager = visibility
				client.maxIDLengthLimit = dynamicconfig.GetIntPropertyFn(1000)
				client.maxDeployments = dynamicconfig.GetIntPropertyFnFilteredByNamespace(2)
				ns := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Name: "ns-limit-test"}, nil, "")
				historyClient.EXPECT().QueryWorkflow(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("deployment absent"))
				visibility.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{Count: 2}, nil)
				_, err = client.CreateWorkerDeployment(context.Background(), ns, "deployment", "identity", "request")
			}

			// Check the emitted label strings so existing queries remain compatible when tag constants change.
			var exhausted *serviceerror.ResourceExhausted
			require.ErrorAs(t, err, &exhausted)
			require.Equal(t, enumspb.RESOURCE_EXHAUSTED_CAUSE_WORKER_DEPLOYMENT_LIMITS, exhausted.Cause)
			recordings := capture.SnapshotMetric(metrics.WorkerDeploymentLimitExceeded.Name())
			require.Len(t, recordings, 1)
			require.Equal(t, int64(1), recordings[0].Value)
			require.Equal(t, map[string]string{"namespace": "ns-limit-test", "limit_type": tc.wantLimitType}, recordings[0].Tags)
		})
	}
}

// Routing updates record version-limit failures for both current and ramping versions.
func (d *deploymentWorkflowClientSuite) TestVersionLimitMetricIsEmittedForRoutingUpdates() {
	for _, operation := range []string{"set current", "set ramping"} {
		d.Run(operation, func() {
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			defer handler.StopCapture(capture)
			d.deploymentClient.metricsHandler = handler
			d.deploymentClient.maxIDLengthLimit = dynamicconfig.GetIntPropertyFn(1000)

			// An existing deployment rejects the new version requested with allowNoPollers.
			d.mockHistoryClient.EXPECT().DescribeWorkflowExecution(gomock.Any(), gomock.Any()).Return(
				&historyservice.DescribeWorkflowExecutionResponse{
					WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
				}, nil)
			failure := &updatepb.Outcome{Value: &updatepb.Outcome_Failure{Failure: &failurepb.Failure{
				Message: "version limit reached",
				FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
					ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: errTooManyVersions},
				},
			}}}
			d.mockHistoryClient.EXPECT().ExecuteMultiOperation(gomock.Any(), gomock.Any()).Return(
				&historyservice.ExecuteMultiOperationResponse{Responses: []*historyservice.ExecuteMultiOperationResponse_Response{
					{Response: &historyservice.ExecuteMultiOperationResponse_Response_StartWorkflow{StartWorkflow: &historyservice.StartWorkflowExecutionResponse{}}},
					{Response: &historyservice.ExecuteMultiOperationResponse_Response_UpdateWorkflow{UpdateWorkflow: &historyservice.UpdateWorkflowExecutionResponse{
						Response: &workflowservice.UpdateWorkflowExecutionResponse{
							Stage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED, Outcome: failure,
						},
					}}},
				}}, nil)

			var err error
			if operation == "set current" {
				_, err = d.deploymentClient.SetCurrentVersion(d.T().Context(), d.ns, testDeployment, "A.xyz", "identity", false, nil, true)
			} else {
				_, err = d.deploymentClient.SetRampingVersion(d.T().Context(), d.ns, testDeployment, "A.xyz", 50, "identity", false, nil, true)
			}

			var internal *serviceerror.Internal
			d.Require().ErrorAs(err, &internal)
			d.Require().Equal("version limit reached", internal.Message)
			recordings := capture.SnapshotMetric(metrics.WorkerDeploymentLimitExceeded.Name())
			d.Require().Len(recordings, 1)
			d.Require().Equal(int64(1), recordings[0].Value)
			d.Require().Equal(map[string]string{"namespace": testNamespace, "limit_type": "versions"}, recordings[0].Tags)
		})
	}
}
