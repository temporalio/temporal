package activity

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	test "go.temporal.io/server/common/testing"
	"google.golang.org/protobuf/types/known/durationpb"
)

type hasRequestID interface {
	GetRequestId() string
}

func TestStandaloneActivityOperatorCommandsDisabled(t *testing.T) {
	h := &frontendHandler{
		config: &Config{
			BlobSizeLimitError:                       defaultBlobSizeLimitError,
			BlobSizeLimitWarn:                        defaultBlobSizeLimitWarn,
			DefaultActivityRetryPolicy:               dynamicconfig.GetTypedPropertyFnFilteredByNamespace(getDefaultRetrySettings("")),
			Enabled:                                  dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
			EnableStandaloneActivityOperatorCommands: dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
			MaxIDLengthLimit:                         func() int { return defaultMaxIDLengthLimit },
		},
		logger: log.NewNoopLogger(),
	}

	tests := []struct {
		name       string
		standalone func() error
		workflow   func() error
	}{
		{
			name: "pause",
			standalone: func() error {
				_, err := h.PauseActivityExecution(t.Context(), &workflowservice.PauseActivityExecutionRequest{Namespace: defaultNamespaceID})
				return err
			},
			workflow: func() error {
				_, err := h.PauseActivityExecution(t.Context(), &workflowservice.PauseActivityExecutionRequest{Namespace: defaultNamespaceID, WorkflowId: "workflow-id"})
				return err
			},
		},
		{
			name: "unpause",
			standalone: func() error {
				_, err := h.UnpauseActivityExecution(t.Context(), &workflowservice.UnpauseActivityExecutionRequest{Namespace: defaultNamespaceID})
				return err
			},
			workflow: func() error {
				_, err := h.UnpauseActivityExecution(t.Context(), &workflowservice.UnpauseActivityExecutionRequest{Namespace: defaultNamespaceID, WorkflowId: "workflow-id"})
				return err
			},
		},
		{
			name: "reset",
			standalone: func() error {
				_, err := h.ResetActivityExecution(t.Context(), &workflowservice.ResetActivityExecutionRequest{Namespace: defaultNamespaceID})
				return err
			},
			workflow: func() error {
				_, err := h.ResetActivityExecution(t.Context(), &workflowservice.ResetActivityExecutionRequest{Namespace: defaultNamespaceID, WorkflowId: "workflow-id"})
				return err
			},
		},
		{
			name: "update options",
			standalone: func() error {
				_, err := h.UpdateActivityExecutionOptions(t.Context(), &workflowservice.UpdateActivityExecutionOptionsRequest{Namespace: defaultNamespaceID})
				return err
			},
			workflow: func() error {
				_, err := h.UpdateActivityExecutionOptions(t.Context(), &workflowservice.UpdateActivityExecutionOptionsRequest{Namespace: defaultNamespaceID, WorkflowId: "workflow-id"})
				return err
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h.config.EnableStandaloneActivityOperatorCommands = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false)
			require.ErrorIs(t, test.standalone(), ErrStandaloneActivityOperatorCommandsDisabled)

			h.config.EnableStandaloneActivityOperatorCommands = dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true)
			require.ErrorContains(t, test.standalone(), "activity ID is required")
			require.ErrorContains(t, test.workflow(), "activity ID is required")
		})
	}
}

// TestRequestIdStableAcrossRetries verifies that a request ID is re-used
// across retries, even if server-generated.
func TestRequestIdStableAcrossRetries(t *testing.T) {
	h := &frontendHandler{
		config: &Config{
			BlobSizeLimitError:         defaultBlobSizeLimitError,
			BlobSizeLimitWarn:          defaultBlobSizeLimitWarn,
			MaxIDLengthLimit:           func() int { return defaultMaxIDLengthLimit },
			DefaultActivityRetryPolicy: getDefaultRetrySettings,
			MaxUserMetadataDetailsSize: defaultMaxUserMetadataDetailsSize,
			MaxUserMetadataSummarySize: defaultMaxUserMetadataSummarySize,
		},
		linkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
		logger:        log.NewNoopLogger(),
	}
	nsID := namespace.ID("test-namespace-id")

	newReq := func(requestId string) *workflowservice.StartActivityExecutionRequest {
		return &workflowservice.StartActivityExecutionRequest{
			Namespace:  "test-namespace",
			ActivityId: "test-activity",
			ActivityType: &commonpb.ActivityType{
				Name: "test-type",
			},
			TaskQueue: &taskqueuepb.TaskQueue{
				Name: "test-queue",
			},
			StartToCloseTimeout: durationpb.New(time.Minute),
			RequestId:           requestId,
		}
	}

	// Simulate two RetryableInterceptor attempts: both call
	// validateAndPopulateStartRequest with the same request pointer.
	validateTwoAttempts := func(t *testing.T, req *workflowservice.StartActivityExecutionRequest) {
		t.Helper()
		clone1, err := h.validateAndPopulateStartRequest(context.Background(), req, nsID)
		require.NoError(t, err)
		require.NotEmpty(t, clone1.RequestId)

		clone2, err := h.validateAndPopulateStartRequest(context.Background(), req, nsID)
		require.NoError(t, err)
		require.Equal(t, clone1.RequestId, clone2.RequestId)
	}

	// validateTwice calls validate twice and asserts the request ID is stable.
	validateTwice := func(t *testing.T, req hasRequestID, validate func() error) {
		t.Helper()
		require.NoError(t, validate())
		require.NotEmpty(t, req.GetRequestId())
		firstID := req.GetRequestId()
		require.NoError(t, validate())
		require.Equal(t, firstID, req.GetRequestId())
	}

	t.Run("start/server-generated", func(t *testing.T) {
		validateTwoAttempts(t, newReq(""))
	})

	t.Run("start/client-provided", func(t *testing.T) {
		validateTwoAttempts(t, newReq("my-request-id"))
	})

	t.Run("terminate/server-generated", func(t *testing.T) {
		req := &workflowservice.TerminateActivityExecutionRequest{
			Namespace:  "test-namespace",
			ActivityId: "test-activity",
		}
		validateTwice(t, req, func() error {
			return validateAndNormalizeTerminateActivityExecutionRequest(
				req, defaultMaxIDLengthLimit, defaultBlobSizeLimitError, defaultBlobSizeLimitWarn, log.NewNoopLogger())
		})
	})

	t.Run("cancel/server-generated", func(t *testing.T) {
		req := &workflowservice.RequestCancelActivityExecutionRequest{
			Namespace:  "test-namespace",
			ActivityId: "test-activity",
		}
		validateTwice(t, req, func() error {
			return validateAndNormalizeRequestCancelActivityExecutionRequest(
				req, defaultMaxIDLengthLimit, defaultBlobSizeLimitError, defaultBlobSizeLimitWarn, log.NewNoopLogger())
		})
	})

	t.Run("unpause/server-generated", func(t *testing.T) {
		req := &workflowservice.UnpauseActivityExecutionRequest{
			Namespace:  "test-namespace",
			ActivityId: "test-activity",
		}
		validateTwice(t, req, func() error {
			return validateAndNormalizeUnpauseActivityExecutionRequest(req, defaultMaxIDLengthLimit)
		})
	})

	t.Run("reset/server-generated", func(t *testing.T) {
		req := &workflowservice.ResetActivityExecutionRequest{
			Namespace:  "test-namespace",
			ActivityId: "test-activity",
		}
		validateTwice(t, req, func() error {
			return validateAndNormalizeResetActivityExecutionRequest(req, defaultMaxIDLengthLimit)
		})
	})

	t.Run("update-options/server-generated", func(t *testing.T) {
		req := &workflowservice.UpdateActivityExecutionOptionsRequest{
			Namespace:       "test-namespace",
			ActivityId:      "test-activity",
			RestoreOriginal: true,
		}
		validateTwice(t, req, func() error {
			return validateAndNormalizeUpdateActivityExecutionOptionsRequest(req, getDefaultRetrySettings, defaultMaxIDLengthLimit)
		})
	})
}

func TestEagerStartFallback(t *testing.T) {
	newHandler := func(eagerEnabled bool) *frontendHandler {
		return &frontendHandler{
			config: &Config{
				BlobSizeLimitError:         defaultBlobSizeLimitError,
				BlobSizeLimitWarn:          defaultBlobSizeLimitWarn,
				DefaultActivityRetryPolicy: getDefaultRetrySettings,
				EnableEagerStart:           dynamicconfig.GetBoolPropertyFnFilteredByNamespace(eagerEnabled),
				MaxIDLengthLimit:           func() int { return defaultMaxIDLengthLimit },
				MaxUserMetadataDetailsSize: defaultMaxUserMetadataDetailsSize,
				MaxUserMetadataSummarySize: defaultMaxUserMetadataSummarySize,
				StartDelayEnabled:          dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
			},
			linkValidator:  test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
			logger:         log.NewNoopLogger(),
			metricsHandler: metrics.NoopMetricsHandler,
		}
	}

	newRequest := func() *workflowservice.StartActivityExecutionRequest {
		return &workflowservice.StartActivityExecutionRequest{
			Namespace:             "test-namespace",
			RequestEagerExecution: true,
			ActivityId:            "test-activity",
			ActivityType:          &commonpb.ActivityType{Name: "test-type"},
			TaskQueue:             &taskqueuepb.TaskQueue{Name: "test-queue"},
			StartToCloseTimeout:   durationpb.New(time.Minute),
		}
	}

	t.Run("enabled", func(t *testing.T) {
		req, err := newHandler(true).validateAndPopulateStartRequest(context.Background(), newRequest(), "test-namespace-id")
		require.NoError(t, err)
		require.True(t, req.GetRequestEagerExecution())
	})

	t.Run("namespace disabled", func(t *testing.T) {
		req, err := newHandler(false).validateAndPopulateStartRequest(context.Background(), newRequest(), "test-namespace-id")
		require.NoError(t, err)
		require.False(t, req.GetRequestEagerExecution())
	})

	t.Run("start delay", func(t *testing.T) {
		req := newRequest()
		req.StartDelay = durationpb.New(time.Minute)
		req, err := newHandler(true).validateAndPopulateStartRequest(context.Background(), req, "test-namespace-id")
		require.NoError(t, err)
		require.False(t, req.GetRequestEagerExecution())
	})
}

// TestStartRequestValidator covers the validator on its own, as callers other than the frontend handler use it.
func TestStartRequestValidator(t *testing.T) {
	t.Parallel()

	v := startRequestValidator{
		config: &Config{
			BlobSizeLimitError:         defaultBlobSizeLimitError,
			BlobSizeLimitWarn:          defaultBlobSizeLimitWarn,
			MaxIDLengthLimit:           func() int { return defaultMaxIDLengthLimit },
			DefaultActivityRetryPolicy: getDefaultRetrySettings,
			MaxUserMetadataDetailsSize: defaultMaxUserMetadataDetailsSize,
			MaxUserMetadataSummarySize: defaultMaxUserMetadataSummarySize,
		},
		linkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
		logger:        log.NewNoopLogger(),
	}
	newRequest := func() *workflowservice.StartActivityExecutionRequest {
		return &workflowservice.StartActivityExecutionRequest{
			Namespace:           "test-namespace",
			ActivityId:          "test-activity",
			ActivityType:        &commonpb.ActivityType{Name: "test-type"},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: "test-queue"},
			StartToCloseTimeout: durationpb.New(time.Minute),
			RequestId:           "test-request-id",
		}
	}

	t.Run("returns a normalized clone", func(t *testing.T) {
		t.Parallel()
		req := newRequest()
		got, err := v.validateAndPopulate(t.Context(), req)
		require.NoError(t, err)
		require.NotSame(t, req, got)
		require.Equal(t, "test-request-id", got.GetRequestId())
		require.NotNil(t, got.GetRetryPolicy())
		// The input is left as the caller sent it.
		require.Nil(t, req.GetRetryPolicy())
	})

	t.Run("rejects an invalid request", func(t *testing.T) {
		t.Parallel()
		req := newRequest()
		req.ActivityType = nil
		_, err := v.validateAndPopulate(t.Context(), req)
		var invalidArgument *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgument)
	})
}
