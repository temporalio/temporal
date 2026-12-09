package activity

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/common/testing/await"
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

func TestServerBatchBufferUsesSettingsFromFirstItem(t *testing.T) {
	t.Parallel()
	timeSource := clock.NewEventTimeSource()
	flushed := make(chan []*serverBatchEntry, 2)
	buffer := newServerBatchBuffer(timeSource, func(_ serverBatchKey, entries []*serverBatchEntry) {
		flushed <- entries
	})
	key := serverBatchKey{namespaceID: "ns", taskQueue: "queue", activityType: "type"}
	req := func(id string) *workflowservice.StartActivityExecutionRequest {
		return &workflowservice.StartActivityExecutionRequest{ActivityId: id}
	}

	_, err := buffer.enqueue(t.Context(), key, req("one"), 2, 50*time.Millisecond)
	require.NoError(t, err)
	_, err = buffer.enqueue(t.Context(), key, req("two"), 1, time.Millisecond)
	require.NoError(t, err)
	first := await.Rcv(t, flushed)
	require.Len(t, first, 2)
	require.Equal(t, "one", first[0].request.GetActivityId())
	require.Equal(t, "two", first[1].request.GetActivityId())

	_, err = buffer.enqueue(t.Context(), key, req("three"), 4, 25*time.Millisecond)
	require.NoError(t, err)
	timeSource.Advance(25 * time.Millisecond)
	second := await.Rcv(t, flushed)
	require.Len(t, second, 1)
	require.Equal(t, "three", second[0].request.GetActivityId())
}

func TestServerBatchBufferRejectsCancelledRequest(t *testing.T) {
	t.Parallel()
	buffer := newServerBatchBuffer(clock.NewEventTimeSource(), func(serverBatchKey, []*serverBatchEntry) {})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := buffer.enqueue(ctx, serverBatchKey{}, &workflowservice.StartActivityExecutionRequest{}, 1, 0)
	require.ErrorIs(t, err, context.Canceled)
}

func TestServerBatchBufferTimerDoesNotWaitForBufferLock(t *testing.T) {
	t.Parallel()
	timeSource := clock.NewEventTimeSource()
	flushed := make(chan []*serverBatchEntry, 1)
	buffer := newServerBatchBuffer(timeSource, func(_ serverBatchKey, entries []*serverBatchEntry) {
		flushed <- entries
	})
	request := &workflowservice.StartActivityExecutionRequest{ActivityId: "one"}
	entry, err := buffer.enqueue(t.Context(), serverBatchKey{}, request, 2, time.Millisecond)
	require.NoError(t, err)

	buffer.mu.Lock()
	advanced := make(chan struct{})
	go func() {
		timeSource.Advance(time.Millisecond)
		close(advanced)
	}()
	// The timeout is a deadlock watchdog. Advancing the clock must return while the lock is held.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	advancedWhileLocked := true
	select {
	case <-advanced:
	case <-ctx.Done():
		advancedWhileLocked = false
	}
	buffer.mu.Unlock()
	require.True(t, advancedWhileLocked, "advancing the clock waited for the buffer lock")
	require.Equal(t, []*serverBatchEntry{entry}, await.Rcv(t, flushed))
}

type serverBatchObservedContext struct {
	context.Context
	checked chan struct{}
}

func (c serverBatchObservedContext) Err() error {
	err := c.Context.Err()
	select {
	case c.checked <- struct{}{}:
	default:
	}
	return err
}

func TestServerBatchBufferRejectsRequestCancelledWhileWaitingForLock(t *testing.T) {
	t.Parallel()
	buffer := newServerBatchBuffer(clock.NewEventTimeSource(), func(serverBatchKey, []*serverBatchEntry) {})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	checked := make(chan struct{}, 1)
	result := make(chan error, 1)

	func() {
		buffer.mu.Lock()
		defer buffer.mu.Unlock()
		go func() {
			_, err := buffer.enqueue(
				serverBatchObservedContext{Context: ctx, checked: checked},
				serverBatchKey{},
				&workflowservice.StartActivityExecutionRequest{ActivityId: "one"},
				2,
				time.Second,
			)
			result <- err
		}()
		await.Rcv(t, checked)
		cancel()
	}()

	require.ErrorIs(t, await.Rcv(t, result), context.Canceled)
	require.Zero(t, buffer.pendingItems)
	require.Zero(t, buffer.pendingBytes)
}
