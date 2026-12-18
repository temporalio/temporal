package deleteexecutions

import (
	stderrors "errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/service/worker/deletenamespace/errors"
	"go.uber.org/mock/gomock"
)

func TestGetNextPageTokenActivityErrorHandling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		visibilityErr      error
		expectNonRetryable bool
	}{
		{
			name:               "InvalidArgument returns non-retryable ApplicationError",
			visibilityErr:      serviceerror.NewInvalidArgument("bad pagination query"),
			expectNonRetryable: true,
		},
		{
			name:               "Unavailable remains retryable",
			visibilityErr:      serviceerror.NewUnavailable("unavailable"),
			expectNonRetryable: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			visibilityManager := manager.NewMockVisibilityManager(ctrl)
			visibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), &manager.ListWorkflowExecutionsRequestV2{
				NamespaceID:   "namespace-id",
				Namespace:     "namespace",
				PageSize:      10,
				NextPageToken: []byte{1, 2, 3},
				Query:         sadefs.QueryWithAnyNamespaceDivision(""),
			}).Return(nil, tc.visibilityErr)

			la := NewLocalActivities(visibilityManager, metrics.NoopMetricsHandler, log.NewTestLogger())

			token, err := la.GetNextPageTokenActivity(t.Context(), GetNextPageTokenParams{
				Namespace:     "namespace",
				NamespaceID:   "namespace-id",
				PageSize:      10,
				NextPageToken: []byte{1, 2, 3},
			})
			require.Nil(t, token)
			require.ErrorContains(t, err, tc.visibilityErr.Error())

			if tc.expectNonRetryable {
				appErr, ok := stderrors.AsType[*temporal.ApplicationError](err)
				require.True(t, ok)
				require.True(t, appErr.NonRetryable())
				require.Equal(t, errors.InvalidArgumentErrType, appErr.Type())
				require.False(t, retrypolicy.IsRetryableFailure(temporal.GetDefaultFailureConverter().ErrorToFailure(err), nil))
			} else {
				_, ok := stderrors.AsType[*serviceerror.Unavailable](err)
				require.True(t, ok)
				_, isAppErr := stderrors.AsType[*temporal.ApplicationError](err)
				require.False(t, isAppErr)
			}
		})
	}
}

func TestDeleteExecutionsActivityErrorHandling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		visibilityErr      error
		expectNonRetryable bool
	}{
		{
			name:               "InvalidArgument returns non-retryable ApplicationError",
			visibilityErr:      serviceerror.NewInvalidArgument("bad list query"),
			expectNonRetryable: true,
		},
		{
			name:               "Unavailable remains retryable",
			visibilityErr:      serviceerror.NewUnavailable("unavailable"),
			expectNonRetryable: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			testSuite := &testsuite.WorkflowTestSuite{}
			testSuite.SetLogger(log.NewSdkLogger(log.NewTestLogger()))
			env := testSuite.NewTestActivityEnvironment()

			ctrl := gomock.NewController(t)
			visibilityManager := manager.NewMockVisibilityManager(ctrl)
			visibilityManager.EXPECT().ListWorkflowExecutions(gomock.Any(), &manager.ListWorkflowExecutionsRequestV2{
				NamespaceID:   "namespace-id",
				Namespace:     "namespace",
				PageSize:      10,
				NextPageToken: []byte{1, 2, 3},
				Query:         sadefs.QueryWithAnyNamespaceDivision(""),
			}).Return(nil, tc.visibilityErr)

			a := NewActivities(visibilityManager, nil, nil, nil, metrics.NoopMetricsHandler, log.NewTestLogger())
			env.RegisterActivity(a.DeleteExecutionsActivity)

			_, err := env.ExecuteActivity(a.DeleteExecutionsActivity, DeleteExecutionsActivityParams{
				Namespace:     namespace.Name("namespace"),
				NamespaceID:   namespace.ID("namespace-id"),
				ListPageSize:  10,
				NextPageToken: []byte{1, 2, 3},
			})
			require.ErrorContains(t, err, tc.visibilityErr.Error())

			appErr, ok := stderrors.AsType[*temporal.ApplicationError](err)
			require.True(t, ok)
			require.Equal(t, tc.expectNonRetryable, appErr.NonRetryable())
			if tc.expectNonRetryable {
				require.Equal(t, errors.InvalidArgumentErrType, appErr.Type())
				require.False(t, retrypolicy.IsRetryableFailure(temporal.GetDefaultFailureConverter().ErrorToFailure(appErr), nil))
			} else {
				require.True(t, retrypolicy.IsRetryableFailure(temporal.GetDefaultFailureConverter().ErrorToFailure(appErr), nil))
			}
		})
	}
}
