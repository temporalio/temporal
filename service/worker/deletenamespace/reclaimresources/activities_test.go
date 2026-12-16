package reclaimresources

import (
	"context"
	stderrors "errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/service/worker/deletenamespace/errors"
	"go.uber.org/mock/gomock"
)

func Test_EnsureNoExecutionsAdvVisibilityActivity_NoExecutions(t *testing.T) {
	ctrl := gomock.NewController(t)
	visibilityManager := manager.NewMockVisibilityManager(ctrl)

	visibilityManager.EXPECT().CountWorkflowExecutions(gomock.Any(), &manager.CountWorkflowExecutionsRequest{
		NamespaceID: "namespace-id",
		Namespace:   "namespace",
		Query:       sadefs.QueryWithAnyNamespaceDivision(""),
	}).Return(&manager.CountWorkflowExecutionsResponse{
		Count: 0,
	}, nil)

	a := &Activities{
		visibilityManager: visibilityManager,
		logger:            log.NewTestLogger(),
	}

	err := a.EnsureNoExecutionsAdvVisibilityActivity(context.Background(), "namespace-id", "namespace", 0)
	require.NoError(t, err)
}

func Test_EnsureNoExecutionsAdvVisibilityActivity_ExecutionsExist(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestActivityEnvironment()

	ctrl := gomock.NewController(t)
	visibilityManager := manager.NewMockVisibilityManager(ctrl)

	visibilityManager.EXPECT().CountWorkflowExecutions(gomock.Any(), &manager.CountWorkflowExecutionsRequest{
		NamespaceID: "namespace-id",
		Namespace:   "namespace",
		Query:       sadefs.QueryWithAnyNamespaceDivision(""),
	}).Return(&manager.CountWorkflowExecutionsResponse{
		Count: 1,
	}, nil)

	a := &Activities{
		visibilityManager: visibilityManager,
		logger:            log.NewTestLogger(),
	}
	env.RegisterActivity(a.EnsureNoExecutionsAdvVisibilityActivity)

	_, err := env.ExecuteActivity(a.EnsureNoExecutionsAdvVisibilityActivity, namespace.ID("namespace-id"), namespace.Name("namespace"), 0)
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, "ExecutionsStillExist", appErr.Type())
}

func Test_EnsureNoExecutionsAdvVisibilityActivity_NotDeletedExecutionsExist(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestActivityEnvironment()

	ctrl := gomock.NewController(t)
	visibilityManager := manager.NewMockVisibilityManager(ctrl)

	visibilityManager.EXPECT().CountWorkflowExecutions(gomock.Any(), &manager.CountWorkflowExecutionsRequest{
		NamespaceID: "namespace-id",
		Namespace:   "namespace",
		Query:       sadefs.QueryWithAnyNamespaceDivision(""),
	}).Return(&manager.CountWorkflowExecutionsResponse{
		Count: 10,
	}, nil)

	a := &Activities{
		visibilityManager: visibilityManager,
		logger:            log.NewTestLogger(),
	}
	env.RegisterActivity(a.EnsureNoExecutionsAdvVisibilityActivity)

	_, err := env.ExecuteActivity(a.EnsureNoExecutionsAdvVisibilityActivity, namespace.ID("namespace-id"), namespace.Name("namespace"), 10)
	require.Error(t, err)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, "NotDeletedExecutionsStillExist", appErr.Type())
}

func TestCountWorkflowExecutionsErrorHandling(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		useEnsureActivity  bool
		visibilityErr      error
		expectNonRetryable bool
	}{
		{
			name:               "CountExecutionsAdvVisibilityActivity InvalidArgument is non-retryable",
			useEnsureActivity:  false,
			visibilityErr:      serviceerror.NewInvalidArgument("bad count query"),
			expectNonRetryable: true,
		},
		{
			name:               "CountExecutionsAdvVisibilityActivity Unavailable remains retryable",
			useEnsureActivity:  false,
			visibilityErr:      serviceerror.NewUnavailable("unavailable"),
			expectNonRetryable: false,
		},
		{
			name:               "EnsureNoExecutionsAdvVisibilityActivity InvalidArgument is non-retryable",
			useEnsureActivity:  true,
			visibilityErr:      serviceerror.NewInvalidArgument("bad count query"),
			expectNonRetryable: true,
		},
		{
			name:               "EnsureNoExecutionsAdvVisibilityActivity Unavailable remains retryable",
			useEnsureActivity:  true,
			visibilityErr:      serviceerror.NewUnavailable("unavailable"),
			expectNonRetryable: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			visibilityManager := manager.NewMockVisibilityManager(ctrl)
			visibilityManager.EXPECT().CountWorkflowExecutions(gomock.Any(), &manager.CountWorkflowExecutionsRequest{
				NamespaceID: "namespace-id",
				Namespace:   "namespace",
				Query:       sadefs.QueryWithAnyNamespaceDivision(""),
			}).Return(nil, tc.visibilityErr)

			var err error
			if tc.useEnsureActivity {
				testSuite := &testsuite.WorkflowTestSuite{}
				testSuite.SetLogger(log.NewSdkLogger(log.NewTestLogger()))
				env := testSuite.NewTestActivityEnvironment()

				a := NewActivities(visibilityManager, log.NewTestLogger())
				env.RegisterActivity(a.EnsureNoExecutionsAdvVisibilityActivity)
				_, err = env.ExecuteActivity(a.EnsureNoExecutionsAdvVisibilityActivity, namespace.ID("namespace-id"), namespace.Name("namespace"), 0)
			} else {
				la := NewLocalActivities(visibilityManager, nil, nil, log.NewTestLogger())
				_, err = la.CountExecutionsAdvVisibilityActivity(t.Context(), "namespace-id", "namespace")
			}

			require.ErrorContains(t, err, tc.visibilityErr.Error())
			if tc.expectNonRetryable {
				appErr, ok := stderrors.AsType[*temporal.ApplicationError](err)
				require.True(t, ok)
				require.True(t, appErr.NonRetryable())
				require.Equal(t, errors.InvalidArgumentErrType, appErr.Type())
				require.False(t, retrypolicy.IsRetryableFailure(temporal.GetDefaultFailureConverter().ErrorToFailure(appErr), nil))
			} else if tc.useEnsureActivity {
				appErr, ok := stderrors.AsType[*temporal.ApplicationError](err)
				require.True(t, ok)
				require.False(t, appErr.NonRetryable())
				require.True(t, retrypolicy.IsRetryableFailure(temporal.GetDefaultFailureConverter().ErrorToFailure(appErr), nil))
			} else {
				_, ok := stderrors.AsType[*serviceerror.Unavailable](err)
				require.True(t, ok)
				_, isAppErr := stderrors.AsType[*temporal.ApplicationError](err)
				require.False(t, isAppErr)
			}
		})
	}
}
