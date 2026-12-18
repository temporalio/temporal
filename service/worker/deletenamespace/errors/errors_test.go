package errors_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/server/common/retrypolicy"
	delnserrors "go.temporal.io/server/service/worker/deletenamespace/errors"
)

func TestUnwrapNonRetryableError(t *testing.T) {
	t.Parallel()

	fc := temporal.GetDefaultFailureConverter()

	newWrappedFailure := func(wrapperInfo func(*failurepb.Failure), cause *failurepb.Failure) error {
		f := &failurepb.Failure{Cause: cause}
		wrapperInfo(f)
		return fc.FailureToError(f)
	}
	activityWrapper := func(f *failurepb.Failure) {
		f.FailureInfo = &failurepb.Failure_ActivityFailureInfo{
			ActivityFailureInfo: &failurepb.ActivityFailureInfo{},
		}
	}
	childWorkflowWrapper := func(f *failurepb.Failure) {
		f.FailureInfo = &failurepb.Failure_ChildWorkflowExecutionFailureInfo{
			ChildWorkflowExecutionFailureInfo: &failurepb.ChildWorkflowExecutionFailureInfo{},
		}
	}

	nonRetryableCause := &failurepb.Failure{
		Message: "bad query",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
				Type:         delnserrors.InvalidArgumentErrType,
				NonRetryable: true,
			},
		},
	}
	retryableCause := &failurepb.Failure{
		Message: "transient error",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
				Type:         "Unavailable",
				NonRetryable: false,
			},
		},
	}

	directNonRetryable := delnserrors.NewInvalidArgument("bad query", nil)
	activityNonRetryable := newWrappedFailure(activityWrapper, nonRetryableCause)
	childNonRetryable := newWrappedFailure(childWorkflowWrapper, nonRetryableCause)
	activityRetryable := newWrappedFailure(activityWrapper, retryableCause)
	activityPlainErr := newWrappedFailure(activityWrapper, &failurepb.Failure{
		Message: "plain error",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
			ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
				Type:         "",
				NonRetryable: false,
			},
		},
	})

	tests := []struct {
		name              string
		input             error
		expectUnwrapped   bool
		expectAppErr      bool
		expectIsRetryable bool
	}{
		{
			name:  "nil error",
			input: nil,
		},
		{
			name:              "non-retryable ApplicationError wrapped in ActivityError",
			input:             activityNonRetryable,
			expectUnwrapped:   true,
			expectAppErr:      true,
			expectIsRetryable: false,
		},
		{
			name:              "non-retryable ApplicationError wrapped in ChildWorkflowExecutionError",
			input:             childNonRetryable,
			expectUnwrapped:   true,
			expectAppErr:      true,
			expectIsRetryable: false,
		},
		{
			name:              "retryable ApplicationError wrapped in ActivityError",
			input:             activityRetryable,
			expectUnwrapped:   false,
			expectIsRetryable: true,
		},
		{
			name:              "plain Go error wrapped in ActivityError",
			input:             activityPlainErr,
			expectUnwrapped:   false,
			expectIsRetryable: true,
		},
		{
			name:              "direct non-retryable ApplicationError",
			input:             directNonRetryable,
			expectUnwrapped:   false,
			expectAppErr:      true,
			expectIsRetryable: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := delnserrors.UnwrapNonRetryableError(tc.input)
			if tc.input == nil {
				require.NoError(t, got)
				return
			}

			if tc.expectUnwrapped {
				require.NotSame(t, tc.input, got)
			} else {
				require.Equal(t, tc.input, got)
			}

			if tc.expectAppErr {
				appErr, ok := errors.AsType[*temporal.ApplicationError](got)
				require.True(t, ok)
				require.Same(t, appErr, got)
				require.True(t, appErr.NonRetryable())
			}

			require.Equal(t, tc.expectIsRetryable, retrypolicy.IsRetryableFailure(fc.ErrorToFailure(got), nil))
		})
	}
}
