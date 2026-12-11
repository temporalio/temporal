package api

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/service/history/consts"
	"go.temporal.io/server/service/history/workflow/update"
)

func TestIsRetryableError_UpdateAbortedByServer(t *testing.T) {
	t.Parallel()

	require.True(t, IsRetryableError(update.AbortedByServerErr))
	require.True(t, IsRetryableError(fmt.Errorf("wrapped: %w", update.AbortedByServerErr)))

	// Update-with-Start wraps the Update error in a MultiOperation error.
	require.True(t, IsRetryableError(serviceerror.NewMultiOperationExecution("err",
		[]error{serviceerror.NewMultiOperationAborted("err"), update.AbortedByServerErr})))
	require.False(t, IsRetryableError(serviceerror.NewMultiOperationExecution("err",
		[]error{serviceerror.NewMultiOperationAborted("err"), update.AbortedByWorkflowClosingErr})))

	// Other ResourceExhausted errors stay non-retryable by the handler.
	require.False(t, IsRetryableError(consts.ErrResourceExhaustedBusyWorkflow))
	require.False(t, IsRetryableError(consts.ErrWorkflowClosing))
}
