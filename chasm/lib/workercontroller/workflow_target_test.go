package workercontroller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/auto-scaled-workers/wci/handover"
	"go.temporal.io/server/api/historyservice/v1"
)

// The workflow target owns how history's answers read: only a definite answer is Accepted or Rejected.
func TestWorkflowTargetOutcomes(t *testing.T) {
	target := WorkflowTargetRequest{
		Start:       &historyservice.StartWorkflowExecutionRequest{StartRequest: &workflowservice.StartWorkflowExecutionRequest{}},
		NamespaceID: "ns-id", Namespace: "ns", WorkflowID: "wf", Token: "t1",
	}
	call := func(h *fakeHistory, op func(workflowTarget, context.Context, WorkflowTargetRequest) (handover.Outcome, error)) handover.Outcome {
		outcome, _ := op(workflowTarget{historyClient: h}, context.Background(), target)
		return outcome
	}
	prepare := workflowTarget.Prepare
	activate := workflowTarget.Activate
	abort := workflowTarget.Abort

	for name, tc := range map[string]struct {
		history *fakeHistory
		op      func(workflowTarget, context.Context, WorkflowTargetRequest) (handover.Outcome, error)
		want    handover.Outcome
	}{
		"prepare started":                {&fakeHistory{}, prepare, handover.Accepted},
		"prepare over a run with the ID": {&fakeHistory{startErr: serviceerror.NewWorkflowExecutionAlreadyStarted("", "", "")}, prepare, handover.Accepted},
		"prepare failed":                 {&fakeHistory{startErr: serviceerror.NewUnavailable("down")}, prepare, handover.Unclear},
		"activate accepted":              {&fakeHistory{}, activate, handover.Accepted},
		"activate refused by the run":    {&fakeHistory{rejectActivation: &failurepb.Failure{Message: "token mismatch"}}, activate, handover.Rejected},
		"activate on an expired run":     {&fakeHistory{updateErr: serviceerror.NewNotFound("gone")}, activate, handover.Rejected},
		"activate with no answer":        {&fakeHistory{updateErr: serviceerror.NewUnavailable("down")}, activate, handover.Unclear},
		"activate timed out":             {&fakeHistory{updateErr: context.DeadlineExceeded}, activate, handover.Unclear},
		"abort without a run":            {&fakeHistory{updateErr: serviceerror.NewNotFound("gone")}, abort, handover.Accepted},
		"abort refused by the run":       {&fakeHistory{rejectAbort: &failurepb.Failure{Message: "already activated"}}, abort, handover.Rejected},
		"abort accepted":                 {&fakeHistory{}, abort, handover.Accepted},
		"abort with no answer":           {&fakeHistory{updateErr: serviceerror.NewUnavailable("down")}, abort, handover.Unclear},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, call(tc.history, tc.op))
		})
	}
}
