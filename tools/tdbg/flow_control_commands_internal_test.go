package tdbg

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/api/adminservice/v1"
)

func TestDescribeSlotsForPrompt(t *testing.T) {
	slots := []*adminservice.DescribeConcurrencyLimiterResponse_Slot{
		{
			SlotId:                "owned",
			Committed:             true,
			OwnerExecution:        &commonpb.WorkflowExecution{WorkflowId: "wf", RunId: "run"},
			OwnerScheduledEventId: 5,
		},
		{SlotId: "unowned", Committed: true},
	}
	require.Equal(t,
		"  owned (workflow wf, run run, scheduled event 5)\n  unowned\n  missing",
		describeSlotsForPrompt(slots, []string{"owned", "unowned", "missing"}))
}
