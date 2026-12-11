package tdbg

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	flowcontrolspb "go.temporal.io/server/api/flowcontrol/v1"
)

func TestDescribeSlotsForPrompt(t *testing.T) {
	slots := []*adminservice.DescribeConcurrencyLimiterResponse_Slot{
		{
			SlotId:    "activity",
			Committed: true,
			Owner: &flowcontrolspb.SlotOwner{
				BusinessId: "wf", RunId: "run", ScheduledEventId: 5, Kind: enumsspb.SLOT_OWNER_KIND_WORKFLOW_ACTIVITY,
			},
		},
		{
			SlotId:    "saa",
			Committed: true,
			Owner: &flowcontrolspb.SlotOwner{
				BusinessId: "act", RunId: "act-run", Kind: enumsspb.SLOT_OWNER_KIND_STANDALONE_ACTIVITY,
			},
		},
		{SlotId: "unowned", Committed: true},
	}
	require.Equal(t,
		"  activity (workflow activity: workflow wf, run run, scheduled event 5)\n"+
			"  saa (standalone activity: activity act, run act-run)\n"+
			"  unowned\n"+
			"  missing",
		describeSlotsForPrompt(slots, []string{"activity", "saa", "unowned", "missing"}))
}
