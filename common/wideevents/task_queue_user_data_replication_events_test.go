package wideevents

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/matchingservice/v1"
)

func TestTaskQueueUserDataReplicationEventUsesNamespaceLifecycleEnvelope(t *testing.T) {
	t.Parallel()

	event := TaskQueueUserDataReplicationEvent{
		Phase:       TaskQueueUserDataDLQWrite,
		NamespaceID: "namespace-id",
		TaskQueue:   "queue",
		Info: &matchingservice.TaskQueueUserDataReplicationInfo{
			Namespace:    "payments",
			SourceTaskId: 0,
			DeliveryId:   "delivery",
		},
		Details: map[string]any{"dlq_message_id": int64(0), "outcome": "acknowledged"},
		Error:   serviceerror.NewInvalidArgument(strings.Repeat("x", 513)),
	}
	require.Equal(t, NamespaceLifecycleEventName, event.EventName())
	attrs := valueMap(event.Attributes())
	var details map[string]any
	decoder := json.NewDecoder(strings.NewReader(attrs["details"].(string)))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&details))
	require.Equal(t, map[string]any{
		"phase":        TaskQueueUserDataDLQWrite,
		"namespace":    "payments",
		"namespace_id": "namespace-id",
		"details":      attrs["details"],
	}, attrs)
	require.Equal(t, json.Number("0"), details["source_task_id"])
	require.Equal(t, json.Number("0"), details["dlq_message_id"])
	require.Equal(t, "InvalidArgument", details["error_code"])
	require.Equal(t, strings.Repeat("x", 512), details["error_message"])
}

func TestTaskQueueUserDataReplicationEventWithoutSourceCorrelation(t *testing.T) {
	t.Parallel()

	event := TaskQueueUserDataReplicationEvent{
		Phase: TaskQueueUserDataRootApply,
		Info:  &matchingservice.TaskQueueUserDataReplicationInfo{CallId: "call"},
	}
	attrs := valueMap(event.Attributes())
	var details map[string]any
	require.NoError(t, json.Unmarshal([]byte(attrs["details"].(string)), &details))
	require.Equal(t, "call", details["call_id"])
	require.NotContains(t, details, "source_task_id")
}
