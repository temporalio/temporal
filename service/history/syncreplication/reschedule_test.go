package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTaskRescheduler_OnlyAfterHeld_Debounced(t *testing.T) {
	r := newTaskRescheduler()
	r.async = false
	now := time.Unix(1000, 0)
	r.now = func() time.Time { return now }
	var got []string
	r.fns["a"] = func(ns string) { got = append(got, "a:"+ns) }
	r.fns["b"] = func(ns string) { got = append(got, "b:"+ns) }

	// No held tasks: confirmation reschedules nothing.
	r.confirmed("ns1")
	require.Empty(t, got)

	r.noteHeld("ns1")
	r.confirmed("ns2") // other namespace
	require.Empty(t, got)
	r.confirmed("ns1")
	require.ElementsMatch(t, []string{"a:ns1", "b:ns1"}, got)

	// Held again within the debounce window: not rescheduled again yet.
	got = nil
	r.noteHeld("ns1")
	now = now.Add(rescheduleDebounce / 2)
	r.confirmed("ns1")
	require.Empty(t, got)
	// After the window, the still-noted hold triggers a reschedule.
	now = now.Add(rescheduleDebounce)
	r.confirmed("ns1")
	require.Len(t, got, 2)
	// Flag consumed.
	got = nil
	now = now.Add(2 * rescheduleDebounce)
	r.confirmed("ns1")
	require.Empty(t, got)
}
