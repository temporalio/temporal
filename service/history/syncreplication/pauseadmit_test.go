package syncreplication

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	commonsr "go.temporal.io/server/common/syncreplication"
)

// fifoAdmit: only the head of a workflow's queue is considered; removing the head admits the next in arrival order,
// newer arrivals queue behind; every change wakes waiters.
func TestAdmitQueueFIFO(t *testing.T) {
	k := admitKey("A", "ns", "wf-fifo")
	t1, t2, t3 := admitEnqueue(k), admitEnqueue(k), admitEnqueue(k)
	head, ch := admitHead(k, t1)
	require.True(t, head)
	h2, _ := admitHead(k, t2)
	require.False(t, h2)
	admitRemove(k, t1)
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("removal must wake waiters")
	}
	h2, _ = admitHead(k, t2)
	require.True(t, h2, "the next waiter in arrival order is the head")
	t4 := admitEnqueue(k)
	admitRemove(k, t3) // a waiter that gives up (timeout) leaves without affecting the order of the others
	h2, _ = admitHead(k, t2)
	require.True(t, h2)
	admitRemove(k, t2)
	h4, _ := admitHead(k, t4)
	require.True(t, h4, "a newer arrival is admitted only after every earlier waiter")
	admitRemove(k, t4)
	require.Nil(t, admitQueues.m[k], "empty queues are dropped")
}

func TestNotifyAdmitWakesWaiters(t *testing.T) {
	k := admitKey("A", "ns", "wf-notify")
	tk := admitEnqueue(k)
	_, ch := admitHead(k, tk)
	NotifyAdmit("A", "ns", "wf-notify")
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("notify must wake waiters")
	}
	NotifyAdmit("B", "ns", "wf-notify") // other cluster: no queue, no panic
	admitRemove(k, tk)
}

// INV-SIG4-1: the pauseAdmit rejection is the typed SRV-ERR busy error, recognized by IsBusyError in-process and
// after a gRPC round trip (it used to be a bare ResourceExhausted that only a message match recognized), and it
// keeps the public busy-workflow shape (ResourceExhausted, cause BUSY_WORKFLOW, "ReplicationBusy:" prefix).
func TestPauseBusyErrorIsTypedBusy(t *testing.T) {
	err := NewPauseBusyError()
	require.True(t, commonsr.IsBusyError(err))
	wire := serviceerror.FromStatus(serviceerror.ToStatus(err))
	require.True(t, commonsr.IsBusyError(wire), "typed across RPCs")
	var re *serviceerror.ResourceExhausted
	require.ErrorAs(t, wire, &re)
	require.Equal(t, enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW, re.Cause)
	require.True(t, strings.HasPrefix(re.Message, BusyPrefix))
	require.False(t, commonsr.IsUnconfirmedError(wire), "busy is pre-commit: never reported as unconfirmed")
}
