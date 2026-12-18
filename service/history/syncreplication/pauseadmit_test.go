package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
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
