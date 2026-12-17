package history

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/testing/testvars"
)

func TestChasmNotifier_SubscribeAndNotify(t *testing.T) {
	tv := testvars.New(t)

	notifier := NewChasmNotifier()

	executionKey := chasm.ExecutionKey{
		NamespaceID: tv.NamespaceID().String(),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	}

	// Multiple subscribers
	subscriberCount := 100
	subscribers := make([]struct {
		channel <-chan struct{}
	}, subscriberCount)

	for i := range subscriberCount {
		ch, unsubscribe := notifier.Subscribe(executionKey)
		defer unsubscribe() //nolint:revive
		subscribers[i].channel = ch
	}

	// Single notification
	notifier.Notify(executionKey, chasm.UnspecifiedArchetypeID)

	// All subscribers should receive it
	for i, sub := range subscribers {
		select {
		case <-sub.channel:
		case <-time.After(1 * time.Second):
			t.Fatalf("subscriber %d: timeout waiting for notification", i)
		}
	}
}

func TestChasmNotifier_KeyIsolation(t *testing.T) {
	tv := testvars.New(t)

	notifier := NewChasmNotifier()

	executionKey1 := chasm.ExecutionKey{
		NamespaceID: tv.NamespaceID().String(),
		BusinessID:  tv.WorkflowID(),
		RunID:       tv.RunID(),
	}
	executionKey2 := chasm.ExecutionKey{
		NamespaceID: "different-namespace-id",
		BusinessID:  "different-workflow-id",
		RunID:       "different-run-id",
	}

	channel, unsubscribe := notifier.Subscribe(executionKey1)
	defer unsubscribe()
	notifier.Notify(executionKey2, chasm.UnspecifiedArchetypeID)
	select {
	case <-channel:
		t.Fatal("should not receive notification for different entity")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestChasmNotifierCreation(t *testing.T) {
	t.Parallel()
	notifier := NewChasmNotifier()
	key := chasm.ExecutionKey{NamespaceID: "ns", BusinessID: "payments"}
	creation := chasmNotificationKey{ExecutionKey: key, archetypeID: chasm.WorkflowArchetypeID}
	created, cancel := notifier.subscribe(creation)
	defer cancel()
	other, unsubscribe := notifier.subscribe(creation)
	require.Equal(t, created, other)
	unsubscribe()

	key.RunID = "run"
	notifier.Notify(key, chasm.UnspecifiedArchetypeID)
	notifier.Notify(key, chasm.SchedulerArchetypeID)
	notifier.Notify(chasm.ExecutionKey{NamespaceID: "other", BusinessID: key.BusinessID, RunID: "run"}, creation.archetypeID)
	select {
	case <-created:
		t.Fatal("a mutation or an unrelated snapshot woke the creation poll")
	default:
	}

	run, release := notifier.Subscribe(key)
	defer release()
	notifier.Notify(key, creation.archetypeID)
	for _, ch := range []<-chan struct{}{created, run} {
		select {
		case <-ch:
		default:
			t.Fatal("snapshot did not wake both creation and run subscribers")
		}
	}
	require.Empty(t, notifier.executions)
}

func TestChasmNotifier_ConstantMemory(t *testing.T) {
	key := chasm.ExecutionKey{
		NamespaceID: "ns",
		BusinessID:  "wf",
		RunID:       "run",
	}
	notifier := NewChasmNotifier()
	require.Empty(t, notifier.executions)
	notifier.Subscribe(key)
	require.Len(t, notifier.executions, 1)
	notifier.Notify(key, chasm.UnspecifiedArchetypeID)
	require.Empty(t, notifier.executions)
	// Ignored: no subscribers
	notifier.Notify(key, chasm.UnspecifiedArchetypeID)
	require.Empty(t, notifier.executions)
}

func TestChasmNotifier_Unsubscribe(t *testing.T) {
	key := chasm.ExecutionKey{
		NamespaceID: "ns",
		BusinessID:  "wf",
		RunID:       "run",
	}

	t.Run("StaleUnsubscribeIsSafe", func(t *testing.T) {
		notifier := NewChasmNotifier()
		_, u1 := notifier.Subscribe(key)
		notifier.Notify(key, chasm.UnspecifiedArchetypeID)
		// The notify call closed and deleted the original channel.
		ch2, u2 := notifier.Subscribe(key)
		defer u2()
		// u1 should be a no-op.
		u1()
		select {
		case <-ch2:
			t.Fatal("notification channel was closed by stale unsubscribe function")
		case <-time.After(1 * time.Second):
		}
		notifier.Notify(key, chasm.UnspecifiedArchetypeID)
		select {
		case <-ch2:
		case <-time.After(1 * time.Second):
			t.Fatal("notification channel should have been closed")
		}
	})

	t.Run("IsIdempotent", func(t *testing.T) {
		notifier := NewChasmNotifier()
		_, u1 := notifier.Subscribe(key)
		ch2, u2 := notifier.Subscribe(key)
		defer u2()

		u1()
		u1()

		select {
		case <-ch2:
			t.Fatal("unsubscribe should be idempotent; notification channel was closed by second call")
		default:
		}
		notifier.Notify(key, chasm.UnspecifiedArchetypeID)
		<-ch2
	})
}
