package events

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/versionhistory"
)

type (
	notifierSuite struct {
		suite.Suite
		*require.Assertions

		notifier *NotifierImpl
	}
)

func TestHistoryEventNotifierSuite(t *testing.T) {
	s := new(notifierSuite)
	suite.Run(t, s)
}

func (s *notifierSuite) SetupSuite() {

}

func (s *notifierSuite) TearDownSuite() {

}

func (s *notifierSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.notifier = NewNotifier(
		clock.NewRealTimeSource(),
		metrics.NoopMetricsHandler,
		func(namespaceID namespace.ID, workflowID string) int32 {
			key := namespaceID.String() + "_" + workflowID
			return int32(len(key))
		},
	)
	s.notifier.Start()
}

func (s *notifierSuite) TearDownTest() {
	s.notifier.Stop()
}

func (s *notifierSuite) TestSingleSubscriberWatchingEvents() {
	namespaceID := "namespace ID"
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "workflow ID",
		RunId:      "run ID",
	}
	lastFirstEventID := int64(3)
	lastFirstEventTxnID := int64(398)
	previousStartedEventID := int64(5)
	nextEventID := int64(18)
	workflowState := enumsspb.WORKFLOW_EXECUTION_STATE_CREATED
	workflowStatus := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	branchToken := make([]byte, 0)
	versionHistoryItem := versionhistory.NewVersionHistoryItem(nextEventID-1, 1)
	currentVersionHistory := versionhistory.NewVersionHistory(branchToken, []*historyspb.VersionHistoryItem{versionHistoryItem})
	versionHistories := versionhistory.NewVersionHistories(currentVersionHistory)
	transitionHistory := []*persistencespb.VersionedTransition{
		{NamespaceFailoverVersion: 1234, TransitionCount: 1024},
		{TransitionCount: 1025},
	}
	historyEvent := NewNotification(namespaceID, execution, lastFirstEventID, lastFirstEventTxnID, nextEventID, previousStartedEventID, workflowState, workflowStatus, versionHistories, transitionHistory)
	timerChan := time.NewTimer(time.Second * 2).C

	subscriberID, channel, err := s.notifier.WatchHistoryEvent(definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId()))
	s.NoError(err)

	go func() {
		<-timerChan
		s.notifier.NotifyNewHistoryEvent(historyEvent)
	}()

	msg := <-channel
	s.Equal(historyEvent, msg)

	err = s.notifier.UnwatchHistoryEvent(definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId()), subscriberID)
	s.NoError(err)
}

func newTestNotifier() *NotifierImpl {
	return NewNotifier(
		clock.NewRealTimeSource(),
		metrics.NoopMetricsHandler,
		func(namespace.ID, string) int32 { return 1 },
	)
}

func newTestNotification(
	workflowKey definition.WorkflowKey,
	nextEventID int64,
	workflowStatus enumspb.WorkflowExecutionStatus,
) *Notification {
	return &Notification{
		ID:             workflowKey,
		NextEventID:    nextEventID,
		WorkflowStatus: workflowStatus,
	}
}

func TestDispatchReplacesUnreadNotificationWithNewerOne(t *testing.T) {
	t.Parallel()

	notifier := newTestNotifier()
	workflowKey := definition.NewWorkflowKey("namespace ID", "workflow ID", "run ID")
	_, channel, err := notifier.WatchHistoryEvent(workflowKey)
	require.NoError(t, err)

	running := newTestNotification(workflowKey, 15, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
	newerRunning := newTestNotification(workflowKey, 16, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)

	// The subscriber has not received the first notification when the second one is dispatched.
	notifier.dispatchHistoryEventNotification(running)
	notifier.dispatchHistoryEventNotification(newerRunning)

	require.Equal(t, newerRunning, <-channel)
	// Only the newest notification is left in the subscriber's slot.
	require.Zero(t, len(channel))
}

func TestDispatchReplacesUnreadNotificationWithCloseNotification(t *testing.T) {
	t.Parallel()

	notifier := newTestNotifier()
	workflowKey := definition.NewWorkflowKey("namespace ID", "workflow ID", "run ID")
	_, channel, err := notifier.WatchHistoryEvent(workflowKey)
	require.NoError(t, err)

	running := newTestNotification(workflowKey, 15, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
	closed := newTestNotification(workflowKey, 17, enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED)

	// Without the replacement, the close notification is dropped and a long poll waiting for it
	// only returns when it expires.
	notifier.dispatchHistoryEventNotification(running)
	notifier.dispatchHistoryEventNotification(closed)

	require.Equal(t, closed, <-channel)
	require.Zero(t, len(channel))
}

func TestDispatchDeliversUncontestedNotification(t *testing.T) {
	t.Parallel()

	notifier := newTestNotifier()
	workflowKey := definition.NewWorkflowKey("namespace ID", "workflow ID", "run ID")
	_, channel, err := notifier.WatchHistoryEvent(workflowKey)
	require.NoError(t, err)

	notification := newTestNotification(workflowKey, 15, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
	notifier.dispatchHistoryEventNotification(notification)

	require.Equal(t, notification, <-channel)
}

func TestDispatchDeliversEveryNotificationTheSubscriberReceives(t *testing.T) {
	t.Parallel()

	notifier := newTestNotifier()
	workflowKey := definition.NewWorkflowKey("namespace ID", "workflow ID", "run ID")
	_, channel, err := notifier.WatchHistoryEvent(workflowKey)
	require.NoError(t, err)

	// The subscriber drains the slot between dispatches, so nothing is stale and nothing is
	// dropped.
	for nextEventID := int64(15); nextEventID < 20; nextEventID++ {
		notification := newTestNotification(workflowKey, nextEventID, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
		notifier.dispatchHistoryEventNotification(notification)
		require.Equal(t, notification, <-channel)
	}
	require.Zero(t, len(channel))
}

func TestDispatchAfterUnwatch(t *testing.T) {
	t.Parallel()

	notifier := newTestNotifier()
	workflowKey := definition.NewWorkflowKey("namespace ID", "workflow ID", "run ID")
	subscriberID, channel, err := notifier.WatchHistoryEvent(workflowKey)
	require.NoError(t, err)

	require.NoError(t, notifier.UnwatchHistoryEvent(workflowKey, subscriberID))
	require.Zero(t, notifier.eventsPubsubs.Len())

	// No subscriber is left to notify, and the dispatch neither blocks nor leaks into the
	// channel that is no longer registered.
	notifier.dispatchHistoryEventNotification(newTestNotification(workflowKey, 15, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING))
	require.Zero(t, len(channel))
}

func TestDispatchKeepsNewestNotificationUnderConcurrentReceive(t *testing.T) {
	t.Parallel()

	notifier := newTestNotifier()
	workflowKey := definition.NewWorkflowKey("namespace ID", "workflow ID", "run ID")
	_, channel, err := notifier.WatchHistoryEvent(workflowKey)
	require.NoError(t, err)

	closed := newTestNotification(workflowKey, 10_000, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
	closedReceived := make(chan *Notification, 1)
	go func() {
		timeout := time.After(10 * time.Second)
		for {
			select {
			case notification := <-channel:
				if notification.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
					closedReceived <- notification
					return
				}
			case <-timeout:
				return
			}
		}
	}()

	// Dispatch from a single goroutine, as dequeueHistoryEventNotifications does, while the
	// subscriber keeps receiving, so the slot is sometimes free and sometimes taken.
	for nextEventID := int64(2); nextEventID < 10_000; nextEventID++ {
		notifier.dispatchHistoryEventNotification(newTestNotification(workflowKey, nextEventID, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING))
	}
	notifier.dispatchHistoryEventNotification(closed)

	select {
	case notification := <-closedReceived:
		require.Same(t, closed, notification)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "subscriber did not receive the close notification")
	}
}

func (s *notifierSuite) TestMultipleSubscriberWatchingEvents() {
	namespaceID := "namespace ID"
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "workflow ID",
		RunId:      "run ID",
	}

	lastFirstEventID := int64(3)
	lastFirstEventTxnID := int64(3980)
	previousStartedEventID := int64(5)
	nextEventID := int64(18)
	workflowState := enumsspb.WORKFLOW_EXECUTION_STATE_CREATED
	workflowStatus := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	branchToken := make([]byte, 0)
	versionHistoryItem := versionhistory.NewVersionHistoryItem(nextEventID-1, 1)
	currentVersionHistory := versionhistory.NewVersionHistory(branchToken, []*historyspb.VersionHistoryItem{versionHistoryItem})
	versionHistories := versionhistory.NewVersionHistories(currentVersionHistory)
	transitionHistory := []*persistencespb.VersionedTransition{
		{NamespaceFailoverVersion: 1234, TransitionCount: 1024},
		{TransitionCount: 1025},
	}
	historyEvent := NewNotification(namespaceID, execution, lastFirstEventID, lastFirstEventTxnID, nextEventID, previousStartedEventID, workflowState, workflowStatus, versionHistories, transitionHistory)
	timerChan := time.NewTimer(time.Second * 5).C

	subscriberCount := 100
	waitGroup := sync.WaitGroup{}
	waitGroup.Add(subscriberCount)

	watchFunc := func() {
		subscriberID, channel, err := s.notifier.WatchHistoryEvent(definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId()))
		s.NoError(err)

		timeourChan := time.NewTimer(time.Second * 10).C

		select {
		case msg := <-channel:
			s.Equal(historyEvent, msg)
		case <-timeourChan:
			s.Fail("subscribe to new events timeout")
		}
		err = s.notifier.UnwatchHistoryEvent(definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId()), subscriberID)
		s.NoError(err)
		waitGroup.Done()
	}

	for range subscriberCount {
		go watchFunc()
	}

	<-timerChan
	s.notifier.NotifyNewHistoryEvent(historyEvent)
	waitGroup.Wait()
}
