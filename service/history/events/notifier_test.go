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

func (s *notifierSuite) TestDispatchKeepsNewestNotification() {
	namespaceID := "namespace ID"
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "workflow ID",
		RunId:      "run ID",
	}
	workflowKey := definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId())

	_, channel, err := s.notifier.WatchHistoryEvent(workflowKey)
	s.NoError(err)

	running := &Notification{
		ID:             workflowKey,
		NextEventID:    15,
		WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	closed := &Notification{
		ID:             workflowKey,
		NextEventID:    17,
		WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	}

	// The subscriber has not received the first notification when the second
	// one is dispatched. The close notification must replace the unread one;
	// otherwise a long poll waiting for it only returns when it expires.
	s.notifier.dispatchHistoryEventNotification(running)
	s.notifier.dispatchHistoryEventNotification(closed)

	s.Equal(closed, <-channel)
	s.Zero(len(channel))
}

func (s *notifierSuite) TestDispatchDeliversUncontestedNotification() {
	namespaceID := "namespace ID"
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "workflow ID",
		RunId:      "run ID",
	}
	workflowKey := definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId())

	_, channel, err := s.notifier.WatchHistoryEvent(workflowKey)
	s.NoError(err)

	notification := &Notification{
		ID:             workflowKey,
		NextEventID:    15,
		WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	s.notifier.dispatchHistoryEventNotification(notification)

	s.Equal(notification, <-channel)
	s.Zero(len(channel))
}

func (s *notifierSuite) TestDispatchDeliversEachNotificationWhenDrained() {
	namespaceID := "namespace ID"
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "workflow ID",
		RunId:      "run ID",
	}
	workflowKey := definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId())

	_, channel, err := s.notifier.WatchHistoryEvent(workflowKey)
	s.NoError(err)

	// The subscriber drains the slot between dispatches, so every
	// notification is delivered in order and nothing is replaced.
	for nextEventID := int64(15); nextEventID < 20; nextEventID++ {
		notification := &Notification{
			ID:             workflowKey,
			NextEventID:    nextEventID,
			WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		}
		s.notifier.dispatchHistoryEventNotification(notification)
		s.Equal(notification, <-channel)
	}
	s.Zero(len(channel))
}

func (s *notifierSuite) TestDispatchAfterUnwatchDeliversNothing() {
	namespaceID := "namespace ID"
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "workflow ID",
		RunId:      "run ID",
	}
	workflowKey := definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId())

	subscriberID, channel, err := s.notifier.WatchHistoryEvent(workflowKey)
	s.NoError(err)

	err = s.notifier.UnwatchHistoryEvent(workflowKey, subscriberID)
	s.NoError(err)

	notification := &Notification{
		ID:             workflowKey,
		NextEventID:    15,
		WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
	}
	s.notifier.dispatchHistoryEventNotification(notification)

	s.Zero(len(channel))
}

func (s *notifierSuite) TestDispatchKeepsCloseNotificationUnderConcurrentReceive() {
	namespaceID := "namespace ID"
	execution := &commonpb.WorkflowExecution{
		WorkflowId: "workflow ID",
		RunId:      "run ID",
	}
	workflowKey := definition.NewWorkflowKey(namespaceID, execution.GetWorkflowId(), execution.GetRunId())

	_, channel, err := s.notifier.WatchHistoryEvent(workflowKey)
	s.NoError(err)

	closed := &Notification{
		ID:             workflowKey,
		NextEventID:    10000,
		WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	}
	closedReceived := make(chan *Notification, 1)
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case notification := <-channel:
				if notification.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
					closedReceived <- notification
					return
				}
			case <-done:
				return
			}
		}
	}()

	// Dispatch from a single goroutine, as dequeueHistoryEventNotifications
	// does, while the subscriber keeps receiving, so the slot is sometimes
	// free and sometimes taken.
	for nextEventID := int64(2); nextEventID < 10000; nextEventID++ {
		s.notifier.dispatchHistoryEventNotification(&Notification{
			ID:             workflowKey,
			NextEventID:    nextEventID,
			WorkflowStatus: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		})
	}
	s.notifier.dispatchHistoryEventNotification(closed)

	select {
	case notification := <-closedReceived:
		s.Same(closed, notification)
	case <-time.After(10 * time.Second):
		s.FailNow("subscriber did not receive the close notification")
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
