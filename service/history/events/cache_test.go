package events

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const shardUUID = "events-cache-test-shard-uuid"

func testEventKey(namespaceID namespace.ID, workflowID, runID string, eventID int64, shardUUID string) EventKey {
	return EventKey{
		NamespaceID: namespaceID,
		WorkflowID:  workflowID,
		RunID:       runID,
		EventID:     eventID,
		Version:     common.EmptyVersion,
		ShardUUID:   shardUUID,
	}
}

type (
	eventsCacheSuite struct {
		suite.Suite
		*require.Assertions

		controller           *gomock.Controller
		mockExecutionManager *persistence.MockExecutionManager

		logger log.Logger

		cache *CacheImpl
	}
)

func TestEventsCacheSuite(t *testing.T) {
	s := new(eventsCacheSuite)
	suite.Run(t, s)
}

func (s *eventsCacheSuite) SetupSuite() {

}

func (s *eventsCacheSuite) TearDownSuite() {

}

func (s *eventsCacheSuite) SetupTest() {
	// Have to define our overridden assertions in the test setup. If we did it earlier, s.T() will return nil
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.mockExecutionManager = persistence.NewMockExecutionManager(s.controller)

	s.logger = log.NewTestLogger()
	s.cache = s.newTestEventsCache()
}

func (s *eventsCacheSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *eventsCacheSuite) newTestEventsCache() *CacheImpl {
	return newEventsCache(s.mockExecutionManager,
		metrics.NoopMetricsHandler,
		s.logger,
		64*1024,
		time.Minute,
		false)
}

func (s *eventsCacheSuite) TestEventsCacheHitSuccess() {
	namespaceID := namespace.ID("events-cache-hit-success-namespace")
	workflowID := "events-cache-hit-success-workflow-id"
	runID := "events-cache-hit-success-run-id"
	eventID := int64(23)
	shardID := int32(10)
	event := &historypb.HistoryEvent{
		EventId:    eventID,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{}},
	}

	s.cache.PutEvent(
		testEventKey(namespaceID, workflowID, runID, eventID, shardUUID),
		event)
	actualEvent, err := s.cache.GetEvent(
		context.Background(),
		shardID,
		testEventKey(namespaceID, workflowID, runID, eventID, shardUUID),
		eventID, nil)
	s.NoError(err)
	s.Equal(event, actualEvent)
}

func (s *eventsCacheSuite) TestEventsCacheMissMultiEventsBatchV2Success() {
	namespaceID := namespace.ID("events-cache-miss-multi-events-batch-v2-success-namespace")
	workflowID := "events-cache-miss-multi-events-batch-v2-success-workflow-id"
	runID := "events-cache-miss-multi-events-batch-v2-success-run-id"
	event1 := &historypb.HistoryEvent{
		EventId:    11,
		EventType:  enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{}},
	}
	event2 := &historypb.HistoryEvent{
		EventId:    12,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{}},
	}
	event3 := &historypb.HistoryEvent{
		EventId:    13,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{}},
	}
	event4 := &historypb.HistoryEvent{
		EventId:    14,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{}},
	}
	event5 := &historypb.HistoryEvent{
		EventId:    15,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{}},
	}
	event6 := &historypb.HistoryEvent{
		EventId:    16,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{}},
	}

	shardID := int32(10)
	s.mockExecutionManager.EXPECT().ReadHistoryBranch(gomock.Any(), &persistence.ReadHistoryBranchRequest{
		BranchToken:   []byte("store_token"),
		MinEventID:    event1.GetEventId(),
		MaxEventID:    event6.GetEventId() + 1,
		PageSize:      1,
		NextPageToken: nil,
		ShardID:       shardID,
	}).Return(&persistence.ReadHistoryBranchResponse{
		HistoryEvents: []*historypb.HistoryEvent{event1, event2, event3, event4, event5, event6},
		NextPageToken: nil,
	}, nil)

	s.cache.PutEvent(
		testEventKey(namespaceID, workflowID, runID, event2.GetEventId(), shardUUID),
		event2)
	actualEvent, err := s.cache.GetEvent(
		context.Background(),
		shardID,
		testEventKey(namespaceID, workflowID, runID, event6.GetEventId(), shardUUID),
		event1.GetEventId(), []byte("store_token"))
	s.NoError(err)
	s.Equal(event6, actualEvent)
}

func (s *eventsCacheSuite) TestEventsCacheMissV2Failure() {
	namespaceID := namespace.ID("events-cache-miss-failure-namespace")
	workflowID := "events-cache-miss-failure-workflow-id"
	runID := "events-cache-miss-failure-run-id"

	shardID := int32(10)
	expectedErr := errors.New("persistence call failed")
	s.mockExecutionManager.EXPECT().ReadHistoryBranch(gomock.Any(), &persistence.ReadHistoryBranchRequest{
		BranchToken:   []byte("store_token"),
		MinEventID:    int64(11),
		MaxEventID:    int64(15),
		PageSize:      1,
		NextPageToken: nil,
		ShardID:       shardID,
	}).Return(nil, expectedErr)

	actualEvent, err := s.cache.GetEvent(
		context.Background(),
		shardID,
		testEventKey(namespaceID, workflowID, runID, int64(14), shardUUID),
		int64(11), []byte("store_token"))
	s.Nil(actualEvent)
	s.Equal(expectedErr, err)
}

func (s *eventsCacheSuite) TestEventsCacheDisableSuccess() {
	namespaceID := namespace.ID("events-cache-disable-success-namespace")
	workflowID := "events-cache-disable-success-workflow-id"
	runID := "events-cache-disable-success-run-id"
	event1 := &historypb.HistoryEvent{
		EventId:    23,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{}},
	}
	event2 := &historypb.HistoryEvent{
		EventId:    32,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{}},
	}

	shardID := int32(10)
	s.mockExecutionManager.EXPECT().ReadHistoryBranch(gomock.Any(), &persistence.ReadHistoryBranchRequest{
		BranchToken:   []byte("store_token"),
		MinEventID:    event2.GetEventId(),
		MaxEventID:    event2.GetEventId() + 1,
		PageSize:      1,
		NextPageToken: nil,
		ShardID:       shardID,
	}).Return(&persistence.ReadHistoryBranchResponse{
		HistoryEvents: []*historypb.HistoryEvent{event2},
		NextPageToken: nil,
	}, nil)

	s.cache.PutEvent(
		testEventKey(namespaceID, workflowID, runID, event1.GetEventId(), shardUUID),
		event1)
	s.cache.PutEvent(
		testEventKey(namespaceID, workflowID, runID, event2.GetEventId(), shardUUID),
		event2)
	s.cache.disabled = true
	actualEvent, err := s.cache.GetEvent(
		context.Background(),
		shardID,
		testEventKey(namespaceID, workflowID, runID, event2.GetEventId(), shardUUID),
		event2.GetEventId(), []byte("store_token"))
	s.NoError(err)
	s.Equal(event2, actualEvent)
}

func (s *eventsCacheSuite) TestEventsCacheGetCachesResult() {
	namespaceID := namespace.ID("events-cache-get-caches-namespace")
	workflowID := "events-cache-get-caches-workflow-id"
	runID := "events-cache-get-caches-run-id"
	branchToken := []byte("store_token")

	shardID := int32(10)
	event1 := &historypb.HistoryEvent{
		EventId:   14,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
	}
	s.mockExecutionManager.EXPECT().ReadHistoryBranch(gomock.Any(), &persistence.ReadHistoryBranchRequest{
		BranchToken:   branchToken,
		MinEventID:    int64(11),
		MaxEventID:    int64(15),
		PageSize:      1,
		NextPageToken: nil,
		ShardID:       shardID,
	}).Return(&persistence.ReadHistoryBranchResponse{
		HistoryEvents: []*historypb.HistoryEvent{event1},
		NextPageToken: nil,
	}, nil).Times(1) // will only be called once with two calls to GetEvent

	gotEvent1, _ := s.cache.GetEvent(
		context.Background(),
		shardID,
		testEventKey(namespaceID, workflowID, runID, int64(14), shardUUID),
		int64(11), branchToken)
	s.Equal(gotEvent1, event1)
	gotEvent2, _ := s.cache.GetEvent(
		context.Background(),
		shardID,
		testEventKey(namespaceID, workflowID, runID, int64(14), shardUUID),
		int64(11), branchToken)
	s.Equal(gotEvent2, event1)
}

func (s *eventsCacheSuite) TestEventsCacheInvalidKey() {
	namespaceID := namespace.ID("events-cache-invalid-key-namespace")
	workflowID := "events-cache-invalid-key-workflow-id"
	runID := "events-cache-invalid-key-run-id"
	branchToken := []byte("store_token")
	shardID := int32(10)
	event := &historypb.HistoryEvent{
		EventId:   14,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
	}

	// An invalid key is a caller bug: serve the event from the store, but never cache it.
	for name, key := range map[string]EventKey{
		"empty run ID":   testEventKey(namespaceID, workflowID, "", event.EventId, shardUUID),
		"empty shard ID": testEventKey(namespaceID, workflowID, runID, event.EventId, ""),
	} {
		s.Run(name, func() {
			s.mockExecutionManager.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(
				&persistence.ReadHistoryBranchResponse{
					HistoryEvents: []*historypb.HistoryEvent{event},
				}, nil).Times(2)

			s.cache.PutEvent(key, event)
			s.Nil(s.cache.Get(key))

			for range 2 {
				got, err := s.cache.GetEvent(context.Background(), shardID, key, int64(11), branchToken)
				s.NoError(err)
				s.Equal(event, got)
				s.Nil(s.cache.Get(key))
			}
		})
	}
}

// An entry cached by one shard context instance must not be visible to the next one.
func (s *eventsCacheSuite) TestEventsCacheNotSharedAcrossShardUUIDs() {
	namespaceID := namespace.ID("events-cache-shard-uuid-namespace")
	workflowID := "events-cache-shard-uuid-workflow-id"
	runID := "events-cache-shard-uuid-run-id"
	eventID := int64(23)
	shardID := int32(10)

	staleEvent := &historypb.HistoryEvent{
		EventId:    eventID,
		EventType:  enumspb.EVENT_TYPE_TIMER_STARTED,
		Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{}},
	}
	persistedEvent := &historypb.HistoryEvent{
		EventId:    eventID,
		EventType:  enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED,
		Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{}},
	}

	s.cache.PutEvent(
		testEventKey(namespaceID, workflowID, runID, eventID, "shard-uuid-before-reload"),
		staleEvent)

	s.mockExecutionManager.EXPECT().ReadHistoryBranch(gomock.Any(), &persistence.ReadHistoryBranchRequest{
		BranchToken:   []byte("store_token"),
		MinEventID:    eventID,
		MaxEventID:    eventID + 1,
		PageSize:      1,
		NextPageToken: nil,
		ShardID:       shardID,
	}).Return(&persistence.ReadHistoryBranchResponse{HistoryEvents: []*historypb.HistoryEvent{persistedEvent}}, nil)

	actualEvent, err := s.cache.GetEvent(
		context.Background(),
		shardID,
		testEventKey(namespaceID, workflowID, runID, eventID, "shard-uuid-after-reload"),
		eventID, []byte("store_token"))
	s.NoError(err)
	s.Equal(persistedEvent, actualEvent)
}

func (s *eventsCacheSuite) TestEventsCachePointerSemanticsPreserved() {
	namespaceID := namespace.ID("events-cache-pointer-semantics-namespace")
	workflowID := "events-cache-pointer-semantics-workflow-id"
	runID := "events-cache-pointer-semantics-run-id"
	eventID := int64(7)
	shardID := int32(10)
	key := testEventKey(namespaceID, workflowID, runID, eventID, shardUUID)

	event := &historypb.HistoryEvent{
		EventId:   eventID,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId:   "act-1",
				ActivityType: &commonpb.ActivityType{Name: "my-activity"},
			},
		},
	}

	// Command handlers put the event in cache first and then attach UserMetadata in place.
	s.cache.PutEvent(key, event)
	event.UserMetadata = &sdkpb.UserMetadata{
		Summary: &commonpb.Payload{
			Metadata: map[string][]byte{"encoding": []byte("json/plain")},
			Data:     []byte(`"summary"`),
		},
	}

	actualEvent, err := s.cache.GetEvent(s.T().Context(), shardID, key, eventID, nil)
	s.NoError(err)
	s.Same(event, actualEvent)
	s.Equal(event.UserMetadata, actualEvent.UserMetadata)
}

func TestEventsCacheNilAndZeroMaxSize(t *testing.T) {
	t.Parallel()

	key := testEventKey(
		namespace.ID("events-cache-edge-namespace"),
		"events-cache-edge-workflow-id",
		"events-cache-edge-run-id",
		1,
		shardUUID,
	)
	event := &historypb.HistoryEvent{
		EventId:   1,
		EventType: enumspb.EVENT_TYPE_TIMER_STARTED,
		Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{
			TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
				TimerId: "timer-1",
			},
		},
	}

	t.Run("nil event is not cached", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		mockEM := persistence.NewMockExecutionManager(ctrl)
		c := newEventsCache(mockEM, metrics.NoopMetricsHandler, log.NewTestLogger(), 64*1024, time.Minute, false)

		c.PutEvent(key, nil)
		require.Nil(t, c.Get(key))
		require.Zero(t, c.Size())
	})

	for _, maxSize := range []int{0, -1} {
		t.Run(fmt.Sprintf("maxSize=%d does not cache", maxSize), func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			mockEM := persistence.NewMockExecutionManager(ctrl)
			c := newEventsCache(mockEM, metrics.NoopMetricsHandler, log.NewTestLogger(), maxSize, time.Minute, false)

			c.PutEvent(key, event)
			require.Nil(t, c.Get(key))
			require.Zero(t, c.Size())
		})
	}
}

func TestEventsCacheOversizedReplacementEvictsStaleEntry(t *testing.T) {
	t.Parallel()

	const maxSize = 4 * 1024
	ctrl := gomock.NewController(t)
	mockEM := persistence.NewMockExecutionManager(ctrl)
	c := newEventsCache(mockEM, metrics.NoopMetricsHandler, log.NewTestLogger(), maxSize, time.Minute, false)

	key := testEventKey(
		namespace.ID("events-cache-oversized-replace-ns"),
		"events-cache-oversized-replace-wf",
		"events-cache-oversized-replace-run",
		8,
		shardUUID,
	)
	staleEvent := &historypb.HistoryEvent{
		EventId:   8,
		Version:   common.EmptyVersion,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId:   "discarded-activity-D",
				ActivityType: &commonpb.ActivityType{Name: "activity-D"},
			},
		},
	}
	payloads := make([]*commonpb.Payload, 20)
	for i := range payloads {
		payloads[i] = makeJSONPayload(`"x"`)
	}
	replacementEvent := &historypb.HistoryEvent{
		EventId:   8,
		Version:   common.EmptyVersion,
		EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
		Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
			ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
				ActivityId:   "retried-activity-A",
				ActivityType: &commonpb.ActivityType{Name: "activity-A"},
				Input:        &commonpb.Payloads{Payloads: payloads},
			},
		},
	}

	// Verify the replacement fits by protobuf wire size but exceeds maxSize on the Go heap.
	require.Less(t, replacementEvent.Size(), maxSize)
	require.Greater(t, estimateEventHeapSize(key, replacementEvent), maxSize)

	c.PutEvent(key, staleEvent)
	require.NotNil(t, c.Get(key))
	require.Positive(t, c.Size())

	// Oversized replacement must evict the stale entry rather than leaving it readable.
	c.PutEvent(key, replacementEvent)
	require.Nil(t, c.Get(key))
	require.Zero(t, c.Size())

	mockEM.EXPECT().ReadHistoryBranch(gomock.Any(), gomock.Any()).Return(
		&persistence.ReadHistoryBranchResponse{
			HistoryEvents: []*historypb.HistoryEvent{replacementEvent},
		}, nil).Times(1)

	got, err := c.GetEvent(t.Context(), 10, key, 1, []byte("branch-token"))
	require.NoError(t, err)
	require.Same(t, replacementEvent, got)
}

func makeJSONPayload(data string) *commonpb.Payload {
	return &commonpb.Payload{
		Metadata: map[string][]byte{"encoding": []byte("json/plain")},
		Data:     []byte(data),
	}
}

func unmarshalEventCopy(t *testing.T, raw []byte) *historypb.HistoryEvent {
	t.Helper()
	var ev historypb.HistoryEvent
	require.NoError(t, proto.Unmarshal(raw, &ev))
	return &ev
}

//parallelize:ignore measures global runtime.MemStats.HeapAlloc.
func TestEventsCacheHeapBound(t *testing.T) {
	const maxSize = 1 * 1024 * 1024 // 1 MiB

	largeData := make([]byte, 64*1024)
	for i := range largeData {
		largeData[i] = byte(i)
	}

	cases := []struct {
		name           string
		insertCount    int
		minLiveEntries int
		maxLiveEntries int
		template       *historypb.HistoryEvent
	}{
		{
			name:           "timer_started",
			insertCount:    6000,
			minLiveEntries: 900,
			maxLiveEntries: 2000,
			template: &historypb.HistoryEvent{
				EventId:   5,
				EventTime: timestamppb.New(time.Unix(1700000000, 0)),
				EventType: enumspb.EVENT_TYPE_TIMER_STARTED,
				Version:   1,
				TaskId:    1001,
				Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{
					TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{
						TimerId:                      "timer-0001",
						StartToFireTimeout:           durationpb.New(30 * time.Second),
						WorkflowTaskCompletedEventId: 4,
					},
				},
			},
		},
		{
			name:           "activity_scheduled_with_headers",
			insertCount:    2000,
			minLiveEntries: 150,
			maxLiveEntries: 400,
			template: &historypb.HistoryEvent{
				EventId:   10,
				EventTime: timestamppb.New(time.Unix(1700000000, 0)),
				EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
				Version:   1,
				TaskId:    2002,
				Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
					ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
						ActivityId:   "act-10",
						ActivityType: &commonpb.ActivityType{Name: "process-order"},
						TaskQueue:    &taskqueuepb.TaskQueue{Name: "orders-tq", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
						Header: &commonpb.Header{
							Fields: map[string]*commonpb.Payload{
								"trace-id":   makeJSONPayload(`"0af7651916cd43dd8448eb211c80319c"`),
								"span-id":    makeJSONPayload(`"b7ad6b7169203331"`),
								"caller-ctx": makeJSONPayload(`"checkout-service"`),
							},
						},
						Input: &commonpb.Payloads{
							Payloads: []*commonpb.Payload{
								makeJSONPayload(`{"order_id":"ord-12345","amount":4999}`),
								makeJSONPayload(`{"region":"us-west-2"}`),
								makeJSONPayload(`{"attempt_source":"primary"}`),
							},
						},
						ScheduleToCloseTimeout: durationpb.New(5 * time.Minute),
						ScheduleToStartTimeout: durationpb.New(time.Minute),
						StartToCloseTimeout:    durationpb.New(2 * time.Minute),
						HeartbeatTimeout:       durationpb.New(30 * time.Second),
						RetryPolicy: &commonpb.RetryPolicy{
							InitialInterval:    durationpb.New(time.Second),
							BackoffCoefficient: 2.0,
							MaximumInterval:    durationpb.New(time.Minute),
							MaximumAttempts:    5,
						},
						WorkflowTaskCompletedEventId: 9,
					},
				},
			},
		},
		{
			name:           "workflow_started_rich",
			insertCount:    1200,
			minLiveEntries: 100,
			maxLiveEntries: 300,
			template: &historypb.HistoryEvent{
				EventId:   1,
				EventTime: timestamppb.New(time.Unix(1700000000, 0)),
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				Version:   1,
				TaskId:    3003,
				Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
					WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
						WorkflowType: &commonpb.WorkflowType{Name: "order-fulfillment"},
						TaskQueue:    &taskqueuepb.TaskQueue{Name: "fulfillment-tq", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
						Input: &commonpb.Payloads{
							Payloads: []*commonpb.Payload{
								makeJSONPayload(`{"customer":"cust-9876","items":[1,2,3]}`),
								makeJSONPayload(`{"priority":"high"}`),
							},
						},
						Header: &commonpb.Header{
							Fields: map[string]*commonpb.Payload{
								"trace-id": makeJSONPayload(`"0af7651916cd43dd8448eb211c80319c"`),
								"tenant":   makeJSONPayload(`"tenant-alpha"`),
							},
						},
						Memo: &commonpb.Memo{
							Fields: map[string]*commonpb.Payload{
								"env": makeJSONPayload(`"prod"`),
							},
						},
						SearchAttributes: &commonpb.SearchAttributes{
							IndexedFields: map[string]*commonpb.Payload{
								"CustomKeywordField": makeJSONPayload(`"order-123"`),
							},
						},
						WorkflowExecutionTimeout: durationpb.New(24 * time.Hour),
						WorkflowRunTimeout:       durationpb.New(1 * time.Hour),
						WorkflowTaskTimeout:      durationpb.New(10 * time.Second),
						Identity:                 "worker-host-01@1234",
						OriginalExecutionRunId:   "11111111-2222-3333-4444-555555555555",
						FirstExecutionRunId:      "11111111-2222-3333-4444-555555555555",
						Attempt:                  1,
					},
				},
			},
		},
		{
			name:           "activity_scheduled_large_payload",
			insertCount:    40,
			minLiveEntries: 12,
			maxLiveEntries: 18,
			template: &historypb.HistoryEvent{
				EventId:   12,
				EventTime: timestamppb.New(time.Unix(1700000000, 0)),
				EventType: enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
				Version:   1,
				TaskId:    4004,
				Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{
					ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{
						ActivityId:   "act-large",
						ActivityType: &commonpb.ActivityType{Name: "bulk-upload"},
						TaskQueue:    &taskqueuepb.TaskQueue{Name: "upload-tq", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
						Input: &commonpb.Payloads{
							Payloads: []*commonpb.Payload{
								{
									Metadata: map[string][]byte{"encoding": []byte("binary/plain")},
									Data:     largeData,
								},
							},
						},
						WorkflowTaskCompletedEventId: 11,
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := proto.Marshal(tc.template)
			require.NoError(t, err)

			ctrl := gomock.NewController(t)
			mockEM := persistence.NewMockExecutionManager(ctrl)

			runtime.GC()
			runtime.GC()
			var before runtime.MemStats
			runtime.ReadMemStats(&before)

			c := newEventsCache(mockEM, metrics.NoopMetricsHandler, log.NewTestLogger(), maxSize, time.Hour, false)
			for i := range tc.insertCount {
				key := EventKey{
					NamespaceID: namespace.ID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i)),
					WorkflowID:  fmt.Sprintf("workflow-heap-bound-%06d", i),
					RunID:       fmt.Sprintf("11111111-2222-3333-4444-%012d", i),
					EventID:     int64(i + 1),
					Version:     1,
					ShardUUID:   "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
				}
				c.PutEvent(key, unmarshalEventCopy(t, raw))
			}

			runtime.GC()
			runtime.GC()
			var after runtime.MemStats
			runtime.ReadMemStats(&after)

			liveEntries := 0
			iter := c.Iterator()
			for iter.HasNext() {
				_ = iter.Next()
				liveEntries++
			}
			iter.Close()
			cachedSize := c.Size()
			runtime.KeepAlive(c)
			runtime.KeepAlive(raw)

			heapDelta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
			require.LessOrEqual(t, cachedSize, maxSize)
			require.GreaterOrEqual(t, liveEntries, tc.minLiveEntries, "entry count too low: estimator is over-estimating")
			require.LessOrEqual(t, liveEntries, tc.maxLiveEntries, "entry count too high: estimator is under-estimating")
			require.GreaterOrEqual(t, heapDelta, int64(maxSize*6/10), "live HeapAlloc (%d B) below 0.6x maxSize (%d B): estimator is over-estimating", heapDelta, maxSize)
			require.LessOrEqual(t, heapDelta, int64(maxSize*15/10), "live HeapAlloc (%d B) exceeded 1.5x maxSize (%d B): estimator is under-estimating", heapDelta, maxSize)
		})
	}
}
