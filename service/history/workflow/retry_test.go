package workflow

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/number"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/service/history/events"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *mutableStateSuite) TestSetupNewWorkflowForRetryPropagatesNexusSerializationContext() {
	serializationContext := &nexuspb.PropagatedSerializationContext{
		Endpoint:  "endpoint",
		Service:   "service",
		Operation: "operation",
	}
	newRunID := "00000000-0000-4000-8000-000000000002"
	var newRunStartEvent *historypb.HistoryEvent
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).Do(func(key events.EventKey, event *historypb.HistoryEvent) {
		if key.RunID == newRunID && event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED {
			newRunStartEvent = event
		}
	}).Times(2)
	startEvent, err := s.mutableState.AddWorkflowExecutionStartedEvent(
		&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
		&historyservice.StartWorkflowExecutionRequest{
			NamespaceId: tests.NamespaceID.String(),
			StartRequest: &workflowservice.StartWorkflowExecutionRequest{
				WorkflowType:                        &commonpb.WorkflowType{Name: "workflow"},
				TaskQueue:                           &taskqueuepb.TaskQueue{Name: "task-queue"},
				WorkflowRunTimeout:                  durationpb.New(time.Hour),
				PropagatedNexusSerializationContext: serializationContext,
			},
		},
	)
	s.Require().NoError(err)

	newMutableState := NewMutableState(s.mockShard, s.mockEventsCache, s.logger,
		s.namespaceEntry, tests.WorkflowID, newRunID, time.Now().UTC())
	err = SetupNewWorkflowForRetryOrCron(
		context.Background(), s.mutableState, newMutableState, nil, newRunID,
		startEvent.GetWorkflowExecutionStartedEventAttributes(), nil, nil, nil,
		time.Second, enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY,
	)
	s.Require().NoError(err)
	s.Require().NotNil(newRunStartEvent)
	protorequire.ProtoEqual(s.T(), serializationContext,
		newRunStartEvent.GetWorkflowExecutionStartedEventAttributes().GetPropagatedNexusSerializationContext())
}

/*
TestSetupNewWorkflowForRetryOrCronSessionBinding tests a bound workflow's next run:
 1. The previous run is bound to worker X; its binding is read before the run times out, and the timeout clears it.
 2. A retry run inherits the binding and sticky queue, with no sticky timeout; a cron run starts unbound.
*/
func (s *mutableStateSuite) TestSetupNewWorkflowForRetryOrCronSessionBinding() {
	for _, tc := range []struct {
		name      string
		initiator enumspb.ContinueAsNewInitiator
		inherits  bool
	}{
		{name: "retry", initiator: enumspb.CONTINUE_AS_NEW_INITIATOR_RETRY, inherits: true},
		{name: "cron", initiator: enumspb.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
			startEvent, err := s.mutableState.AddWorkflowExecutionStartedEvent(
				&commonpb.WorkflowExecution{WorkflowId: tests.WorkflowID, RunId: tests.RunID},
				&historyservice.StartWorkflowExecutionRequest{
					NamespaceId: tests.NamespaceID.String(),
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						WorkflowType:       &commonpb.WorkflowType{Name: "workflow"},
						TaskQueue:          &taskqueuepb.TaskQueue{Name: "task-queue"},
						WorkflowRunTimeout: durationpb.New(time.Hour),
					},
				},
			)
			s.Require().NoError(err)
			s.Require().NoError(s.mutableState.ApplySessionInfo(&sessionpb.SessionInfo{WorkerQueue: "X"}))
			newRunID := "00000000-0000-4000-8000-000000000002"
			sessionInfo := s.mutableState.SessionInfo()
			s.Require().NoError(TimeoutWorkflow(s.mutableState, enumspb.RETRY_STATE_IN_PROGRESS, newRunID))

			newMutableState := NewMutableState(s.mockShard, s.mockEventsCache, s.logger,
				s.namespaceEntry, tests.WorkflowID, newRunID, time.Now().UTC())
			err = SetupNewWorkflowForRetryOrCron(
				context.Background(), s.mutableState, newMutableState, sessionInfo, newRunID,
				startEvent.GetWorkflowExecutionStartedEventAttributes(), nil, nil, nil,
				time.Second, tc.initiator,
			)

			s.Require().NoError(err)
			if tc.inherits {
				protorequire.ProtoEqual(s.T(), &persistencespb.SessionState{},
					newMutableState.GetExecutionInfo().GetSessionState())
				s.Equal("X", newMutableState.GetExecutionInfo().GetStickyTaskQueue())
				s.Nil(newMutableState.GetExecutionInfo().GetStickyScheduleToStartTimeout())
			} else {
				s.Nil(newMutableState.GetExecutionInfo().GetSessionState())
				s.Empty(newMutableState.GetExecutionInfo().GetStickyTaskQueue())
			}
			s.Empty(s.mutableState.SessionWorkerQueue(), "the closed run stays unbound")
			s.False(s.mutableState.IsStickyTaskQueueSet())
		})
	}
}

func Test_NonRetriableErrors(t *testing.T) {
	attempt := int32(1)
	now, _ := time.Parse(time.RFC3339, "2018-04-13T16:08:08+00:00")
	maxRetryAttempts := int32(2)
	retryInterval := durationpb.New(time.Duration(time.Second))
	maxRetryInterval := durationpb.New(time.Duration(0))
	expirationTime := timestamppb.New(now.Add(100 * time.Second))
	backoffCoefficient := float64(2)
	nonRetryableErrorTypes := []string{}

	t.Run("when non-retriable error provided should fail with non retriable failure", func(t *testing.T) {
		nonRetriableFailure := failure.NewServerFailure("some non-retryable server failure", true)
		interval, retryState := getBackoffInterval(
			doNotCare(now),
			doNotCare(attempt),
			doNotCare(maxRetryAttempts),
			doNotCare(retryInterval),
			doNotCare(maxRetryInterval),
			doNotCare(expirationTime),
			doNotCare(backoffCoefficient),
			nonRetriableFailure,
			doNotCare(nonRetryableErrorTypes),
		)
		assert.Equal(t, backoff.NoBackoff, interval)
		assert.Equal(t, enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE, retryState)
	})

	t.Run("when retriable error provided should proceed to calculate backoff interval", func(t *testing.T) {
		retriableFailure := failure.NewServerFailure("good-reason", false)

		_, retryState := getBackoffInterval(
			doNotCare(now),
			doNotCare(attempt),
			doNotCare(maxRetryAttempts),
			doNotCare(retryInterval),
			doNotCare(maxRetryInterval),
			doNotCare(expirationTime),
			doNotCare(backoffCoefficient),
			retriableFailure,
			doNotCare(nonRetryableErrorTypes),
		)
		assert.NotEqual(t, enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE, retryState)
	})
}

func TestGetBackoffIntervalNextRetryDelay(t *testing.T) {
	t.Parallel()

	// The retry policy below gives an interval of 2s after the second attempt.
	testCases := []struct {
		name           string
		nextRetryDelay *durationpb.Duration
		expected       time.Duration
	}{
		{name: "not set", expected: 2 * time.Second},
		{name: "smallest positive", nextRetryDelay: durationpb.New(time.Nanosecond), expected: time.Nanosecond},
		{name: "zero", nextRetryDelay: durationpb.New(0), expected: 2 * time.Second},
		{name: "negative", nextRetryDelay: durationpb.New(-time.Second), expected: 2 * time.Second},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			interval, retryState := getBackoffInterval(
				time.Time{},
				2,                              // currentAttempt
				0,                              // maxAttempts
				durationpb.New(time.Second),    // initInterval
				durationpb.New(10*time.Second), // maxInterval
				nil,                            // expirationTime
				2,                              // backoffCoefficient
				&failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
					ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NextRetryDelay: tc.nextRetryDelay},
				}},
				nil, // nonRetryableTypes
			)
			require.Equal(t, tc.expected, interval)
			require.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
		})
	}
}

func Test_nextBackoffInterval(t *testing.T) {
	now, _ := time.Parse(time.RFC3339, "2018-04-13T16:08:08+00:00")
	expirationIn := func(t time.Duration) *timestamppb.Timestamp { return timestamppb.New(now.Add(t)) }
	initInterval := func(t time.Duration) *durationpb.Duration { return durationpb.New(t) }
	maxInterval := initInterval

	t.Run("first attempt should use initial backoff", func(t *testing.T) {
		currentAttempt := int32(1)
		initialDelay := 5 * time.Second
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			currentAttempt,
			5,
			initInterval(initialDelay),
			doNotCare(maxInterval(10*time.Second)),
			doNotCare(expirationIn(30*time.Second)),
			doNotCare[float64](2),
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, initialDelay, interval)
		assert.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	})

	t.Run("negative or 0 attempt should be treated as first", func(t *testing.T) {
		currentAttempt := int32(-1)
		maxAttempts := int32(5)
		initialDelay := 5 * time.Second
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			currentAttempt,
			maxAttempts,
			doNotCare(initInterval(initialDelay)),
			doNotCare(maxInterval(10*time.Second)),
			doNotCare(expirationIn(30*time.Second)),
			doNotCare[float64](2),
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, initialDelay, interval)
		assert.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	})

	t.Run("n-th retry should be initial * backoff^(n - 1)", func(t *testing.T) {
		initialDelay := 2 * time.Second
		attempt := int32(4)
		maxAttempts := int32(5)
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			attempt,
			maxAttempts,
			initInterval(initialDelay),
			doNotCare(maxInterval(200*time.Second)),
			doNotCare(expirationIn(600*time.Second)),
			3,
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, initialDelay*pow(3, int32(attempt)-1), interval)
		assert.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	})

	t.Run("if retry exceeds max backoff interval should set it to max", func(t *testing.T) {
		maxBackoff := 1 * time.Second
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			5,
			doNotCare[int32](20),
			initInterval(3*time.Second),
			maxInterval(maxBackoff),
			doNotCare(expirationIn(600*time.Second)),
			doNotCare[float64](2),
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, maxBackoff, interval)
		assert.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	})

	t.Run("when max attempts is specified and current exceeds max should return no more retries", func(t *testing.T) {
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			10,
			10,
			doNotCare(initInterval(3*time.Second)),
			doNotCare(maxInterval(10*time.Second)),
			doNotCare(expirationIn(600*time.Second)),
			doNotCare[float64](2),
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, backoff.NoBackoff, interval)
		assert.Equal(t, enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, retryState)
	})

	t.Run("when max attempts is set to 0 should keep trying", func(t *testing.T) {
		initialDelay := 2 * time.Second
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			10,
			0,
			doNotCare(initInterval(initialDelay)),
			doNotCare(maxInterval(30*time.Minute)),
			doNotCare(expirationIn(60*time.Minute)),
			2,
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, initialDelay*pow(2, 10-1), interval)
		assert.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
	})

	t.Run("if expiration is not 0 and expected delay beyond expiration should return no more retries", func(t *testing.T) {
		initialDelay := 2 * time.Second
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			10,
			0,
			initInterval(initialDelay),
			maxInterval(30*time.Minute),
			expirationIn(1*time.Minute),
			2,
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, backoff.NoBackoff, interval)
		assert.Equal(t, enumspb.RETRY_STATE_TIMEOUT, retryState)
	})

	t.Run("if expiration is 0 should retry", func(t *testing.T) {
		initialDelay := 2 * time.Second
		interval, retryState := nextBackoffInterval(
			doNotCare(now),
			10,
			0,
			initInterval(initialDelay),
			maxInterval(30*time.Minute),
			expirationIn(0),
			2,
			backoff.ExponentialBackoffAlgorithm,
		)
		assert.Equal(t, backoff.NoBackoff, interval)
		assert.Equal(t, enumspb.RETRY_STATE_TIMEOUT, retryState)
	})
}

func doNotCare[T any](x T) T { return x }

func pow[T any](base, exponent T) time.Duration {
	b := number.NewNumber(base).GetFloatOrDefault(math.NaN())
	if math.IsNaN(b) || b < 0 {
		panic("base is not a non-negative number")
	}
	e := number.NewNumber(exponent).GetFloatOrDefault(math.NaN())
	if math.IsNaN(e) || e < 0 {
		panic("exponent is not a non-negative number")
	}
	return time.Duration(math.Pow(b, e))
}
