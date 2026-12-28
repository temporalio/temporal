package activity

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apiactivitypb "go.temporal.io/api/activity/v1" //nolint:importas
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/retrypolicy"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTryRescheduleRetryStatePrecedence(t *testing.T) {
	testCases := []struct {
		name        string
		status      activitypb.ActivityExecutionStatus
		retryPolicy *commonpb.RetryPolicy
		expected    enumspb.RetryState
		finalStatus activitypb.ActivityExecutionStatus
	}{
		{
			name:        "retry policy not set",
			status:      activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
			expected:    enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
			finalStatus: activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
		},
		{
			name:        "retry policy not set takes precedence over cancellation",
			status:      activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			expected:    enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET,
			finalStatus: activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		},
		{
			name:        "cancellation requested",
			status:      activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
			retryPolicy: defaultRetryPolicy,
			expected:    enumspb.RETRY_STATE_CANCEL_REQUESTED,
			finalStatus: activitypb.ACTIVITY_EXECUTION_STATUS_CANCEL_REQUESTED,
		},
		{
			name:        "reset requested takes precedence over retry policy not set",
			status:      activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			expected:    enumspb.RETRY_STATE_IN_PROGRESS,
			finalStatus: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{
				MockContext: chasm.MockContext{
					HandleNow: func(chasm.Component) time.Time {
						return defaultTime.Add(2 * time.Second)
					},
				},
			}
			injectActivityContext(t, ctx) // needed for last test case
			activity := &Activity{
				ActivityState: &activitypb.ActivityState{
					Status:                 tc.status,
					RetryPolicy:            tc.retryPolicy,
					ScheduleTime:           timestamppb.New(defaultTime),
					ScheduleToCloseTimeout: durationpb.New(time.Second),
				},
				LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{Count: 1}),
			}

			retryState, err := activity.tryReschedule(ctx, retryEvent{failure: &failurepb.Failure{}})

			require.NoError(t, err)
			require.Equal(t, tc.expected, retryState)
			require.Equal(t, tc.finalStatus, activity.GetStatus())
		})
	}
}

func TestStartDelayBucket(t *testing.T) {
	testCases := []struct {
		name     string
		delay    time.Duration
		expected activitypb.StartDelayBucket
	}{
		{name: "negative", delay: -time.Second, expected: activitypb.START_DELAY_BUCKET_NONE},
		{name: "zero", delay: 0, expected: activitypb.START_DELAY_BUCKET_NONE},
		{name: "less than one minute", delay: time.Minute - time.Nanosecond, expected: activitypb.START_DELAY_BUCKET_LT_1M},
		{name: "one minute", delay: time.Minute, expected: activitypb.START_DELAY_BUCKET_1M_10M},
		{name: "ten minutes", delay: 10 * time.Minute, expected: activitypb.START_DELAY_BUCKET_10M_1H},
		{name: "one hour", delay: time.Hour, expected: activitypb.START_DELAY_BUCKET_1H_6H},
		{name: "six hours", delay: 6 * time.Hour, expected: activitypb.START_DELAY_BUCKET_6H_1D},
		{name: "one day", delay: 24 * time.Hour, expected: activitypb.START_DELAY_BUCKET_1D_7D},
		{name: "seven days", delay: 7 * 24 * time.Hour, expected: activitypb.START_DELAY_BUCKET_7D_30D},
		{name: "thirty days", delay: 30 * 24 * time.Hour, expected: activitypb.START_DELAY_BUCKET_7D_30D},
		{name: "more than thirty days", delay: 30*24*time.Hour + time.Nanosecond, expected: activitypb.START_DELAY_BUCKET_GT_30D},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, startDelayBucket(tc.delay))
		})
	}
}

func TestNewActivityDispatchTask(t *testing.T) {
	testCases := []struct {
		name                    string
		attemptCount            int32
		startDelay              time.Duration
		firstAttemptStartedTime *timestamppb.Timestamp
		expectedReason          activitypb.DispatchReason
		expectedBucket          activitypb.StartDelayBucket
	}{
		{
			name:           "immediate",
			attemptCount:   1,
			expectedReason: activitypb.DISPATCH_REASON_IMMEDIATE,
			expectedBucket: activitypb.START_DELAY_BUCKET_NONE,
		},
		{
			name:           "start delay",
			attemptCount:   1,
			startDelay:     time.Hour,
			expectedReason: activitypb.DISPATCH_REASON_START_DELAY,
			expectedBucket: activitypb.START_DELAY_BUCKET_1H_6H,
		},
		{
			name:           "attempt number is authoritative for retry",
			attemptCount:   2,
			expectedReason: activitypb.DISPATCH_REASON_RETRY,
			expectedBucket: activitypb.START_DELAY_BUCKET_NONE,
		},
		{
			name:                    "retry preserves configured start delay bucket",
			attemptCount:            2,
			startDelay:              time.Hour,
			firstAttemptStartedTime: timestamppb.Now(),
			expectedReason:          activitypb.DISPATCH_REASON_RETRY,
			expectedBucket:          activitypb.START_DELAY_BUCKET_1H_6H,
		},
		{
			name:                    "attempt 1 after a prior worker start with configured start delay",
			attemptCount:            1,
			startDelay:              time.Hour,
			firstAttemptStartedTime: timestamppb.Now(),
			expectedReason:          activitypb.DISPATCH_REASON_IMMEDIATE,
			expectedBucket:          activitypb.START_DELAY_BUCKET_1H_6H,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{}
			activity := &Activity{
				ActivityState: &activitypb.ActivityState{
					StartDelay:              durationpb.New(tc.startDelay),
					FirstAttemptStartedTime: tc.firstAttemptStartedTime,
				},
				LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{
					Count: tc.attemptCount,
					Stamp: 1,
				}),
			}

			task := activity.newActivityDispatchTask(ctx)
			require.Equal(t, int32(1), task.GetStamp())
			require.Equal(t, tc.expectedReason, task.GetDispatchReason())
			require.Equal(t, tc.expectedBucket, task.GetStartDelayBucket())
		})
	}
}

// oversizedActivityFailure returns an application failure whose details push it past the retained
// failure size limit, mirroring the failure used by the workflow activity truncation tests.
func oversizedActivityFailure(t *testing.T) *failurepb.Failure {
	activityFailure := &failurepb.Failure{
		Message: "activity failure with large details",
		Source:  "application",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type:         "application-failure-type",
			NonRetryable: false,
			Details: &commonpb.Payloads{
				Payloads: []*commonpb.Payload{
					{
						Data: make([]byte, defaultFailureSizeLimit*2),
					},
				},
			},
		}},
	}
	require.Greater(t, activityFailure.Size(), defaultFailureSizeLimit)
	return activityFailure
}

// withinLimitActivityFailure returns an application failure small enough to be retained whole.
func withinLimitActivityFailure(t *testing.T) *failurepb.Failure {
	activityFailure := &failurepb.Failure{
		Message: "activity failure",
		Source:  "application",
		FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type: "application-failure-type",
		}},
	}
	require.LessOrEqual(t, activityFailure.Size(), defaultFailureSizeLimit)
	return activityFailure
}

// recordFailedAttempt truncates the retryable failure, and not the final failure.
func TestRecordFailedAttempt_FailureTruncation(t *testing.T) {
	requireTruncated := func(t *testing.T, sent, retained *failurepb.Failure) {
		require.LessOrEqual(t, retained.Size(), defaultFailureSizeLimit)
		require.Equal(t, common.FailureReasonFailureExceedsLimit, retained.GetMessage())
		require.NotNil(t, retained.GetServerFailureInfo())
		cause := retained.GetCause()
		require.Equal(t, sent.GetMessage(), cause.GetMessage())
		require.Equal(t, "application-failure-type", cause.GetApplicationFailureInfo().GetType())
		require.Nil(t, cause.GetApplicationFailureInfo().GetDetails())
	}
	requireKeptWhole := func(t *testing.T, sent, retained *failurepb.Failure) {
		protorequire.ProtoEqual(t, sent, retained)
	}

	testCases := []struct {
		name          string
		failure       func(*testing.T) *failurepb.Failure
		noRetriesLeft bool
		requireResult func(t *testing.T, sent, retained *failurepb.Failure)
	}{
		{
			name:          "OversizedRetryableFailureIsTruncated",
			failure:       oversizedActivityFailure,
			requireResult: requireTruncated,
		},
		{
			name:          "RetryableFailureWithinLimitIsKeptWhole",
			failure:       withinLimitActivityFailure,
			requireResult: requireKeptWhole,
		},
		{
			name:          "OversizedTerminalFailureIsKeptWhole",
			failure:       oversizedActivityFailure,
			noRetriesLeft: true,
			requireResult: requireKeptWhole,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{}
			ctx.HandleNow = func(chasm.Component) time.Time { return defaultTime }
			injectActivityContext(t, ctx)

			attemptState := &activitypb.ActivityAttemptState{Count: 1}
			activity := &Activity{
				LastAttempt: chasm.NewDataField(ctx, attemptState),
			}
			activityFailure := tc.failure(t)

			retryInterval, retryIntervalSource := time.Second, activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_RETRY_POLICY
			if tc.noRetriesLeft {
				retryInterval, retryIntervalSource = 0, activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_UNSPECIFIED
			}

			err := activity.recordFailedAttempt(
				ctx,
				retryInterval,
				retryIntervalSource,
				activityFailure,
				defaultTime,
				tc.noRetriesLeft,
			)
			require.NoError(t, err)

			tc.requireResult(t, activityFailure, attemptState.GetLastFailureDetails().GetFailure())
		})
	}
}

// Both policies deliberately have different curves and counters: selecting the wrong one must
// change the observed retry state, delay or counter, rather than merely scheduling another task.
func TestHandoffRetryPolicySelection(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name                  string
		handedOff             bool
		timer                 enumspb.TimeoutType
		failure               *failurepb.Failure
		mainNil               bool
		zeroInitialInterval   bool
		retryIntervalOverride time.Duration
		expectedType          activitypb.ActivityRetryType
		expectedRetryInterval time.Duration
	}{
		{
			name:                  "submission failure",
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
			expectedRetryInterval: 21 * time.Second, // 7s initial × 3^(handoff attempt 2 − 1).
		},
		{
			name:                  "external failure",
			handedOff:             true,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY,
			expectedRetryInterval: 20 * time.Second, // 5s initial × 2^(activity attempt 3 − 1).
		},
		{
			name:                  "submission timeout",
			timer:                 enumspb.TIMEOUT_TYPE_START_TO_HANDOFF,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
			expectedRetryInterval: 21 * time.Second,
		},
		{
			name:                  "completion timeout",
			handedOff:             true,
			timer:                 enumspb.TIMEOUT_TYPE_HANDOFF_TO_CLOSE,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY,
			expectedRetryInterval: 20 * time.Second,
		},
		{
			name:                  "submission heartbeat",
			timer:                 enumspb.TIMEOUT_TYPE_HEARTBEAT,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
			expectedRetryInterval: 21 * time.Second,
		},
		{
			name:                  "completion heartbeat",
			handedOff:             true,
			timer:                 enumspb.TIMEOUT_TYPE_HEARTBEAT,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY,
			expectedRetryInterval: 20 * time.Second,
		},
		{
			name:                  "start-to-close before handoff",
			timer:                 enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY,
			expectedRetryInterval: 20 * time.Second,
		},
		{
			name:                  "start-to-close after handoff",
			handedOff:             true,
			timer:                 enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY,
			expectedRetryInterval: 20 * time.Second,
		},
		{
			name:                  "reported start to close before handoff",
			failure:               createActivityTimeoutFailure(enumspb.TIMEOUT_TYPE_START_TO_CLOSE),
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
			expectedRetryInterval: 21 * time.Second,
		},
		{
			name:                  "reported completion timeout before handoff",
			failure:               createActivityTimeoutFailure(enumspb.TIMEOUT_TYPE_HANDOFF_TO_CLOSE),
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
			expectedRetryInterval: 21 * time.Second,
		},
		{
			name:                  "reported submission timeout after handoff",
			handedOff:             true,
			failure:               createActivityTimeoutFailure(enumspb.TIMEOUT_TYPE_START_TO_HANDOFF),
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY,
			expectedRetryInterval: 20 * time.Second,
		},
		{
			name:                  "main nil with valid submission policy",
			mainNil:               true,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
			expectedRetryInterval: 21 * time.Second,
		},
		{
			name:                "zero handoff interval retries immediately",
			zeroInitialInterval: true,
			expectedType:        activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
		},
		{
			name:                "zero activity interval retries immediately",
			handedOff:           true,
			zeroInitialInterval: true,
			expectedType:        activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY,
		},
		{
			name:                  "worker overrides submission backoff",
			retryIntervalOverride: 37 * time.Second,
			expectedType:          activitypb.ACTIVITY_RETRY_TYPE_HANDOFF,
			expectedRetryInterval: 37 * time.Second,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			a, ctx := newHandoffRetryTestActivity(t)
			attempt := a.LastAttempt.Get(ctx)
			a.HandedOff = testCase.handedOff
			if testCase.mainNil {
				a.RetryPolicy = nil
			}
			if testCase.zeroInitialInterval {
				policy := a.RetryPolicy
				if testCase.expectedType == activitypb.ACTIVITY_RETRY_TYPE_HANDOFF {
					policy = a.HandoffOptions.RetryPolicy
				}
				policy.InitialInterval = durationpb.New(0)
			}

			event := retryEvent{
				serverTimeoutType:       testCase.timer,
				overridingRetryInterval: testCase.retryIntervalOverride,
				failure:                 testCase.failure,
			}
			if testCase.timer != enumspb.TIMEOUT_TYPE_UNSPECIFIED {
				event.failure = createActivityTimeoutFailure(testCase.timer)
			}

			before := common.CloneProto(attempt)
			now := ctx.Now(a)
			scheduleToStartTimeout := a.GetScheduleToStartTimeout().AsDuration()

			state, err := a.tryReschedule(ctx, event)
			require.NoError(t, err)
			require.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, state)

			expected := common.CloneProto(before)
			expected.Stamp++
			expected.PendingRetryType = testCase.expectedType
			expected.CompleteTime = timestamppb.New(now)
			expected.LastFailureDetails = &activitypb.ActivityAttemptState_LastFailureDetails{Failure: event.failure, Time: expected.CompleteTime}
			if testCase.expectedType == activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY {
				expected.Count++
				expected.HandoffState.Count = 1
				expected.HandoffState.StartToCloseStartedTime = nil
				expected.HandoffState.StartToCloseTaskDispatchTime = nil
				expected.HandoffState.StartToCloseStamp++
			} else {
				expected.HandoffState.Count++
			}

			expected.CurrentRetryIntervalSource = activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_RETRY_POLICY
			if testCase.retryIntervalOverride > 0 {
				expected.CurrentRetryIntervalSource = activitypb.ACTIVITY_RETRY_INTERVAL_SOURCE_WORKER_OVERRIDE
			}

			expected.CurrentRetryInterval = durationpb.New(testCase.expectedRetryInterval)
			expected.DispatchTime = timestamppb.New(now.Add(testCase.expectedRetryInterval))
			protorequire.ProtoEqual(t, expected, attempt)
			require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, a.GetStatus())
			require.False(t, a.GetHandedOff())
			require.Equal(t, []chasm.MockTask{
				{Component: a, Attributes: chasm.TaskAttributes{ScheduledTime: expected.DispatchTime.AsTime().Add(scheduleToStartTimeout)}, Payload: &activitypb.ScheduleToStartTimeoutTask{Stamp: expected.Stamp}},
				{Component: a, Attributes: chasm.TaskAttributes{ScheduledTime: expected.DispatchTime.AsTime()}, Payload: &activitypb.ActivityDispatchTask{Stamp: expected.Stamp, DispatchReason: activitypb.DISPATCH_REASON_RETRY, StartDelayBucket: activitypb.START_DELAY_BUCKET_NONE}},
			}, ctx.Tasks)
		})
	}
}

func TestHandoffRetryEligibility(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name                     string
		handedOff                bool
		timer                    enumspb.TimeoutType
		failure                  *failurepb.Failure
		mainNil, handoffNil      bool
		excluded                 bool
		maximumAttempts          int32
		scheduleToCloseRemaining time.Duration
		expectedType             activitypb.ActivityRetryType
		expectedState            enumspb.RetryState
	}{
		{
			name: "handoff retry reaches schedule-to-close", scheduleToCloseRemaining: 21 * time.Second,
			expectedType: activitypb.ACTIVITY_RETRY_TYPE_HANDOFF, expectedState: enumspb.RETRY_STATE_TIMEOUT,
		},
		{
			name: "activity retry reaches schedule-to-close", handedOff: true, scheduleToCloseRemaining: 20 * time.Second,
			expectedType: activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, expectedState: enumspb.RETRY_STATE_TIMEOUT,
		},
		{
			name: "submission application exclusion", excluded: true,
			failure:      &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "application-error"}}},
			expectedType: activitypb.ACTIVITY_RETRY_TYPE_HANDOFF, expectedState: enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE,
		},
		{
			name: "external application exclusion", handedOff: true, excluded: true,
			failure:      &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "application-error"}}},
			expectedType: activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, expectedState: enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE,
		},
		{name: "handoff nil with valid main policy", handoffNil: true, expectedType: activitypb.ACTIVITY_RETRY_TYPE_HANDOFF, expectedState: enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET},
		{name: "selected main nil", mainNil: true, handedOff: true, expectedType: activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, expectedState: enumspb.RETRY_STATE_RETRY_POLICY_NOT_SET},
		{name: "handoff exclusions", timer: enumspb.TIMEOUT_TYPE_START_TO_HANDOFF, excluded: true, expectedType: activitypb.ACTIVITY_RETRY_TYPE_HANDOFF, expectedState: enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE},
		{name: "main exclusions", handedOff: true, timer: enumspb.TIMEOUT_TYPE_HEARTBEAT, excluded: true, expectedType: activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, expectedState: enumspb.RETRY_STATE_NON_RETRYABLE_FAILURE},
		{name: "handoff maximum attempts", maximumAttempts: 2, expectedType: activitypb.ACTIVITY_RETRY_TYPE_HANDOFF, expectedState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED},
		{name: "main maximum attempts", handedOff: true, maximumAttempts: 3, expectedType: activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, expectedState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			a, ctx := newHandoffRetryTestActivity(t)
			attempt := a.LastAttempt.Get(ctx)
			a.HandedOff = testCase.handedOff
			if testCase.scheduleToCloseRemaining > 0 {
				a.ScheduleToCloseTimeout = durationpb.New(ctx.Now(a).Sub(a.GetScheduleTime().AsTime()) + testCase.scheduleToCloseRemaining)
			}

			if testCase.mainNil {
				a.RetryPolicy = nil
			}

			if testCase.handoffNil {
				a.HandoffOptions.RetryPolicy = nil
			}

			policy := a.GetHandoffOptions().GetRetryPolicy()
			if testCase.expectedType == activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY {
				policy = a.GetRetryPolicy()
			}

			if testCase.excluded {
				if testCase.timer == enumspb.TIMEOUT_TYPE_UNSPECIFIED {
					policy.NonRetryableErrorTypes = []string{"application-error"}
				} else {
					policy.NonRetryableErrorTypes = []string{retrypolicy.TimeoutFailureTypePrefix + testCase.timer.String()}
				}
			}

			if testCase.maximumAttempts > 0 {
				policy.MaximumAttempts = testCase.maximumAttempts
			}

			event := retryEvent{failure: testCase.failure, serverTimeoutType: testCase.timer}
			if testCase.timer != enumspb.TIMEOUT_TYPE_UNSPECIFIED {
				event.failure = createActivityTimeoutFailure(testCase.timer)
			}

			before := common.CloneProto(attempt)

			state, err := a.tryReschedule(ctx, event)
			require.NoError(t, err)
			require.Equal(t, testCase.expectedState, state)
			protorequire.ProtoEqual(t, before, attempt)
			require.Empty(t, ctx.Tasks)
		})
	}
}

func TestHandoffRetryOperatorPrecedence(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name               string
		optionsPresent     bool
		handedOff          bool
		requestedStatus    activitypb.ActivityExecutionStatus
		nonRetryable       bool
		expectedRetryState enumspb.RetryState
		expectedStatus     activitypb.ActivityExecutionStatus
	}{
		{
			name:               "pause before handoff without options",
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		},
		{
			name: "reset before handoff without options", nonRetryable: true,
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_IN_PROGRESS,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		},
		{
			name: "pause after handoff without options", handedOff: true,
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		},
		{
			name: "reset after handoff without options", handedOff: true, nonRetryable: true,
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_IN_PROGRESS,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		},
		{
			name: "pause before handoff with options", optionsPresent: true,
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		},
		{
			name: "reset before handoff with options", optionsPresent: true, nonRetryable: true,
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_IN_PROGRESS,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		},
		{
			name: "pause after handoff with options", optionsPresent: true, handedOff: true,
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_PAUSE_REQUESTED,
		},
		{
			name: "reset after handoff with options", optionsPresent: true, handedOff: true, nonRetryable: true,
			requestedStatus:    activitypb.ACTIVITY_EXECUTION_STATUS_RESET_REQUESTED,
			expectedRetryState: enumspb.RETRY_STATE_IN_PROGRESS,
			expectedStatus:     activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			a, ctx := newHandoffRetryTestActivity(t)
			a.HandedOff = testCase.handedOff
			if !testCase.optionsPresent {
				a.HandoffOptions = nil
			}

			a.Status = testCase.requestedStatus
			policy, _ := a.retryPolicyAndCount(ctx, a.retryTypeForFailure())
			policy.MaximumAttempts = 1
			failure := &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NonRetryable: testCase.nonRetryable}}}

			state, err := a.tryReschedule(ctx, retryEvent{failure: failure})
			require.NoError(t, err)
			require.Equal(t, testCase.expectedRetryState, state)
			require.Equal(t, testCase.expectedStatus, a.GetStatus())

			if testCase.expectedStatus == activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED {
				// A pending reset still applies to a non-retryable failure.
				require.EqualValues(t, 1, a.LastAttempt.Get(ctx).GetCount())
				require.Nil(t, a.LastAttempt.Get(ctx).GetHandoffState().GetStartToCloseStartedTime())
				require.NotEmpty(t, ctx.Tasks)
			} else {
				// Exhausting retries leaves the pause request pending.
				require.Empty(t, ctx.Tasks)
			}
		})
	}
}

func newHandoffRetryTestActivity(t *testing.T) (*Activity, *chasm.MockMutableContext) {
	t.Helper()

	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return defaultTime.Add(10 * time.Second) }}}
	injectActivityContext(t, ctx)
	activityContextFromChasm(ctx).config.BreakdownMetricsByTaskQueue = dynamicconfig.GetBoolPropertyFnFilteredByTaskQueue(true)

	firstTaskDispatchTime := defaultTime.Add(-2 * time.Second)
	a := &Activity{
		ActivityState: &activitypb.ActivityState{
			Status:                 activitypb.ACTIVITY_EXECUTION_STATUS_STARTED,
			ScheduleTime:           timestamppb.New(defaultTime),
			ActivityType:           &commonpb.ActivityType{Name: "test-activity"},
			TaskQueue:              &taskqueuepb.TaskQueue{Name: "test-queue"},
			ScheduleToCloseTimeout: durationpb.New(time.Hour),
			ScheduleToStartTimeout: durationpb.New(40 * time.Second),
			StartToCloseTimeout:    durationpb.New(time.Minute),
			RetryPolicy: &commonpb.RetryPolicy{
				InitialInterval:    durationpb.New(5 * time.Second),
				MaximumInterval:    durationpb.New(time.Minute),
				BackoffCoefficient: 2,
				MaximumAttempts:    5,
			},
			HandoffOptions: &apiactivitypb.HandoffOptions{
				StartToHandoffTimeout: durationpb.New(30 * time.Second),
				HandoffToCloseTimeout: durationpb.New(50 * time.Second),
				RetryPolicy: &commonpb.RetryPolicy{
					InitialInterval:    durationpb.New(7 * time.Second),
					MaximumInterval:    durationpb.New(time.Minute),
					BackoffCoefficient: 3,
					MaximumAttempts:    4,
				},
			},
		},
		LastAttempt: chasm.NewDataField(ctx, &activitypb.ActivityAttemptState{
			Count:        3,
			Stamp:        7,
			StartedStamp: 7,
			StartedTime:  timestamppb.New(defaultTime),
			HandoffState: &activitypb.ActivityAttemptState_HandoffState{
				Count:                        2,
				StartToCloseStartedTime:      timestamppb.New(defaultTime),
				StartToCloseStamp:            4,
				StartToCloseTaskDispatchTime: timestamppb.New(firstTaskDispatchTime),
			},
		}),
		Outcome:     chasm.NewDataField(ctx, &activitypb.ActivityOutcome{}),
		RequestData: chasm.NewDataField(ctx, &activitypb.ActivityRequestData{}),
	}

	return a, ctx
}

func TestTryRescheduleRejectsInvalidTimeout(t *testing.T) {
	t.Parallel()

	for _, testCase := range []struct {
		name           string
		withoutOptions bool
		timeout        enumspb.TimeoutType
	}{
		{name: "submission timeout without options", withoutOptions: true, timeout: enumspb.TIMEOUT_TYPE_START_TO_HANDOFF},
		{name: "completion timeout without options", withoutOptions: true, timeout: enumspb.TIMEOUT_TYPE_HANDOFF_TO_CLOSE},
		{name: "unknown timeout", timeout: enumspb.TimeoutType(100)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			a, ctx := newHandoffRetryTestActivity(t)
			if testCase.withoutOptions {
				a.HandoffOptions = nil
			}

			beforeState := common.CloneProto(a.ActivityState)
			beforeAttempt := common.CloneProto(a.LastAttempt.Get(ctx))

			_, err := a.tryReschedule(ctx, retryEvent{
				serverTimeoutType: testCase.timeout,
				failure:           createActivityTimeoutFailure(testCase.timeout),
			})
			require.ErrorAs(t, err, new(*serviceerror.Internal))
			protorequire.ProtoEqual(t, beforeState, a.ActivityState)
			protorequire.ProtoEqual(t, beforeAttempt, a.LastAttempt.Get(ctx))
			require.Empty(t, ctx.Tasks)
		})
	}
}

func TestCalculateHandoffDeadlines(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	for _, testCase := range []struct {
		name     string
		input    handoffDeadlineInput
		expected handoffDeadlines
		invalid  bool
	}{
		{
			name: "worker phase",
			input: handoffDeadlineInput{DeliveryActive: true, TaskStartedAt: start.Add(10 * time.Second), StartToCloseStartedAt: start,
				HandoffAt: start, LastHeartbeatAt: start.Add(5 * time.Second),
				StartToCloseTimeout: time.Minute, StartToHandoffTimeout: 30 * time.Second, HandoffToCloseTimeout: time.Minute, PreHandoffHeartbeatTimeout: 20 * time.Second, PostHandoffHeartbeatTimeout: time.Minute},
			expected: handoffDeadlines{StartToClose: start.Add(time.Minute), StartToHandoff: start.Add(40 * time.Second), Heartbeat: start.Add(30 * time.Second)},
		},
		{
			name: "completion phase ignores past submission deadline",
			input: handoffDeadlineInput{DeliveryActive: true, HandedOff: true, TaskStartedAt: start, StartToCloseStartedAt: start, HandoffAt: start.Add(20 * time.Second), LastHeartbeatAt: start.Add(15 * time.Second),
				StartToCloseTimeout: 2 * time.Hour, StartToHandoffTimeout: 10 * time.Second, HandoffToCloseTimeout: time.Hour, PostHandoffHeartbeatTimeout: 30 * time.Second},
			expected: handoffDeadlines{StartToClose: start.Add(2 * time.Hour), HandoffToClose: start.Add(time.Hour + 20*time.Second), Heartbeat: start.Add(50 * time.Second)},
		},
		{
			name: "heartbeat after handoff",
			input: handoffDeadlineInput{DeliveryActive: true, HandedOff: true, TaskStartedAt: start, StartToCloseStartedAt: start, HandoffAt: start.Add(20 * time.Second),
				LastHeartbeatAt: start.Add(40 * time.Second), PostHandoffHeartbeatTimeout: 30 * time.Second},
			expected: handoffDeadlines{Heartbeat: start.Add(70 * time.Second)},
		},
		{
			name:     "carried budget without delivery",
			input:    handoffDeadlineInput{StartToCloseStartedAt: start, StartToCloseTimeout: time.Minute, StartToHandoffTimeout: time.Second, HandoffToCloseTimeout: time.Hour, HandoffAt: start},
			expected: handoffDeadlines{StartToClose: start.Add(time.Minute)},
		},
		{
			name:  "inactive historical anchors",
			input: handoffDeadlineInput{TaskStartedAt: start, HandoffAt: start, StartToCloseTimeout: time.Minute, StartToHandoffTimeout: time.Second},
		},
		{
			name:  "pre handoff heartbeat disabled independently",
			input: handoffDeadlineInput{DeliveryActive: true, TaskStartedAt: start, StartToCloseStartedAt: start, PostHandoffHeartbeatTimeout: time.Second},
		},
		{
			name: "post handoff heartbeat disabled independently",
			input: handoffDeadlineInput{DeliveryActive: true, HandedOff: true, TaskStartedAt: start, StartToCloseStartedAt: start,
				HandoffAt: start.Add(20 * time.Second), PreHandoffHeartbeatTimeout: time.Second},
		},
		{
			name:    "missing pickup",
			input:   handoffDeadlineInput{DeliveryActive: true, StartToCloseStartedAt: start},
			invalid: true,
		},
		{
			name:  "start to close disabled during backoff",
			input: handoffDeadlineInput{StartToCloseStartedAt: start},
		},
		{
			name:    "missing start to close start with disabled timeout",
			input:   handoffDeadlineInput{DeliveryActive: true, TaskStartedAt: start},
			invalid: true,
		},
		{
			name:    "missing start to close start with enabled timeout",
			input:   handoffDeadlineInput{DeliveryActive: true, TaskStartedAt: start, StartToCloseTimeout: time.Minute},
			invalid: true,
		},
		{
			name:    "missing handoff",
			input:   handoffDeadlineInput{DeliveryActive: true, HandedOff: true, TaskStartedAt: start, StartToCloseStartedAt: start},
			invalid: true,
		},
		{
			name:    "completion without delivery",
			input:   handoffDeadlineInput{HandedOff: true, HandoffAt: start},
			invalid: true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			actual, err := calculateHandoffDeadlines(testCase.input)
			if testCase.invalid {
				require.ErrorAs(t, err, new(*serviceerror.Internal))
				require.Equal(t, handoffDeadlines{}, actual)
				return
			}

			require.NoError(t, err)
			require.Equal(t, testCase.expected, actual)
		})
	}
}

func TestWorkflowActivityDispatch(t *testing.T) {
	t.Run("RescheduleOnWorkflowReset", testRescheduleOnWorkflowResetReissuesScheduledTasks)
	t.Run("ParentPause", testParentPauseDispatchPreservesRetryAndActiveAttempts)
	t.Run("ResumePreservesResetDispatchTime", testWorkflowResumePreservesActivityResetDispatchTime)
	t.Run("ResumeScheduleToStartTimer", testWorkflowResumeDoesNotDuplicateScheduleToStartTimer)
}

func testRescheduleOnWorkflowResetReissuesScheduledTasks(t *testing.T) {
	t.Parallel()
	resetTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return resetTime }}}
	attempt := &activitypb.ActivityAttemptState{Count: 1, Stamp: 7, DispatchTime: timestamppb.New(resetTime.Add(-time.Hour))}
	a := &Activity{
		ActivityState: &activitypb.ActivityState{
			Status: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, ScheduleTime: timestamppb.New(resetTime.Add(-time.Hour)),
			ScheduleToStartTimeout: durationpb.New(time.Minute), ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
			ScheduleToCloseStamp: 4,
		},
		LastAttempt: chasm.NewDataField(ctx, attempt),
	}

	valid, err := a.IsDispatchTaskValid(ctx, 7)
	require.NoError(t, err)
	require.True(t, valid)
	a.RescheduleOnWorkflowReset(ctx, resetTime)
	valid, err = a.IsDispatchTaskValid(ctx, 7)
	require.NoError(t, err)
	require.False(t, valid, "the pre-reset dispatch stamp must be obsolete")
	valid, err = a.IsDispatchTaskValid(ctx, 8)
	require.NoError(t, err)
	require.True(t, valid, "the reissued dispatch stamp must remain valid")
	require.Equal(t, resetTime.Add(-time.Hour), a.GetScheduleTime().AsTime(), "the schedule time must not move")
	require.Equal(t, resetTime, attempt.GetDispatchTime().AsTime())
	require.Equal(t, int32(8), attempt.GetStamp())
	require.Equal(t, int32(5), a.GetScheduleToCloseStamp())
	var dispatches, startTimeouts, closeTimeouts int
	for _, task := range ctx.Tasks {
		switch payload := task.Payload.(type) {
		case *activitypb.ActivityDispatchTask:
			dispatches++
			require.Equal(t, int32(8), payload.GetStamp())
			require.Equal(t, resetTime, task.Attributes.ScheduledTime)
		case *activitypb.ScheduleToStartTimeoutTask:
			startTimeouts++
			require.Equal(t, int32(8), payload.GetStamp())
			require.Equal(t, resetTime.Add(time.Minute), task.Attributes.ScheduledTime)
		case *activitypb.ScheduleToCloseTimeoutTask:
			closeTimeouts++
			require.Equal(t, int32(5), payload.GetStamp())
			require.Equal(t, resetTime.Add(10*time.Minute), task.Attributes.ScheduledTime,
				"ScheduleToClose task must use the workflow reset time")
		default:
			t.Fatalf("unexpected task %T", task.Payload)
		}
	}
	require.Equal(t, 1, dispatches)
	require.Equal(t, 1, startTimeouts)
	require.Equal(t, 1, closeTimeouts)
	require.Equal(t, resetTime.Add(-50*time.Minute), a.scheduleToCloseDeadline(), "retry expiration must retain the original schedule time")

	// A later timeout update must retain the reset time as the timer's anchor.
	a.ScheduleToCloseTimeout = durationpb.New(20 * time.Minute)
	ctx.Tasks = nil
	a.reissueScheduleToClose(ctx)
	require.Len(t, ctx.Tasks, 1)
	require.Equal(t, resetTime.Add(20*time.Minute), ctx.Tasks[0].Attributes.ScheduledTime)
	require.Equal(t, resetTime.Add(-40*time.Minute), a.scheduleToCloseDeadline())

	data, err := proto.Marshal(a.ActivityState)
	require.NoError(t, err)
	restoredState := &activitypb.ActivityState{}
	require.NoError(t, proto.Unmarshal(data, restoredState))
	restored := &Activity{ActivityState: restoredState}
	require.Equal(t, resetTime.Add(20*time.Minute), restored.scheduleToCloseTaskDeadline())
	require.Equal(t, resetTime.Add(-40*time.Minute), restored.scheduleToCloseDeadline())
}

func TestScheduleToCloseTimerWithoutWorkflowReset(t *testing.T) {
	ctx := &chasm.MockMutableContext{}
	scheduledTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	a := &Activity{ActivityState: &activitypb.ActivityState{
		ScheduleTime: timestamppb.New(scheduledTime), StartDelay: durationpb.New(time.Minute),
		ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
	}}
	a.reissueScheduleToClose(ctx)
	require.Len(t, ctx.Tasks, 1)
	require.Equal(t, scheduledTime.Add(11*time.Minute), ctx.Tasks[0].Attributes.ScheduledTime)
}

func testParentPauseDispatchPreservesRetryAndActiveAttempts(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		status activitypb.ActivityExecutionStatus
	}{
		{"scheduled", activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
		{"paused", activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED},
		{"started", activitypb.ACTIVITY_EXECUTION_STATUS_STARTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &chasm.MockMutableContext{MockContext: chasm.MockContext{HandleNow: func(chasm.Component) time.Time { return now }}}
			dispatchAt := now.Add(10 * time.Minute)
			attempt := &activitypb.ActivityAttemptState{Count: 2, Stamp: 7, DispatchTime: timestamppb.New(dispatchAt)}
			a := &Activity{
				ActivityState: &activitypb.ActivityState{
					Status: tc.status, ScheduleTime: timestamppb.New(now),
					ScheduleToStartTimeout: durationpb.New(time.Minute),
				},
				LastAttempt: chasm.NewDataField(ctx, attempt),
			}
			require.NoError(t, a.OnWorkflowPaused(ctx))
			a.OnWorkflowUnpaused(ctx)
			if tc.status != activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED {
				require.Equal(t, int32(7), attempt.GetStamp())
				require.Empty(t, ctx.Tasks)
				return
			}
			require.Equal(t, int32(8), attempt.GetStamp())
			var dispatches, timeouts int
			for _, task := range ctx.Tasks {
				switch v := task.Payload.(type) {
				case *activitypb.ActivityDispatchTask:
					dispatches++
					require.Equal(t, dispatchAt, task.Attributes.ScheduledTime)
					require.Equal(t, int32(8), v.GetStamp())
				case *activitypb.ScheduleToStartTimeoutTask:
					timeouts++
					require.Equal(t, dispatchAt.Add(time.Minute), task.Attributes.ScheduledTime)
					require.Equal(t, int32(8), v.GetStamp())
				default:
					t.Fatalf("unexpected task %T", task.Payload)
				}
			}
			require.Equal(t, 1, dispatches)
			require.GreaterOrEqual(t, timeouts, 1)
		})
	}
}

func testWorkflowResumePreservesActivityResetDispatchTime(t *testing.T) {
	t.Parallel()
	a, ctx := newHandoffRetryTestActivity(t)
	now := defaultTime.Add(time.Second)
	ctx.HandleNow = func(chasm.Component) time.Time { return now }
	a.Status = activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED
	a.ScheduleTime = timestamppb.New(defaultTime)
	// Workflow pause invalidates the queued Activity dispatch.
	require.NoError(t, a.OnWorkflowPaused(ctx))
	// Model an Activity reset whose jitter selected a dispatch 30 seconds from now.
	resetDispatch := now.Add(30 * time.Second)
	require.NoError(t, TransitionReset.Apply(a, ctx, resetEvent{req: &workflowservice.ResetActivityExecutionRequest{}, resetTime: resetDispatch, metricsHandler: metrics.NoopMetricsHandler}))
	require.Equal(t, resetDispatch, a.LastAttempt.Get(ctx).GetDispatchTime().AsTime())
	now = now.Add(5 * time.Second)
	ctx.Tasks = nil
	// Workflow unpause must reissue the Activity dispatch at the reset's saved time.
	a.OnWorkflowUnpaused(ctx)
	var dispatches []chasm.MockTask
	for _, task := range ctx.Tasks {
		if _, ok := task.Payload.(*activitypb.ActivityDispatchTask); ok {
			dispatches = append(dispatches, task)
		}
	}
	require.Len(t, dispatches, 1)
	require.Equal(t, resetDispatch, dispatches[0].Attributes.ScheduledTime, "Workflow unpause must preserve the Activity reset's jittered dispatch time")
}

func testWorkflowResumeDoesNotDuplicateScheduleToStartTimer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		count          int32
		dispatchOffset time.Duration
		resumeOffset   time.Duration
		startDelay     time.Duration
	}{
		{name: "first attempt", count: 1, resumeOffset: 3 * time.Second},
		{name: "retry", count: 2, dispatchOffset: 20 * time.Second, resumeOffset: 3 * time.Second},
		{name: "future start delay", count: 1, dispatchOffset: 20 * time.Second, resumeOffset: 3 * time.Second, startDelay: 20 * time.Second},
		{name: "deadline passed while paused", count: 1, resumeOffset: 15 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, ctx := newHandoffRetryTestActivity(t)
			now := defaultTime.Add(time.Second)
			ctx.HandleNow = func(chasm.Component) time.Time { return now }
			a.Status = activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED
			a.ScheduleTime = timestamppb.New(defaultTime)
			a.FirstAttemptStartedTime = nil
			a.ScheduleToStartTimeout = durationpb.New(10 * time.Second)
			a.StartDelay = durationpb.New(tc.startDelay)
			attempt := a.LastAttempt.Get(ctx)
			*attempt = activitypb.ActivityAttemptState{Count: tc.count, Stamp: 7, DispatchTime: timestamppb.New(defaultTime.Add(tc.dispatchOffset)), HandoffState: &activitypb.ActivityAttemptState_HandoffState{Count: 1}}
			ctx.Tasks = nil
			require.NoError(t, a.OnWorkflowPaused(ctx))
			var timer *activitypb.ScheduleToStartTimeoutTask
			for _, task := range ctx.Tasks {
				if timeout, ok := task.Payload.(*activitypb.ScheduleToStartTimeoutTask); ok {
					require.Nil(t, timer)
					timer = timeout
					require.Equal(t, defaultTime.Add(tc.dispatchOffset+10*time.Second), task.Attributes.ScheduledTime)
				}
			}
			require.NotNil(t, timer)
			now = defaultTime.Add(tc.resumeOffset)
			ctx.Tasks = nil
			a.OnWorkflowUnpaused(ctx)
			var dispatch *activitypb.ActivityDispatchTask
			for _, task := range ctx.Tasks {
				_, isTimer := task.Payload.(*activitypb.ScheduleToStartTimeoutTask)
				require.False(t, isTimer, "resume must not create another Schedule-to-Start timer")
				if dispatchTask, ok := task.Payload.(*activitypb.ActivityDispatchTask); ok {
					require.Nil(t, dispatch)
					dispatch = dispatchTask
					wantDispatchTime := now
					if tc.count > 1 || tc.startDelay > tc.resumeOffset {
						wantDispatchTime = defaultTime.Add(tc.dispatchOffset)
					}
					require.Equal(t, wantDispatchTime, task.Attributes.ScheduledTime)
				}
			}
			require.NotNil(t, dispatch)
			require.Equal(t, timer.GetStamp(), dispatch.GetStamp())
			valid, err := newScheduleToStartTimeoutTaskHandler().Validate(ctx, a, chasm.TaskInvocation{}, timer)
			require.NoError(t, err)
			require.True(t, valid, "the timer created during pause must remain valid")
			if tc.resumeOffset < 10*time.Second {
				now = now.Add(time.Second)
				ctx.Tasks = nil
				require.NoError(t, a.OnWorkflowPaused(ctx))
				var secondTimer *activitypb.ScheduleToStartTimeoutTask
				for _, task := range ctx.Tasks {
					if timeout, ok := task.Payload.(*activitypb.ScheduleToStartTimeoutTask); ok {
						require.Nil(t, secondTimer)
						secondTimer = timeout
						require.Equal(t, defaultTime.Add(tc.dispatchOffset+10*time.Second), task.Attributes.ScheduledTime, "another pause must not extend the original deadline")
					}
				}
				require.NotNil(t, secondTimer)
				require.Greater(t, secondTimer.GetStamp(), timer.GetStamp())
			}
		})
	}
}

type prepareRetryRecordingStore struct {
	*Activity
	calls int
	pause bool
	err   error
}

func (s *prepareRetryRecordingStore) PrepareRetry(ctx chasm.MutableContext, a *Activity) error {
	s.calls++
	if s.pause {
		_, err := a.Pause(ctx, &activitypb.PauseActivityExecutionRequest{})
		return err
	}

	return s.err
}

func TestPrepareRetryDuringScheduledHandoffTimeout(t *testing.T) {
	for _, testCase := range []struct {
		name           string
		pauseOnTimeout bool
		expectedStatus activitypb.ActivityExecutionStatus
	}{
		{name: "successful retry", expectedStatus: activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED},
		{name: "workflow rule pauses retry", pauseOnTimeout: true, expectedStatus: activitypb.ACTIVITY_EXECUTION_STATUS_PAUSED},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			a, ctx := newHandoffRetryTestActivity(t)
			owner := &prepareRetryRecordingStore{Activity: a}
			a.Store = chasm.NewMockParentPtr[ActivityStore](owner)
			now := ctx.Now(a)
			ctx.HandleNow = func(chasm.Component) time.Time { return now }

			attempt := a.LastAttempt.Get(ctx)
			initialAttempt := attempt.GetCount()
			deadline := attempt.GetHandoffState().GetStartToCloseStartedTime().AsTime().Add(a.GetStartToCloseTimeout().AsDuration())
			timeoutTask := &activitypb.HandoffStartToCloseTimeoutTask{Stamp: attempt.GetHandoffState().GetStartToCloseStamp()}

			retryState, err := a.tryReschedule(ctx, retryEvent{
				overridingRetryInterval: 90 * time.Second,
				failure:                 &failurepb.Failure{Message: "submission failed"},
			})
			require.NoError(t, err)
			require.Equal(t, enumspb.RETRY_STATE_IN_PROGRESS, retryState)
			require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED, a.GetStatus())
			require.Equal(t, activitypb.ACTIVITY_RETRY_TYPE_HANDOFF, attempt.GetPendingRetryType())
			require.Equal(t, 1, owner.calls, "started handoff retry invokes the hook")

			// The start-to-close timer expires before the next handoff pickup.
			owner.pause = testCase.pauseOnTimeout
			ctx.Tasks = nil
			now = deadline
			handler := newHandoffStartToCloseTimeoutTaskHandler()
			attrs := chasm.TaskAttributes{ScheduledTime: now}
			valid, err := handler.Validate(ctx, a, chasm.TaskInvocation{TaskAttributes: attrs}, timeoutTask)
			require.NoError(t, err)
			require.True(t, valid)

			require.NoError(t, handler.Execute(ctx, a, attrs, timeoutTask))
			require.Equal(t, 2, owner.calls, "scheduled timeout invokes the hook before activity retry")
			require.Equal(t, testCase.expectedStatus, a.GetStatus())
			require.Equal(t, initialAttempt+1, attempt.GetCount())
			require.Equal(t, activitypb.ACTIVITY_RETRY_TYPE_ACTIVITY, attempt.GetPendingRetryType())
			require.EqualValues(t, 1, attempt.GetHandoffState().GetCount())
			require.Nil(t, attempt.GetHandoffState().GetStartToCloseStartedTime())

			failure := attempt.GetLastFailureDetails().GetFailure()
			require.Equal(t, enumspb.TIMEOUT_TYPE_START_TO_CLOSE, failure.GetTimeoutFailureInfo().GetTimeoutType())

			if testCase.pauseOnTimeout {
				require.Empty(t, ctx.Tasks, "a paused retry must wait for unpause before dispatch")
			}
		})
	}

	t.Run("hook error", func(t *testing.T) {
		a, ctx := newHandoffRetryTestActivity(t)
		a.Status = activitypb.ACTIVITY_EXECUTION_STATUS_SCHEDULED
		hookErr := errors.New("prepare retry failed")
		owner := &prepareRetryRecordingStore{Activity: a, err: hookErr}
		a.Store = chasm.NewMockParentPtr[ActivityStore](owner)
		attempt := a.LastAttempt.Get(ctx)
		originalCount, originalStamp := attempt.GetCount(), attempt.GetStamp()

		_, err := a.tryReschedule(ctx, retryEvent{
			serverTimeoutType: enumspb.TIMEOUT_TYPE_START_TO_CLOSE,
			failure:           createActivityTimeoutFailure(enumspb.TIMEOUT_TYPE_START_TO_CLOSE),
		})
		require.ErrorIs(t, err, hookErr)
		require.Equal(t, 1, owner.calls)
		require.Equal(t, originalCount, attempt.GetCount())
		require.Equal(t, originalStamp, attempt.GetStamp())
		require.Empty(t, ctx.Tasks)
	})
}
