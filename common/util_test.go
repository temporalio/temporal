package common

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/primitives/timestamp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protopack"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestIsContextDeadlineExceededErr(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancel()
	require.True(t, IsContextDeadlineExceededErr(ctx.Err()))
	require.True(t, IsContextDeadlineExceededErr(serviceerror.NewDeadlineExceeded("something")))

	require.False(t, IsContextDeadlineExceededErr(errors.New("some random error")))

	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	require.False(t, IsContextDeadlineExceededErr(ctx.Err()))
}

func TestIsContextCanceledErr(t *testing.T) {
	require.True(t, IsContextCanceledErr(serviceerror.NewCanceled("something")))
	require.False(t, IsContextCanceledErr(errors.New("some random error")))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.True(t, IsContextCanceledErr(ctx.Err()))
}

func TestMapShardID_ByNamespaceWorkflow_4And16(t *testing.T) {
	namespaceID := uuid.NewString()
	workflowID := uuid.NewString()
	shardID4 := WorkflowIDToHistoryShard(namespaceID, workflowID, 4)
	shardID16 := WorkflowIDToHistoryShard(namespaceID, workflowID, 16)

	targetShardIDs := MapShardID(16, 4, shardID16)
	require.Equal(t, []int32{
		shardID4,
	}, targetShardIDs)

	targetShardIDs = MapShardID(4, 16, shardID4)
	found := slices.Contains(targetShardIDs, shardID16)
	require.True(t, found)
}

func TestMapShardID_1To4(t *testing.T) {
	sourceShardCount := int32(1)
	targetShardCount := int32(4)

	targetShards := MapShardID(sourceShardCount, targetShardCount, 1)
	require.Equal(t, []int32{
		1, 2, 3, 4,
	}, targetShards)
}

func TestMapShardID_4To1(t *testing.T) {
	sourceShardCount := int32(4)
	targetShardCount := int32(1)

	targetShards := MapShardID(sourceShardCount, targetShardCount, 4)
	require.Equal(t, []int32{1}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 3)
	require.Equal(t, []int32{1}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 2)
	require.Equal(t, []int32{1}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 1)
	require.Equal(t, []int32{1}, targetShards)
}

func TestMapShardID_4To16(t *testing.T) {
	sourceShardCount := int32(4)
	targetShardCount := int32(16)

	targetShards := MapShardID(sourceShardCount, targetShardCount, 1)
	require.Equal(t, []int32{
		1, 5, 9, 13,
	}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 2)
	require.Equal(t, []int32{
		2, 6, 10, 14,
	}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 3)
	require.Equal(t, []int32{
		3, 7, 11, 15,
	}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 4)
	require.Equal(t, []int32{
		4, 8, 12, 16,
	}, targetShards)
}

func TestMapShardID_16To4(t *testing.T) {
	sourceShardCount := int32(16)
	targetShardCount := int32(4)

	targetShards := MapShardID(sourceShardCount, targetShardCount, 16)
	require.Equal(t, []int32{4}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 15)
	require.Equal(t, []int32{3}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 14)
	require.Equal(t, []int32{2}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 13)
	require.Equal(t, []int32{1}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 12)
	require.Equal(t, []int32{4}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 11)
	require.Equal(t, []int32{3}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 10)
	require.Equal(t, []int32{2}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 9)
	require.Equal(t, []int32{1}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 8)
	require.Equal(t, []int32{4}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 7)
	require.Equal(t, []int32{3}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 6)
	require.Equal(t, []int32{2}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 5)
	require.Equal(t, []int32{1}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 4)
	require.Equal(t, []int32{4}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 3)
	require.Equal(t, []int32{3}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 2)
	require.Equal(t, []int32{2}, targetShards)

	targetShards = MapShardID(sourceShardCount, targetShardCount, 1)
	require.Equal(t, []int32{1}, targetShards)
}

func TestVerifyShardIDMapping_1VS4(t *testing.T) {
	require.NoError(t, VerifyShardIDMapping(1, 4, 1, 1))
	require.NoError(t, VerifyShardIDMapping(1, 4, 1, 2))
	require.NoError(t, VerifyShardIDMapping(1, 4, 1, 3))
	require.NoError(t, VerifyShardIDMapping(1, 4, 1, 4))
}

func TestVerifyShardIDMapping_2VS4(t *testing.T) {
	require.NoError(t, VerifyShardIDMapping(2, 4, 1, 1))
	require.Error(t, VerifyShardIDMapping(2, 4, 1, 2))
	require.NoError(t, VerifyShardIDMapping(2, 4, 1, 3))
	require.Error(t, VerifyShardIDMapping(2, 4, 1, 4))

	require.Error(t, VerifyShardIDMapping(2, 4, 2, 1))
	require.NoError(t, VerifyShardIDMapping(2, 4, 2, 2))
	require.Error(t, VerifyShardIDMapping(2, 4, 2, 3))
	require.NoError(t, VerifyShardIDMapping(2, 4, 2, 4))
}

func TestIsServiceClientTransientError_ResourceExhausted(t *testing.T) {
	require.False(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "Namespace RPS limit exceeded",
		},
	))
	require.False(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "Max number of conconcurrent pollers/updates/batch operation reached.",
		},
	))
	require.False(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "Namespace persistence RPS reached.",
		},
	))
	require.False(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "Workflow is busy.",
		},
	))
	require.False(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_APS_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
			Message: "APS limit exceeded",
		},
	))

	require.True(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: "System level RPS limit exceeded",
		},
	))
	require.True(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_PERSISTENCE_LIMIT,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: "System level persistence RPS reached.",
		},
	))
	require.True(t, IsServiceClientTransientError(
		&serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: "Mutable state cache is full",
		},
	))
}

func TestIsSystemResourceExhausted(t *testing.T) {
	require.True(t, isSystemResourceExhausted(&serviceerror.ResourceExhausted{
		Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
	}))
	require.False(t, isSystemResourceExhausted(&serviceerror.ResourceExhausted{
		Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
	}))
	require.False(t, isSystemResourceExhausted(&serviceerror.ResourceExhausted{
		Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_UNSPECIFIED,
	}))
	require.False(t, isSystemResourceExhausted(serviceerror.NewUnavailable("nope")))
	require.False(t, isSystemResourceExhausted(nil))
}

// ComputeNextDelay returns a negative sentinel ("done") when retries are
// exhausted, and a positive duration when another retry should happen.
func willRetry(d time.Duration) bool { return d >= 0 }

func TestCreateHistoryClientRetryPolicy_SystemREGating(t *testing.T) {
	systemRE := &serviceerror.ResourceExhausted{
		Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
		Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
		Message: "system overloaded",
	}
	unavailable := serviceerror.NewUnavailable("unavailable")
	nsRE := &serviceerror.ResourceExhausted{Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE}

	t.Run("flag on + system RE bypasses attempt cap", func(t *testing.T) {
		policy := CreateHistoryClientRetryPolicy(func() bool { return true })
		// Pass elapsedTime=0 to isolate the attempt-cap behavior from the
		// policy's 1-minute expiration; we want to prove the cap is bypassed.
		for attempt := 1; attempt <= 50; attempt++ {
			require.True(t, willRetry(policy.ComputeNextDelay(0, attempt, systemRE)),
				"attempt %d should still retry under flag=on + system RE", attempt)
		}
	})

	t.Run("flag off + system RE follows the cap", func(t *testing.T) {
		policy := CreateHistoryClientRetryPolicy(func() bool { return false })
		require.True(t, willRetry(policy.ComputeNextDelay(0, 1, systemRE)))
		require.False(t, willRetry(policy.ComputeNextDelay(0, 2, systemRE)))
	})

	t.Run("flag on + non-RE retryable follows the cap", func(t *testing.T) {
		policy := CreateHistoryClientRetryPolicy(func() bool { return true })
		require.True(t, willRetry(policy.ComputeNextDelay(0, 1, unavailable)))
		require.False(t, willRetry(policy.ComputeNextDelay(0, 2, unavailable)))
	})

	t.Run("flag on + namespace RE follows the cap", func(t *testing.T) {
		policy := CreateHistoryClientRetryPolicy(func() bool { return true })
		require.True(t, willRetry(policy.ComputeNextDelay(0, 1, nsRE)))
		require.False(t, willRetry(policy.ComputeNextDelay(0, 2, nsRE)))
	})
}

func TestCreateHistoryClientRetryPolicy_MixedErrorSequence(t *testing.T) {
	systemRE := &serviceerror.ResourceExhausted{Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM}
	unavailable := serviceerror.NewUnavailable("unavailable")
	policy := CreateHistoryClientRetryPolicy(func() bool { return true })

	// First attempt: system RE → extended branch with numAttempts=1.
	require.True(t, willRetry(policy.ComputeNextDelay(0, 1, systemRE)))

	// Second attempt: Unavailable → capped branch sees numAttempts=2 (== cap)
	// and returns done. Mixing in a non-RE error mid-sequence ends retries.
	require.False(t, willRetry(policy.ComputeNextDelay(0, 2, unavailable)))

	// Conversely: non-RE first, then system RE — the extended branch ignores
	// the cap, so we keep retrying.
	require.True(t, willRetry(policy.ComputeNextDelay(0, 1, unavailable)))
	require.True(t, willRetry(policy.ComputeNextDelay(0, 5, systemRE)))
}

// End-to-end test: drives ThrottleRetryContext against the actual
// CreateHistoryClientRetryPolicy and verifies (a) flag-on lets retries continue
// past the standard cap, (b) flag-off enforces the 2-attempt cap, and (c) the
// caller's context reliably stops a flag-on loop.
func TestCreateHistoryClientRetryPolicy_ThrottleRetryContext(t *testing.T) {
	systemRE := func() error {
		return &serviceerror.ResourceExhausted{
			Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
		}
	}

	t.Run("flag off caps at 2 attempts", func(t *testing.T) {
		policy := CreateHistoryClientRetryPolicy(func() bool { return false })
		attempts := 0
		op := func(_ context.Context) error {
			attempts++
			return systemRE()
		}
		err := backoff.ThrottleRetryContext(context.Background(), op, policy, IsServiceClientTransientError)
		require.Error(t, err)
		require.Equal(t, 2, attempts, "capped policy should make exactly 2 attempts")
	})

	t.Run("flag on retries past cap until ctx cancels", func(t *testing.T) {
		policy := CreateHistoryClientRetryPolicy(func() bool { return true })
		attempts := 0
		op := func(_ context.Context) error {
			attempts++
			return systemRE()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		err := backoff.ThrottleRetryContext(ctx, op, policy, IsServiceClientTransientError)
		require.Error(t, err)
		require.Greater(t, attempts, 2, "extended policy should retry past the standard cap")
	})

	t.Run("flag on respects ctx cancellation", func(t *testing.T) {
		policy := CreateHistoryClientRetryPolicy(func() bool { return true })
		op := func(_ context.Context) error { return systemRE() }
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := backoff.ThrottleRetryContext(ctx, op, policy, IsServiceClientTransientError)
		elapsed := time.Since(start)
		require.Error(t, err)
		// Throttle floor is ~1s, so without ctx cancellation this would block
		// far longer than 1s. The hard cap here proves ctx.Done() is what stops it.
		require.Less(t, elapsed, 2*time.Second, "ctx timeout should bound the retry loop")
	})
}

func TestCreateMatchingClientRetryPolicy_SystemREGating(t *testing.T) {
	systemRE := &serviceerror.ResourceExhausted{
		Scope: enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
	}
	policy := CreateMatchingClientRetryPolicy(func() bool { return true })
	for attempt := 1; attempt <= 50; attempt++ {
		require.True(t, willRetry(policy.ComputeNextDelay(0, attempt, systemRE)),
			"matching policy should not give up on system RE at attempt %d", attempt)
	}

	disabled := CreateMatchingClientRetryPolicy(func() bool { return false })
	require.True(t, willRetry(disabled.ComputeNextDelay(0, 1, systemRE)))
	require.False(t, willRetry(disabled.ComputeNextDelay(0, 2, systemRE)))
}

func TestMultiOperationErrorRetries(t *testing.T) {
	unavailableOpErr := serviceerror.NewMultiOperationExecution("err",
		[]error{serviceerror.NewUnavailable("err")})
	require.True(t, IsServiceHandlerRetryableError(unavailableOpErr))
	require.True(t, IsServiceClientTransientError(unavailableOpErr))

	invalidArgOpErr := serviceerror.NewMultiOperationExecution("err",
		[]error{serviceerror.NewInvalidArgument("err")})
	require.False(t, IsServiceHandlerRetryableError(invalidArgOpErr))
	require.False(t, IsServiceClientTransientError(invalidArgOpErr))

	nilOpErr := serviceerror.NewMultiOperationExecution("err",
		[]error{nil})
	require.False(t, IsServiceHandlerRetryableError(nilOpErr))
	require.False(t, IsServiceClientTransientError(nilOpErr))

	nilErrs := serviceerror.NewMultiOperationExecution("err", nil)
	require.False(t, IsServiceHandlerRetryableError(nilErrs))
	require.False(t, IsServiceClientTransientError(nilErrs))

	nilAndUnavailableOpErr := serviceerror.NewMultiOperationExecution("err",
		[]error{nil, serviceerror.NewUnavailable("err")})
	require.True(t, IsServiceHandlerRetryableError(nilAndUnavailableOpErr))
	require.True(t, IsServiceClientTransientError(nilAndUnavailableOpErr))
}

func TestDiscardUnknownProto(t *testing.T) {
	msRecord := &persistencespb.WorkflowMutableState{
		ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
			NamespaceId: uuid.NewString(),
			WorkflowId:  uuid.NewString(),
		},
		ExecutionState: &persistencespb.WorkflowExecutionState{
			RunId: uuid.NewString(),
			State: enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
		},
		TimerInfos: map[string]*persistencespb.TimerInfo{
			"timer1": {
				Version:        123,
				StartedEventId: 10,
			},
		},
		BufferedEvents: []*historypb.HistoryEvent{
			{
				EventId: -123,
				Version: 123,
				Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{
					ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{
						ScheduledEventId: 14,
						StartedEventId:   15,
					},
				},
			},
		},
		NextEventId: 101,
	}

	data, err := msRecord.Marshal()
	require.NoError(t, err)

	// now add some unknown fields to the record
	msRecord.ProtoReflect().SetUnknown(
		protopack.Message{
			protopack.Tag{Number: 1000, Type: protopack.BytesType},
		}.Marshal(),
	)
	msRecord.ExecutionInfo.ProtoReflect().SetUnknown(
		protopack.Message{
			protopack.Int32(-1),
		}.Marshal(),
	)
	msRecord.TimerInfos["timer1"].ProtoReflect().SetUnknown(
		protopack.Message{
			protopack.String("unknown string"),
		}.Marshal(),
	)
	msRecord.BufferedEvents[0].ProtoReflect().SetUnknown(
		protopack.Message{
			protopack.Bool(true),
		}.Marshal(),
	)

	dataWithUnknown, err := msRecord.Marshal()
	require.NoError(t, err)
	require.NotEqual(t, data, dataWithUnknown)

	// discard unknown fields
	err = DiscardUnknownProto(msRecord)
	require.NoError(t, err)

	dataWithoutUnknown, err := msRecord.Marshal()
	require.NoError(t, err)
	require.Equal(t, data, dataWithoutUnknown)
}

func generateExecutionInfo() (a, b *persistencespb.WorkflowExecutionInfo) {
	a = &persistencespb.WorkflowExecutionInfo{
		NamespaceId:                             "deadbeef-0123-4567-890a-bcdef0123456",
		WorkflowId:                              "wId",
		TaskQueue:                               "testTaskQueue",
		WorkflowTypeName:                        "wType",
		WorkflowRunTimeout:                      timestamp.DurationPtr(time.Second * 200),
		DefaultWorkflowTaskTimeout:              timestamp.DurationPtr(time.Second * 100),
		LastCompletedWorkflowTaskStartedEventId: 99,
		WorkflowTaskVersion:                     1234,
		WorkflowTaskScheduledEventId:            101,
		WorkflowTaskStartedEventId:              102,
		WorkflowTaskTimeout:                     timestamp.DurationPtr(time.Second * 100),
		WorkflowTaskAttempt:                     1,
		WorkflowTaskType:                        enumsspb.WORKFLOW_TASK_TYPE_NORMAL,
		VersionHistories: &historyspb.VersionHistories{
			Histories: []*historyspb.VersionHistory{
				{
					BranchToken: []byte("token#1"),
					Items: []*historyspb.VersionHistoryItem{
						{EventId: 102, Version: 1234},
					},
				},
			},
		},
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1234, TransitionCount: 1024},
			{TransitionCount: 1025},
		},
		SignalRequestIdsLastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
	}

	b = &persistencespb.WorkflowExecutionInfo{
		NamespaceId:                             "deadbeef-0123-4567-890a-bcdef0123456",
		WorkflowId:                              "wId",
		TaskQueue:                               "testTaskQueue",
		WorkflowTypeName:                        "wType",
		WorkflowRunTimeout:                      timestamp.DurationPtr(time.Second * 200),
		DefaultWorkflowTaskTimeout:              timestamp.DurationPtr(time.Second*100 + time.Second),
		LastCompletedWorkflowTaskStartedEventId: 99,
		WorkflowTaskVersion:                     1234 + 1,
		WorkflowTaskScheduledEventId:            101 + 1,
		WorkflowTaskStartedEventId:              102 + 1,
		WorkflowTaskTimeout:                     timestamp.DurationPtr(time.Second * 100),
		WorkflowTaskAttempt:                     1,
		WorkflowTaskType:                        enumsspb.WORKFLOW_TASK_TYPE_SPECULATIVE,
		VersionHistories: &historyspb.VersionHistories{
			Histories: []*historyspb.VersionHistory{
				{
					BranchToken: []byte("token#1"),
					Items: []*historyspb.VersionHistoryItem{
						{EventId: 102, Version: 1234},
					},
				},
			},
		},
		TransitionHistory: []*persistencespb.VersionedTransition{
			{NamespaceFailoverVersion: 1234, TransitionCount: 1024},
			{TransitionCount: 1025},
		},
		SignalRequestIdsLastUpdateVersionedTransition: &persistencespb.VersionedTransition{TransitionCount: 1025},
	}
	return
}

func TestMergeProtoExcludingFields(t *testing.T) {
	source := &persistencespb.WorkflowExecutionInfo{
		NamespaceId: uuid.NewString(),
		WorkflowId:  uuid.NewString(),
	}

	target := &persistencespb.WorkflowExecutionInfo{
		NamespaceId: source.NamespaceId + "_target",
		WorkflowId:  source.WorkflowId + "_target",
	}

	doNotSync := func(v any) []any {
		info, ok := v.(*persistencespb.WorkflowExecutionInfo)
		if !ok || info == nil {
			return nil
		}
		return []any{
			&info.NamespaceId,
		}
	}

	err := MergeProtoExcludingFields(target, source, doNotSync)
	require.NoError(t, err)

	require.NotEqual(t, source.NamespaceId, target.NamespaceId)
	require.Equal(t, source.WorkflowId, target.WorkflowId)

	msRecord := &persistencespb.WorkflowMutableState{}
	err = MergeProtoExcludingFields(target, msRecord, doNotSync)
	require.Error(t, err)

	msRecord = &persistencespb.WorkflowMutableState{}
	err = MergeProtoExcludingFields(target, msRecord, doNotSync)
	require.Error(t, err)

	source, target = generateExecutionInfo()
	doNotSync = func(v any) []any {
		info, ok := v.(*persistencespb.WorkflowExecutionInfo)
		if !ok || info == nil {
			return nil
		}
		return []any{
			&info.WorkflowTaskVersion,
			&info.WorkflowTaskScheduledEventId,
			&info.WorkflowTaskStartedEventId,
			&info.WorkflowTaskRequestId,
			&info.WorkflowTaskTimeout,
			&info.WorkflowTaskAttempt,
			&info.WorkflowTaskStartedTime,
			&info.WorkflowTaskScheduledTime,
			&info.WorkflowTaskOriginalScheduledTime,
			&info.WorkflowTaskType,
			&info.WorkflowTaskSuggestContinueAsNew,
			&info.WorkflowTaskSuggestContinueAsNewReasons,
			&info.WorkflowTaskHistorySizeBytes,
			&info.WorkflowTaskBuildId,
			&info.WorkflowTaskBuildIdRedirectCounter,
			&info.VersionHistories,
			&info.ExecutionStats,
			&info.LastFirstEventTxnId,
			&info.ParentClock,
			&info.CloseTransferTaskId,
			&info.CloseVisibilityTaskId,
			&info.RelocatableAttributesRemoved,
			&info.WorkflowExecutionTimerTaskStatus,
			&info.SubStateMachinesByType,
			&info.StateMachineTimers,
			&info.TaskGenerationShardClockTimestamp,
			&info.UpdateInfos,
		}
	}
	err = MergeProtoExcludingFields(target, source, doNotSync)
	require.NoError(t, err)

	require.NotEqual(t, source.WorkflowTaskVersion, target.WorkflowTaskVersion)
	require.Equal(t, source.WorkflowId, target.WorkflowId)
}

// Tests that CreateHistoryStartWorkflowRequest doesn't mutate the request
// parameter when creating a history request with payloads set.
func TestCreateHistoryStartWorkflowRequestPayloads(t *testing.T) {
	failurePayload := &failurepb.Failure{}
	resultPayload := payloads.EncodeString("result")
	startRequest := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:            uuid.NewString(),
		WorkflowId:           uuid.NewString(),
		ContinuedFailure:     failurePayload,
		LastCompletionResult: resultPayload,
	}
	startRequestClone := CloneProto(startRequest)

	histRequest := CreateHistoryStartWorkflowRequest(startRequest.Namespace, startRequest, nil, nil, time.Now())

	// ensure we aren't copying the payloads into the history request twice
	require.Equal(t, failurePayload, histRequest.ContinuedFailure)
	require.Equal(t, resultPayload, histRequest.LastCompletionResult)
	require.Nil(t, histRequest.StartRequest.ContinuedFailure)
	require.Nil(t, histRequest.StartRequest.LastCompletionResult)

	// ensure the original request object is unmodified
	require.Equal(t, startRequestClone, startRequest)
}

func TestGrantEagerDispatchWithoutClient(t *testing.T) {
	require.False(t, GrantEagerDispatch(
		context.Background(),
		nil,
		"namespace-id",
		"task-queue",
		enumspb.TASK_QUEUE_TYPE_ACTIVITY,
		nil,
		nil,
	))
}

func TestCreateHistoryStartWorkflowRequestTimeSkippingStatePropagation(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name             string
		state            *commonpb.TimeSkippingStatePropagation
		skipped          time.Duration
		executionTimeout *durationpb.Duration
		runTimeout       *durationpb.Duration
		cronSchedule     string
		wantCronBackoff  time.Duration
	}{
		{name: "NoPropagation", executionTimeout: durationpb.New(time.Hour)},
		{name: "EmptyPropagation", state: &commonpb.TimeSkippingStatePropagation{}, executionTimeout: durationpb.New(time.Hour)},
		{name: "ZeroOffset", state: &commonpb.TimeSkippingStatePropagation{InitialSkippedDuration: durationpb.New(0)}, executionTimeout: durationpb.New(time.Hour)},
		{name: "InheritedSkippedDuration", state: &commonpb.TimeSkippingStatePropagation{InitialSkippedDuration: durationpb.New(2 * time.Hour)}, skipped: 2 * time.Hour, executionTimeout: durationpb.New(time.Hour)},
		{name: "CronNoPropagation", cronSchedule: "0 13 * * *", wantCronBackoff: time.Hour, executionTimeout: durationpb.New(time.Hour)},
		{name: "CronInheritedSkippedDuration", state: &commonpb.TimeSkippingStatePropagation{InitialSkippedDuration: durationpb.New(2 * time.Hour)}, skipped: 2 * time.Hour, cronSchedule: "0 13 * * *", wantCronBackoff: 23 * time.Hour, executionTimeout: durationpb.New(time.Hour)},
		{name: "NoExecutionTimeout"},
		{name: "ZeroExecutionTimeout", executionTimeout: durationpb.New(0)},
		{name: "InheritedOffsetWithoutExecutionTimeout", state: &commonpb.TimeSkippingStatePropagation{InitialSkippedDuration: durationpb.New(2 * time.Hour)}, skipped: 2 * time.Hour},
		{name: "InheritedOffsetWithZeroExecutionTimeout", state: &commonpb.TimeSkippingStatePropagation{InitialSkippedDuration: durationpb.New(2 * time.Hour)}, skipped: 2 * time.Hour, executionTimeout: durationpb.New(0)},
		{name: "RunTimeoutOnly", runTimeout: durationpb.New(time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			startRequest := &workflowservice.StartWorkflowExecutionRequest{
				Namespace: uuid.NewString(), WorkflowId: uuid.NewString(),
				WorkflowExecutionTimeout:     tc.executionTimeout,
				WorkflowRunTimeout:           tc.runTimeout,
				CronSchedule:                 tc.cronSchedule,
				TimeSkippingStatePropagation: tc.state,
			}
			historyRequest := CreateHistoryStartWorkflowRequest(startRequest.Namespace, startRequest, nil, nil, now)
			require.Equal(t, tc.state, historyRequest.GetTimeSkippingStatePropagation())
			if tc.executionTimeout.AsDuration() > 0 {
				require.Equal(t, now.Add(tc.skipped).Add(tc.executionTimeout.AsDuration()), historyRequest.GetWorkflowExecutionExpirationTime().AsTime())
			} else {
				require.Nil(t, historyRequest.GetWorkflowExecutionExpirationTime())
			}
			require.Equal(t, tc.runTimeout, historyRequest.GetStartRequest().GetWorkflowRunTimeout())
			require.Equal(t, tc.wantCronBackoff, historyRequest.GetFirstWorkflowTaskBackoff().AsDuration())
		})
	}
}

// statusOnlyError implements the older Status() convention that GetRPCStatus
// checks for with a direct type assertion, rather than the canonical
// GRPCStatus() that status.FromError looks for through errors.As.
type statusOnlyError struct{ st *status.Status }

func (e *statusOnlyError) Error() string          { return e.st.Message() }
func (e *statusOnlyError) Status() *status.Status { return e.st }

// GetRPCStatus handles two status conventions, and handles them differently.
// The canonical GRPCStatus() is found by status.FromError through errors.As,
// so it is found on a wrapped error too. The older Status() is matched with a
// direct type assertion, so it is found only on a bare error: wrapped, it is
// not recognized as a gRPC error at all.
//
// IsRetryableRPCError inherits both behaviours, and an unrecognized error is
// not retryable. Nexus operation retryability is decided from it
// (chasm/lib/nexusoperation, hsm/nexusoperations), which is why both callers
// unwrap before they call. The cases below cover each convention bare and
// wrapped, so a change to either path shows up here.
func TestGetRPCStatusWrapping(t *testing.T) {
	unavailable := status.New(codes.Unavailable, "down")

	for _, tc := range []struct {
		name     string
		err      error
		wantOK   bool
		wantCode codes.Code
	}{
		{
			name:     "bare status error",
			err:      unavailable.Err(),
			wantOK:   true,
			wantCode: codes.Unavailable,
		},
		{
			// status.FromError finds a GRPCStatus() method through errors.As.
			name:     "wrapped status error is unwrapped",
			err:      fmt.Errorf("calling handler: %w", unavailable.Err()),
			wantOK:   true,
			wantCode: codes.Unavailable,
		},
		{
			name:     "bare Status() error",
			err:      &statusOnlyError{st: unavailable},
			wantOK:   true,
			wantCode: codes.Unavailable,
		},
		{
			// The Status() convention is matched by a direct type assertion,
			// so wrapping hides it, and status.FromError does not look for it.
			name:   "wrapped Status() error is not unwrapped",
			err:    fmt.Errorf("calling handler: %w", &statusOnlyError{st: unavailable}),
			wantOK: false,
		},
		{
			name:   "not a gRPC error",
			err:    errors.New("plain"),
			wantOK: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, ok := GetRPCStatus(tc.err)
			require.Equal(t, tc.wantOK, ok)
			if tc.wantOK {
				require.Equal(t, tc.wantCode, st.Code())
			}
		})
	}
}

func TestIsRetryableRPCErrorWrapping(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"bare retryable status", status.Error(codes.Unavailable, "down"), true},
		{"wrapped retryable status", fmt.Errorf("calling handler: %w", status.Error(codes.Unavailable, "down")), true},
		{"bare non-retryable status", status.Error(codes.InvalidArgument, "bad"), false},
		{"wrapped non-retryable status", fmt.Errorf("calling handler: %w", status.Error(codes.InvalidArgument, "bad")), false},
		{"bare Status() error", &statusOnlyError{st: status.New(codes.Unavailable, "down")}, true},
		// Hidden by the wrapper, so it is not a gRPC error as far as this is
		// concerned, and an unrecognized error is not retryable.
		{"wrapped Status() error", fmt.Errorf("calling handler: %w", &statusOnlyError{st: status.New(codes.Unavailable, "down")}), false},
		{"not a gRPC error", errors.New("plain"), false},
		// status.FromError(nil) reports ok with a nil status, whose Code() is
		// OK. Worth pinning: it reads like it could panic.
		{"nil", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, IsRetryableRPCError(tc.err))
		})
	}
}

func TestCheckEventBlobSizeLimit(t *testing.T) {
	check := func(size, warnLimit, errorLimit int) error {
		return CheckEventBlobSizeLimit(
			size, warnLimit, errorLimit,
			"namespace", "workflow-id", "run-id",
			metrics.NoopMetricsHandler, log.NewNoopLogger(), "test-operation",
		)
	}

	testCases := []struct {
		name       string
		size       int
		warnLimit  int
		errorLimit int
		expectErr  bool
	}{
		{name: "below both limits", size: 10, warnLimit: 100, errorLimit: 200},
		{name: "at warn limit", size: 100, warnLimit: 100, errorLimit: 200},
		{name: "above warn limit, below error limit", size: 150, warnLimit: 100, errorLimit: 200},
		{name: "at error limit", size: 200, warnLimit: 100, errorLimit: 200},
		{name: "above error limit", size: 201, warnLimit: 100, errorLimit: 200, expectErr: true},
		// The error limit must be enforced independently of the warn limit, even when an
		// operator configures an error limit that is lower than the (default) warn limit.
		{name: "error limit below warn limit, size below error limit", size: 40, warnLimit: 100, errorLimit: 50},
		{name: "error limit below warn limit, size above error limit but below warn limit", size: 60, warnLimit: 100, errorLimit: 50, expectErr: true},
		{name: "error limit below warn limit, size above both", size: 150, warnLimit: 100, errorLimit: 50, expectErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := check(tc.size, tc.warnLimit, tc.errorLimit)
			if tc.expectErr {
				require.ErrorIs(t, err, ErrBlobSizeExceedsLimit)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
