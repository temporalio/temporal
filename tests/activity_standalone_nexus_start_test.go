package tests

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apiactivitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/chasm/lib/nexusoperation"
	chasmtests "go.temporal.io/server/chasm/lib/tests"
	testspb "go.temporal.io/server/chasm/lib/tests/gen/testspb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/payloads"
	sdkconverter "go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

// standaloneActivityNexusStartSuite covers starting standalone activities through the internal
// ActivityService.StartActivityExecution operation on the __temporal_system Nexus endpoint. A NexusCaller test
// component stands in for the server component (e.g. the scheduler) that owns the start Operation.
type standaloneActivityNexusStartSuite struct {
	parallelsuite.Suite[*standaloneActivityNexusStartSuite]
}

func TestStandaloneActivityNexusStartSuite(t *testing.T) {
	parallelsuite.Run(t, &standaloneActivityNexusStartSuite{})
}

// activityNexusEnv is a test env with a NexusCaller started in its namespace.
type activityNexusEnv struct {
	*testcore.TestEnv
	t        *testing.T
	chasmCtx context.Context
	callerID string
}

func newActivityNexusEnv(t *testing.T, suiteCtx context.Context, internalOperationsEnabled bool) *activityNexusEnv {
	t.Helper()
	env := testcore.NewEnv(t)
	nsValue := func(value any) []dynamicconfig.ConstrainedValue {
		return []dynamicconfig.ConstrainedValue{
			{Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: value},
		}
	}
	cluster := env.GetTestCluster()
	cluster.OverrideDynamicConfig(t, dynamicconfig.EnableChasm, nsValue(true))
	cluster.OverrideDynamicConfig(t, activity.Enabled, nsValue(true))
	cluster.OverrideDynamicConfig(t, activity.EnableInternalNexusOperations, nsValue(internalOperationsEnabled))

	chasmCtx, err := cluster.Host().ChasmContext(suiteCtx)
	require.NoError(t, err)

	e := &activityNexusEnv{TestEnv: env, t: t, chasmCtx: chasmCtx, callerID: env.Tv().Any().String()}
	_, err = chasmtests.StartNexusCallerHandler(chasmCtx, chasmtests.StartNexusCallerRequest{
		NamespaceID: env.NamespaceID(),
		CallerID:    e.callerID,
	})
	require.NoError(t, err)
	return e
}

// newStartRequest returns a start operation input for a standalone activity on the env's task queue.
func (e *activityNexusEnv) newStartRequest(activityID string) *activitypb.StartActivityRequest {
	return &activitypb.StartActivityRequest{
		ActivityId:   activityID,
		ActivityType: e.Tv().ActivityType(),
		Options: &apiactivitypb.ActivityOptions{
			TaskQueue:           &taskqueuepb.TaskQueue{Name: e.Tv().TaskQueue().GetName()},
			StartToCloseTimeout: durationpb.New(time.Minute),
		},
		Input: payloads.EncodeString("input"),
	}
}

// scheduleOperation schedules an internal ActivityService operation, owned by the env's NexusCaller under key.
func (e *activityNexusEnv) scheduleOperation(key, operation, requestID string, input any, timeout time.Duration) {
	e.t.Helper()
	encoded, err := sdkconverter.PreferProtoDataConverter.ToPayloads(input)
	require.NoError(e.t, err)
	_, err = chasmtests.ScheduleNexusCallerOperationHandler(e.chasmCtx, chasmtests.ScheduleNexusCallerOperationRequest{
		NamespaceID:            e.NamespaceID(),
		CallerID:               e.callerID,
		Key:                    key,
		Service:                activity.InternalNexusService.ServiceName,
		Operation:              operation,
		RequestID:              requestID,
		Input:                  encoded.GetPayloads()[0],
		ScheduleToCloseTimeout: timeout,
	})
	require.NoError(e.t, err)
}

// scheduleStart schedules a StartActivityExecution operation under key.
func (e *activityNexusEnv) scheduleStart(key, requestID string, req *activitypb.StartActivityRequest) {
	e.t.Helper()
	e.scheduleOperation(key, activity.InternalNexusService.StartActivityExecution.Name(), requestID, req, 0)
}

// awaitOperationStatus waits until the caller records the given status for the Operation under key, and returns its
// record.
func (e *activityNexusEnv) awaitOperationStatus(
	key string,
	status testspb.TestNexusCallerOperationStatus,
) *testspb.TestNexusCallerOperation {
	e.t.Helper()
	var record *testspb.TestNexusCallerOperation
	await.Require(e.chasmCtx, e.t, func(t *await.T) {
		state, err := chasmtests.DescribeNexusCallerHandler(e.chasmCtx, chasmtests.DescribeNexusCallerRequest{
			NamespaceID: e.NamespaceID(),
			CallerID:    e.callerID,
		})
		require.NoError(t, err)
		record = state.GetOperations()[key]
		require.Equal(t, status, record.GetStatus())
	}, await.Timeout(30*time.Second), await.Messagef("waiting for operation %q to be %v", key, status))
	return record
}

// activityLinkRunID returns the run ID of the activity link among links.
func activityLinkRunID(t *testing.T, links []*commonpb.Link) string {
	t.Helper()
	for _, link := range links {
		if a := link.GetActivity(); a != nil {
			return a.GetRunId()
		}
	}
	require.FailNow(t, "no activity link", "links: %v", links)
	return ""
}

func (e *activityNexusEnv) describeActivity(activityID, runID string) *workflowservice.DescribeActivityExecutionResponse {
	e.t.Helper()
	resp, err := e.FrontendClient().DescribeActivityExecution(e.chasmCtx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace:  e.Namespace().String(),
		ActivityId: activityID,
		RunId:      runID,
	})
	require.NoError(e.t, err)
	return resp
}

// pollActivityTask polls the env's task queue for an activity task.
func (e *activityNexusEnv) pollActivityTask() *workflowservice.PollActivityTaskQueueResponse {
	e.t.Helper()
	resp, err := e.FrontendClient().PollActivityTaskQueue(e.chasmCtx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: e.Namespace().String(),
		TaskQueue: &taskqueuepb.TaskQueue{Name: e.Tv().TaskQueue().GetName(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Identity:  e.Tv().WorkerIdentity(),
	})
	require.NoError(e.t, err)
	require.NotEmpty(e.t, resp.GetTaskToken())
	return resp
}

func (s *standaloneActivityNexusStartSuite) TestStartAndComplete() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	env.scheduleStart("start", env.Tv().RequestID(), env.newStartRequest(activityID))
	started := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED)
	s.NotEmpty(started.GetOperationToken())
	runID := activityLinkRunID(s.T(), started.GetLinks())

	desc := env.describeActivity(activityID, runID)
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_RUNNING, desc.GetInfo().GetStatus())

	task := env.pollActivityTask()
	s.Equal(activityID, task.GetActivityId())
	_, err := env.FrontendClient().RespondActivityTaskCompleted(env.chasmCtx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Result:    payloads.EncodeString("result"),
		Identity:  env.Tv().WorkerIdentity(),
	})
	s.NoError(err)

	completed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)
	var result string
	s.NoError(payloads.Decode(&commonpb.Payloads{Payloads: []*commonpb.Payload{completed.GetResult()}}, &result))
	s.Equal("result", result)
}

func (s *standaloneActivityNexusStartSuite) TestActivityFailure() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	req := env.newStartRequest(activityID)
	req.Options.RetryPolicy = &commonpb.RetryPolicy{MaximumAttempts: 1}
	env.scheduleStart("start", env.Tv().RequestID(), req)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED)

	task := env.pollActivityTask()
	_, err := env.FrontendClient().RespondActivityTaskFailed(env.chasmCtx, &workflowservice.RespondActivityTaskFailedRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Failure: &failurepb.Failure{
			Message: "activity failed",
			FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{NonRetryable: true},
			},
		},
		Identity: env.Tv().WorkerIdentity(),
	})
	s.NoError(err)

	failed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetFailure()), "activity failed")
}

func (s *standaloneActivityNexusStartSuite) TestActivityTimeout() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	// No worker polls, so the activity times out waiting to start.
	req := env.newStartRequest(activityID)
	req.Options.ScheduleToStartTimeout = durationpb.New(2 * time.Second)
	env.scheduleStart("start", env.Tv().RequestID(), req)

	failed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Equal(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START, findTimeoutType(failed.GetFailure()))
}

// TestActivityIDInUse covers a start whose activity ID is already used by a running activity started by a different
// request: the conflict policy defaults to FAIL, so the start operation fails without starting another run.
func (s *standaloneActivityNexusStartSuite) TestActivityIDInUse() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	existing, err := env.FrontendClient().StartActivityExecution(env.chasmCtx, &workflowservice.StartActivityExecutionRequest{
		Namespace:           env.Namespace().String(),
		ActivityId:          activityID,
		ActivityType:        env.Tv().ActivityType(),
		TaskQueue:           &taskqueuepb.TaskQueue{Name: env.Tv().TaskQueue().GetName()},
		StartToCloseTimeout: durationpb.New(time.Minute),
		RequestId:           "frontend-request",
	})
	s.NoError(err)

	env.scheduleStart("start", env.Tv().RequestID(), env.newStartRequest(activityID))
	failed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetFailure()), "already started")

	// The existing run is untouched.
	desc := env.describeActivity(activityID, "")
	s.Equal(existing.GetRunId(), desc.GetInfo().GetRunId())
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_RUNNING, desc.GetInfo().GetStatus())
}

// TestDisabled covers a namespace where the internal operations are disabled: the start fails and no activity is
// created.
func (s *standaloneActivityNexusStartSuite) TestDisabled() {
	env := newActivityNexusEnv(s.T(), s.Context(), false)
	activityID := env.Tv().ActivityID()

	env.scheduleOperation("start", activity.InternalNexusService.StartActivityExecution.Name(),
		env.Tv().RequestID(), env.newStartRequest(activityID), 10*time.Second)
	record := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(record.GetFailure()), "disabled")

	_, err := env.FrontendClient().DescribeActivityExecution(env.chasmCtx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace:  env.Namespace().String(),
		ActivityId: activityID,
	})
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
}

// TestZeroTokenLimitCheckedBeforeStart covers a caller whose token limit is configured as zero, so it accepts no
// token: the start is rejected before the activity is created.
func (s *standaloneActivityNexusStartSuite) TestZeroTokenLimitCheckedBeforeStart() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	env.GetTestCluster().OverrideDynamicConfig(s.T(), nexusoperation.MaxOperationTokenLength, []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: 0},
	})
	activityID := env.Tv().ActivityID()

	env.scheduleStart("start", env.Tv().RequestID(), env.newStartRequest(activityID))
	failed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetFailure()), "operation token would exceed the caller's limit")

	_, err := env.FrontendClient().DescribeActivityExecution(env.chasmCtx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace:  env.Namespace().String(),
		ActivityId: activityID,
	})
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
}

// failureMessages returns the messages of f and its causes, joined, for asserting on wrapped failures.
func failureMessages(f *failurepb.Failure) string {
	var msgs string
	for ; f != nil; f = f.GetCause() {
		msgs += f.GetMessage() + "\n"
	}
	return msgs
}

// findTimeoutType returns the timeout type of the first timeout failure in f's cause chain.
func findTimeoutType(f *failurepb.Failure) enumspb.TimeoutType {
	for ; f != nil; f = f.GetCause() {
		if info := f.GetTimeoutFailureInfo(); info != nil {
			return info.GetTimeoutType()
		}
	}
	return enumspb.TIMEOUT_TYPE_UNSPECIFIED
}

// TestUseExistingRejected covers a second start, with a different request ID and USE_EXISTING, for a running
// activity: it would return the existing run without attaching its callback, so the start is rejected and the
// existing run is untouched.
func (s *standaloneActivityNexusStartSuite) TestUseExistingRejected() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	env.scheduleStart("first", "first-request", env.newStartRequest(activityID))
	runID := activityLinkRunID(s.T(),
		env.awaitOperationStatus("first", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED).GetLinks())

	req := env.newStartRequest(activityID)
	req.IdConflictPolicy = enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING
	env.scheduleStart("second", "second-request", req)
	failed := env.awaitOperationStatus("second", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetFailure()), "IdConflictPolicy USE_EXISTING is not supported")

	desc := env.describeActivity(activityID, "")
	s.Equal(runID, desc.GetInfo().GetRunId())
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_RUNNING, desc.GetInfo().GetStatus())
}

// TestTokenLimitCheckedBeforeStart covers an activity ID whose operation token would exceed the caller's token limit:
// the start is rejected before the activity is created, rather than failing after it started.
func (s *standaloneActivityNexusStartSuite) TestTokenLimitCheckedBeforeStart() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	env.GetTestCluster().OverrideDynamicConfig(s.T(), nexusoperation.MaxOperationTokenLength, []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: 256},
	})
	// A valid activity ID whose token is over 300 bytes. It's short enough for every test persistence store to create
	// the activity, so without the check the start would create it before the caller rejects the token.
	activityID := strings.Repeat("a", 200)

	env.scheduleStart("start", env.Tv().RequestID(), env.newStartRequest(activityID))
	failed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetFailure()), "operation token would exceed the caller's limit")

	_, err := env.FrontendClient().DescribeActivityExecution(env.chasmCtx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace:  env.Namespace().String(),
		ActivityId: activityID,
	})
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
}

// TestTransportData covers the data the handler takes from the Nexus request and the server rather than the input:
// the worker receives the activity header from the input, and the serialization context of the start operation, so it
// encodes the result for the caller.
func (s *standaloneActivityNexusStartSuite) TestTransportData() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	req := env.newStartRequest(activityID)
	req.Header = &commonpb.Header{Fields: map[string]*commonpb.Payload{
		"trace": payloads.EncodeString("trace-context").GetPayloads()[0],
	}}
	env.scheduleStart("start", env.Tv().RequestID(), req)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED)

	task := env.pollActivityTask()
	s.ProtoEqual(req.GetHeader(), task.GetHeader())
	s.ProtoEqual(&nexuspb.PropagatedSerializationContext{
		Endpoint:  commonnexus.SystemEndpoint,
		Service:   activity.InternalNexusService.ServiceName,
		Operation: activity.InternalNexusService.StartActivityExecution.Name(),
	}, task.GetPropagatedNexusSerializationContext())
}

// TestSchedulerExtensionFromOtherCaller covers scheduler metadata from a caller that isn't the schedule it names: the
// start is rejected and no activity is created.
func (s *standaloneActivityNexusStartSuite) TestSchedulerExtensionFromOtherCaller() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	req := env.newStartRequest(activityID)
	req.SchedulerExtension = &activitypb.SchedulerExtension{ScheduleId: env.callerID}
	env.scheduleStart("start", env.Tv().RequestID(), req)
	failed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetFailure()), "SchedulerExtension can only be set by the schedule it names")

	_, err := env.FrontendClient().DescribeActivityExecution(env.chasmCtx, &workflowservice.DescribeActivityExecutionRequest{
		Namespace:  env.Namespace().String(),
		ActivityId: activityID,
	})
	var notFound *serviceerror.NotFound
	s.ErrorAs(err, &notFound)
}
