package tests

import (
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm/lib/activity"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	testspb "go.temporal.io/server/chasm/lib/tests/gen/testspb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/parallelsuite"
)

// standaloneActivityNexusTerminateSuite covers terminating standalone activities through the internal
// ActivityService.TerminateActivityExecution operation on the __temporal_system Nexus endpoint.
type standaloneActivityNexusTerminateSuite struct {
	parallelsuite.Suite[*standaloneActivityNexusTerminateSuite]
}

func TestStandaloneActivityNexusTerminateSuite(t *testing.T) {
	parallelsuite.Run(t, &standaloneActivityNexusTerminateSuite{})
}

// scheduleTerminate schedules a TerminateActivityExecution operation under key, targeting the given run.
func (e *activityNexusEnv) scheduleTerminate(key, requestID, activityID, runID string) {
	e.t.Helper()
	e.scheduleOperation(key, activity.InternalNexusService.TerminateActivityExecution.Name(), requestID,
		&activitypb.TerminateActivityRequest{
			ActivityId: activityID,
			RunId:      runID,
			Reason:     "terminated by test",
		}, 0)
}

// startActivity starts an activity through a start Operation under key, and returns its run ID.
func (e *activityNexusEnv) startActivity(key, requestID, activityID string) string {
	e.t.Helper()
	e.scheduleStart(key, requestID, e.newStartRequest(activityID))
	started := e.awaitOperationStatus(key, testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED)
	return activityLinkRunID(e.t, started.GetLinks())
}

// TestTerminateRunning covers terminating a running activity: the terminate operation completes synchronously, and the
// caller learns that the activity closed from the start operation, which fails with the termination.
func (s *standaloneActivityNexusTerminateSuite) TestTerminateRunning() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	runID := env.startActivity("start", "start-request", activityID)

	env.scheduleTerminate("terminate", "terminate-request", activityID, runID)
	env.awaitOperationStatus("terminate", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)

	failed := env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetFailure()), "terminated by test")
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED, env.describeActivity(activityID, runID).GetInfo().GetStatus())
}

// TestTerminateIsIdempotent covers retries: a terminate with the same request ID as an accepted one succeeds again.
func (s *standaloneActivityNexusTerminateSuite) TestTerminateIsIdempotent() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	runID := env.startActivity("start", "start-request", activityID)

	env.scheduleTerminate("terminate", "terminate-request", activityID, runID)
	env.awaitOperationStatus("terminate", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)

	env.scheduleTerminate("terminate-retry", "terminate-request", activityID, runID)
	env.awaitOperationStatus("terminate-retry", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)
}

// TestTerminateClosed covers terminating an activity that already completed: the terminate operation fails, and the
// start operation keeps the activity's outcome.
func (s *standaloneActivityNexusTerminateSuite) TestTerminateClosed() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	runID := env.startActivity("start", "start-request", activityID)

	task := env.pollActivityTask()
	_, err := env.FrontendClient().RespondActivityTaskCompleted(env.chasmCtx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Result:    payloads.EncodeString("result"),
		Identity:  env.Tv().WorkerIdentity(),
	})
	s.NoError(err)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)

	env.scheduleTerminate("terminate", "terminate-request", activityID, runID)
	env.awaitOperationStatus("terminate", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)

	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED, env.describeActivity(activityID, runID).GetInfo().GetStatus())
}

// TestTerminateAfterDisabled covers terminating an activity after the internal operations were disabled for the
// namespace: the setting gates only new starts, so the caller can still clean up what it started.
func (s *standaloneActivityNexusTerminateSuite) TestTerminateAfterDisabled() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	runID := env.startActivity("start", "start-request", activityID)

	env.GetTestCluster().OverrideDynamicConfig(s.T(), activity.EnableInternalNexusOperations, []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false},
	})

	env.scheduleTerminate("terminate", "terminate-request", activityID, runID)
	env.awaitOperationStatus("terminate", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_TERMINATED, env.describeActivity(activityID, runID).GetInfo().GetStatus())
}

// TestTerminateTargetsRun covers a delayed terminate for an old run: it does not affect a newer run that reuses the
// activity ID.
func (s *standaloneActivityNexusTerminateSuite) TestTerminateTargetsRun() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	oldRunID := env.startActivity("start-old", "start-old-request", activityID)
	env.scheduleTerminate("terminate-old", "terminate-old-request", activityID, oldRunID)
	env.awaitOperationStatus("terminate-old", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)
	env.awaitOperationStatus("start-old", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)

	newRunID := env.startActivity("start-new", "start-new-request", activityID)
	s.NotEqual(oldRunID, newRunID)

	env.scheduleTerminate("terminate-delayed", "terminate-delayed-request", activityID, oldRunID)
	env.awaitOperationStatus("terminate-delayed", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_FAILED)
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_RUNNING, env.describeActivity(activityID, newRunID).GetInfo().GetStatus())
}
