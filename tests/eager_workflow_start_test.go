package tests

import (
	"cmp"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/common/testing/testvars"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type EagerWorkflowTestSuite struct {
	parallelsuite.Suite[*EagerWorkflowTestSuite]
}

func TestEagerWorkflowTestSuite(t *testing.T) {
	parallelsuite.Run(t, &EagerWorkflowTestSuite{})
}

func (s *EagerWorkflowTestSuite) defaultWorkflowID() string {
	return fmt.Sprintf("functional-%v", s.T().Name())
}

func (s *EagerWorkflowTestSuite) defaultTaskQueue() *taskqueuepb.TaskQueue {
	name := fmt.Sprintf("functional-queue-%v", s.T().Name())
	return &taskqueuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

func (s *EagerWorkflowTestSuite) startEagerWorkflow(env *testcore.TestEnv, baseOptions *workflowservice.StartWorkflowExecutionRequest) *workflowservice.StartWorkflowExecutionResponse {
	options := proto.Clone(baseOptions).(*workflowservice.StartWorkflowExecutionRequest) //nolint:revive
	options.RequestEagerExecution = true

	options.Namespace = cmp.Or(options.GetNamespace(), env.Namespace().String())
	options.Identity = cmp.Or(options.Identity, "test")
	options.WorkflowId = cmp.Or(options.WorkflowId, s.defaultWorkflowID())
	options.WorkflowType = cmp.Or(options.WorkflowType, &commonpb.WorkflowType{Name: "Workflow"})
	options.TaskQueue = cmp.Or(options.TaskQueue, s.defaultTaskQueue())
	options.RequestId = cmp.Or(options.RequestId, uuid.NewString())

	response, err := env.FrontendClient().StartWorkflowExecution(s.Context(), options)
	s.NoError(err)

	return response
}

func (s *EagerWorkflowTestSuite) respondWorkflowTaskCompleted(env *testcore.TestEnv, task *workflowservice.PollWorkflowTaskQueueResponse, result any) {
	dataConverter := converter.GetDefaultDataConverter()
	payloads, err := dataConverter.ToPayloads(result)
	s.NoError(err)
	completion := workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace().String(),
		Identity:  "test",
		TaskToken: task.TaskToken,
		Commands: []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
				Result: payloads,
			},
		}}},
	}
	_, err = env.FrontendClient().RespondWorkflowTaskCompleted(s.Context(), &completion)
	s.NoError(err)
}

func (s *EagerWorkflowTestSuite) failWorkflow(env *testcore.TestEnv, task *workflowservice.PollWorkflowTaskQueueResponse, msg string) {
	completion := workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace().String(),
		Identity:  "test",
		TaskToken: task.TaskToken,
		Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_FailWorkflowExecutionCommandAttributes{
				FailWorkflowExecutionCommandAttributes: &commandpb.FailWorkflowExecutionCommandAttributes{
					Failure: &failurepb.Failure{
						Message: msg,
					},
				},
			},
		}},
	}
	_, err := env.FrontendClient().RespondWorkflowTaskCompleted(s.Context(), &completion)
	s.NoError(err)
}

func (s *EagerWorkflowTestSuite) pollWorkflowTaskQueue(env *testcore.TestEnv) *workflowservice.PollWorkflowTaskQueueResponse {
	task, err := env.FrontendClient().PollWorkflowTaskQueue(s.Context(), &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: env.Namespace().String(),
		TaskQueue: s.defaultTaskQueue(),
		Identity:  "test",
	})
	s.NotNil(task, "PollWorkflowTaskQueue response was empty")
	s.NoError(err)
	return task
}

func (s *EagerWorkflowTestSuite) getWorkflowStringResult(env *testcore.TestEnv, workflowID, runID string) string {
	c, err := client.Dial(client.Options{HostPort: env.FrontendGRPCAddress(), Namespace: env.Namespace().String()})
	s.NoError(err)
	run := c.GetWorkflow(s.Context(), workflowID, runID)
	var result string
	err = run.Get(s.Context(), &result)
	s.NoError(err)
	return result
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_StartNew() {
	env := testcore.NewEnv(s.T())
	// Add a search attribute to verify that per namespace search attribute mapping is properly applied in the
	// response.
	response := s.startEagerWorkflow(env, &workflowservice.StartWorkflowExecutionRequest{
		SearchAttributes: &commonpb.SearchAttributes{
			IndexedFields: map[string]*commonpb.Payload{
				"CustomKeywordField": {
					Metadata: map[string][]byte{"encoding": []byte("json/plain")},
					Data:     []byte(`"value"`),
				},
			},
		},
	})
	task := response.GetEagerWorkflowTask()
	s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")
	startedEventAttrs := task.History.Events[0].GetWorkflowExecutionStartedEventAttributes()
	s.True(startedEventAttrs.GetEagerExecutionAccepted(), "Eager execution should be accepted")
	kwData := startedEventAttrs.SearchAttributes.IndexedFields["CustomKeywordField"].Data
	s.Equal(`"value"`, string(kwData))
	s.respondWorkflowTaskCompleted(env, task, "ok")
	// Verify workflow completes and client can get the result
	result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
	s.Equal("ok", result)
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_RetryTaskAfterTimeout() {
	env := testcore.NewEnv(s.T())
	response := s.startEagerWorkflow(env, &workflowservice.StartWorkflowExecutionRequest{
		// Should give enough grace time even in slow CI
		WorkflowTaskTimeout: durationpb.New(2 * time.Second),
	})
	task := response.GetEagerWorkflowTask()
	s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")
	// Let it timeout so it can be polled via standard matching based dispatch
	task = s.pollWorkflowTaskQueue(env)
	s.respondWorkflowTaskCompleted(env, task, "ok")
	// Verify workflow completes and client can get the result
	result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
	s.Equal("ok", result)
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_RetryStartAfterTimeout() {
	env := testcore.NewEnv(s.T())
	request := &workflowservice.StartWorkflowExecutionRequest{
		// Should give enough grace time even in slow CI
		WorkflowTaskTimeout: durationpb.New(2 * time.Second),
		RequestId:           uuid.NewString(),
	}
	response := s.startEagerWorkflow(env, request)
	task := response.GetEagerWorkflowTask()
	s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")

	// Let it timeout
	time.Sleep(request.WorkflowTaskTimeout.AsDuration()) //nolint:forbidigo
	response = s.startEagerWorkflow(env, request)
	task = response.GetEagerWorkflowTask()
	s.Nil(task, "StartWorkflowExecution response contained a workflow task")

	task = s.pollWorkflowTaskQueue(env)
	s.respondWorkflowTaskCompleted(env, task, "ok")
	// Verify workflow completes and client can get the result
	result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
	s.Equal("ok", result)
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_RetryStartImmediately() {
	for _, crossRunDedup := range []bool{false, true} {
		s.Run(fmt.Sprintf("EnableCrossRunRequestIDDedup=%v", crossRunDedup), func(s *EagerWorkflowTestSuite) {
			env := testcore.NewEnv(s.T(), testcore.WithDynamicConfig(dynamicconfig.EnableCrossRunRequestIDDedup, crossRunDedup))
			request := &workflowservice.StartWorkflowExecutionRequest{RequestId: uuid.NewString()}
			response := s.startEagerWorkflow(env, request)
			task := response.GetEagerWorkflowTask()
			s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")
			firstRunID := response.RunId
			response = s.startEagerWorkflow(env, request)
			task = response.GetEagerWorkflowTask()
			s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")
			s.Equal(firstRunID, response.RunId)

			s.respondWorkflowTaskCompleted(env, task, "ok")
			// Verify workflow completes and client can get the result
			result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
			s.Equal("ok", result)
		})
	}
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_TerminateDuplicate() {
	// reset reuse minimal interval to allow workflow termination
	env := testcore.NewEnv(s.T(), testcore.WithDynamicConfig(dynamicconfig.WorkflowIdReuseMinimalInterval, 0))

	request := &workflowservice.StartWorkflowExecutionRequest{
		WorkflowIdReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,
	}
	s.startEagerWorkflow(env, request)
	response := s.startEagerWorkflow(env, request)
	task := response.GetEagerWorkflowTask()
	s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")

	s.respondWorkflowTaskCompleted(env, task, "ok")
	// Verify workflow completes and client can get the result
	result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
	s.Equal("ok", result)
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_WorkflowRetry() {
	env := testcore.NewEnv(s.T())
	// Add a search attribute to verify that per namespace search attribute mapping is properly applied in the
	// response.
	response := s.startEagerWorkflow(env, &workflowservice.StartWorkflowExecutionRequest{
		RequestId: uuid.NewString(),
		SearchAttributes: &commonpb.SearchAttributes{
			IndexedFields: map[string]*commonpb.Payload{
				"CustomKeywordField": {
					Metadata: map[string][]byte{"encoding": []byte("json/plain")},
					Data:     []byte(`"value"`),
				},
			},
		},
		RetryPolicy: &commonpb.RetryPolicy{
			MaximumAttempts: 2,
		},
	})
	task := response.GetEagerWorkflowTask()
	s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")
	startedEventAttrs := task.History.Events[0].GetWorkflowExecutionStartedEventAttributes()
	s.True(startedEventAttrs.GetEagerExecutionAccepted(), "Eager execution should be accepted")
	kwData := startedEventAttrs.SearchAttributes.IndexedFields["CustomKeywordField"].GetData()
	s.Equal(`"value"`, string(kwData))

	// fail workflow
	s.failWorkflow(env, task, "failure 1")
	// fail retry workflow
	task = s.pollWorkflowTaskQueue(env)
	s.failWorkflow(env, task, "failure 2")

	s.Await(func(s *EagerWorkflowTestSuite) {
		resp, err := env.FrontendClient().CountWorkflowExecutions(
			s.Context(),
			&workflowservice.CountWorkflowExecutionsRequest{
				Namespace: env.Namespace().String(),
				Query:     fmt.Sprintf("WorkflowId = '%s' AND ExecutionStatus = 'Failed'", s.defaultWorkflowID()),
			},
		)
		s.NoError(err)
		s.Equal(int64(2), resp.Count)
	}, testcore.AwaitESToSettle)
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_MatchingGrant() {
	env := testcore.NewEnv(s.T(), testcore.WithDynamicConfig(dynamicconfig.EnableWorkflowEagerDispatchCheck, true))
	response := s.startEagerWorkflow(env, &workflowservice.StartWorkflowExecutionRequest{})
	task := response.GetEagerWorkflowTask()
	s.NotNil(task, "StartWorkflowExecution response did not contain a workflow task")

	s.respondWorkflowTaskCompleted(env, task, "ok")
	// Verify workflow completes and client can get the result
	result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
	s.Equal("ok", result)
}

// newBacklogEnv returns an env where the eager dispatch check is on and any workflow task backlog denies a grant.
func (s *EagerWorkflowTestSuite) newBacklogEnv(opts ...testcore.TestOption) *testcore.TestEnv {
	return testcore.NewEnv(s.T(), append([]testcore.TestOption{
		testcore.WithDynamicConfig(dynamicconfig.EnableWorkflowEagerDispatchCheck, true),
		testcore.WithDynamicConfig(dynamicconfig.MatchingBacklogNegligibleAge, time.Duration(0)),
		testcore.WithDynamicConfig(dynamicconfig.TaskQueueInfoByBuildIdTTL, time.Duration(0)),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueReadPartitions, 1),
		testcore.WithDynamicConfig(dynamicconfig.MatchingNumTaskqueueWritePartitions, 1),
		// The physical queue ID includes the encoded deployment and build IDs and must fit in 272 bytes.
		testcore.WithTestVars(func(tv *testvars.TestVars) *testvars.TestVars {
			return tv.WithDeploymentSeries("eager").WithBuildID("build")
		}),
	}, opts...)...)
}

// startBackloggedWorkflow starts a workflow without eager execution, waits until its workflow task is in the
// task queue backlog, and returns its workflow ID.
func (s *EagerWorkflowTestSuite) startBackloggedWorkflow(env *testcore.TestEnv) string {
	backloggedWorkflowID := s.defaultWorkflowID() + "-backlogged"
	_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:    uuid.NewString(),
		Namespace:    env.Namespace().String(),
		WorkflowId:   backloggedWorkflowID,
		WorkflowType: &commonpb.WorkflowType{Name: "Workflow"},
		TaskQueue:    s.defaultTaskQueue(),
		Identity:     "test",
	})
	s.NoError(err)
	s.awaitBacklog(env)
	return backloggedWorkflowID
}

// awaitBacklog waits until the task queue reports a workflow task backlog.
func (s *EagerWorkflowTestSuite) awaitBacklog(env *testcore.TestEnv) {
	s.Await(func(s *EagerWorkflowTestSuite) {
		response, err := env.FrontendClient().DescribeTaskQueue(s.Context(), &workflowservice.DescribeTaskQueueRequest{
			Namespace:     env.Namespace().String(),
			TaskQueue:     s.defaultTaskQueue(),
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			ReportStats:   true,
		})
		s.NoError(err)
		s.GreaterOrEqual(response.GetStats().GetApproximateBacklogCount(), int64(1))
	})
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_FallsBackWhenBacklogExists() {
	env := s.newBacklogEnv()
	backloggedWorkflowID := s.startBackloggedWorkflow(env)

	response := s.startEagerWorkflow(env, &workflowservice.StartWorkflowExecutionRequest{})
	s.Nil(response.GetEagerWorkflowTask(), "StartWorkflowExecution response contained a workflow task")

	// Both workflow tasks are dispatched by matching, and the backlogged one is dispatched first.
	for _, workflowID := range []string{backloggedWorkflowID, s.defaultWorkflowID()} {
		task := s.pollWorkflowTaskQueue(env)
		s.Equal(workflowID, task.GetWorkflowExecution().GetWorkflowId())
		s.False(task.GetHistory().GetEvents()[0].GetWorkflowExecutionStartedEventAttributes().GetEagerExecutionAccepted())
		s.respondWorkflowTaskCompleted(env, task, "ok")
	}
	result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
	s.Equal("ok", result)
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_FallsBackWhenWorkerVersionBacklogExists() {
	env := &VersioningTestEnv{TestEnv: s.newBacklogEnv()}
	tv := env.Tv().WithTaskQueue(s.defaultTaskQueue().GetName())
	// Add the worker's version to the task queue without making it current, so the default queue stays empty.
	env.updateTaskQueueDeploymentData(s, tv, false, 0, false, 0, tqTypeWf)

	// A workflow pinned to the worker's version puts its task in that version's backlog.
	_, err := env.FrontendClient().StartWorkflowExecution(s.Context(), &workflowservice.StartWorkflowExecutionRequest{
		RequestId:    uuid.NewString(),
		Namespace:    env.Namespace().String(),
		WorkflowId:   s.defaultWorkflowID() + "-backlogged",
		WorkflowType: &commonpb.WorkflowType{Name: "Workflow"},
		TaskQueue:    s.defaultTaskQueue(),
		Identity:     "test",
		VersioningOverride: &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{
			Pinned: &workflowpb.VersioningOverride_PinnedOverride{
				Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
				Version:  tv.ExternalDeploymentVersion(),
			},
		}},
	})
	s.NoError(err)
	s.awaitBacklog(env.TestEnv)

	response := s.startEagerWorkflow(env.TestEnv, &workflowservice.StartWorkflowExecutionRequest{
		EagerWorkerDeploymentOptions: tv.WorkerDeploymentOptions(true),
	})
	s.Nil(response.GetEagerWorkflowTask(), "StartWorkflowExecution response contained a workflow task")

	// Without an override, the task goes to the default queue on fallback.
	task := s.pollWorkflowTaskQueue(env.TestEnv)
	s.Equal(response.GetRunId(), task.GetWorkflowExecution().GetRunId())
	s.respondWorkflowTaskCompleted(env.TestEnv, task, "ok")
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_FallsBackWhenWorkerVersionDiffersFromOverride() {
	env := &VersioningTestEnv{TestEnv: s.newBacklogEnv()}
	tv := env.Tv().WithTaskQueue(s.defaultTaskQueue().GetName())
	env.updateTaskQueueDeploymentData(s, tv, false, 0, false, 0, tqTypeWf)

	// The queue has no backlog, so Matching would grant this. Only the version mismatch denies it.
	response := s.startEagerWorkflow(env.TestEnv, &workflowservice.StartWorkflowExecutionRequest{
		EagerWorkerDeploymentOptions: tv.WithBuildIDNumber(2).WorkerDeploymentOptions(true),
		VersioningOverride: &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{
			Pinned: &workflowpb.VersioningOverride_PinnedOverride{
				Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
				Version:  tv.ExternalDeploymentVersion(),
			},
		}},
	})
	s.Nil(response.GetEagerWorkflowTask(), "StartWorkflowExecution response contained a workflow task")

	// The pinned worker can pick up the task through Matching.
	task := env.pollWorkflowTask(s, tv)
	s.Equal(response.GetRunId(), task.GetWorkflowExecution().GetRunId())
	env.completeWorkflowTask(s, tv, task, env.respondCompleteWorkflow(tv, vbPinned))
}

func (s *EagerWorkflowTestSuite) TestEagerWorkflowStart_RetryStartDoesNotReturnDispatchedTask() {
	for _, crossRunDedup := range []bool{false, true} {
		s.Run(fmt.Sprintf("EnableCrossRunRequestIDDedup=%v", crossRunDedup), func(s *EagerWorkflowTestSuite) {
			env := s.newBacklogEnv(testcore.WithDynamicConfig(dynamicconfig.EnableCrossRunRequestIDDedup, crossRunDedup))
			backloggedWorkflowID := s.startBackloggedWorkflow(env)

			// The backlog denies the first attempt's grant, so its workflow task goes through matching.
			request := &workflowservice.StartWorkflowExecutionRequest{RequestId: uuid.NewString()}
			response := s.startEagerWorkflow(env, request)
			s.Nil(response.GetEagerWorkflowTask(), "StartWorkflowExecution response contained a workflow task")
			firstRunID := response.RunId

			task := s.pollWorkflowTaskQueue(env)
			s.Equal(backloggedWorkflowID, task.GetWorkflowExecution().GetWorkflowId())
			s.respondWorkflowTaskCompleted(env, task, "ok")
			polledTask := s.pollWorkflowTaskQueue(env)
			s.Equal(s.defaultWorkflowID(), polledTask.GetWorkflowExecution().GetWorkflowId())

			// A poller holds the task now, so the retry must not return it.
			response = s.startEagerWorkflow(env, request)
			s.Nil(response.GetEagerWorkflowTask(), "StartWorkflowExecution response contained a workflow task")
			s.Equal(firstRunID, response.RunId)

			s.respondWorkflowTaskCompleted(env, polledTask, "ok")
			result := s.getWorkflowStringResult(env, s.defaultWorkflowID(), response.RunId)
			s.Equal("ok", result)
		})
	}
}
