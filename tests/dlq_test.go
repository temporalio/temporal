package tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/codec"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/testing/parallelsuite"
	"go.temporal.io/server/service/history"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/server/tests/testutils"
	"go.temporal.io/server/tools/tdbg"
	"go.temporal.io/server/tools/tdbg/tdbgtest"
	"go.temporal.io/testx/failpoint"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type (
	DLQSuite struct {
		parallelsuite.Suite[*DLQSuite]
	}
	dlqTestEnv struct {
		*testcore.TestEnv

		dlq             persistence.HistoryTaskQueueManager
		writer          bytes.Buffer
		systemSDKClient sdkclient.Client

		failingWorkflowIDPrefix atomic.Pointer[string]
	}
	dlqTestCase struct {
		name string
		dlqTestParams
		configure func(*dlqTestParams)
	}
	dlqTestParams struct {
		maxMessageCount     string
		lastMessageID       string
		targetCluster       string
		expectedNumMessages int
	}
)

func TestDLQSuite(t *testing.T) {
	parallelsuite.RunLegacySequential(t, &DLQSuite{}) //nolint:staticcheck // SA1019: DLQ tests use dedicated clusters with fault injection and worker-service DLQ jobs.
}

// newTestEnv starts a test env without persistence faults.
func (s *DLQSuite) newTestEnv(opts ...testcore.TestOption) *dlqTestEnv {
	return s.startTestEnv(false, opts...)
}

// newTestEnvWithDoomedWorkflows starts a test env where the workflows of executeDoomedWorkflow
// fail, so that their workflow tasks go to the DLQ.
func (s *DLQSuite) newTestEnvWithDoomedWorkflows(opts ...testcore.TestOption) *dlqTestEnv {
	return s.startTestEnv(true, opts...)
}

func (s *DLQSuite) startTestEnv(failDoomedWorkflows bool, opts ...testcore.TestOption) *dlqTestEnv {
	w := &dlqTestEnv{}
	testPrefix := "dlq-test-terminal-wfts-"
	w.failingWorkflowIDPrefix.Store(&testPrefix)

	if failDoomedWorkflows {
		// Return a terminal error that will cause workflow task to be added to the DLQ.
		opts = append(opts, testcore.WithFailpoint(
			faultinjection.FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution").Before(),
			func(fp *failpoint.Failpoint[error]) {
				fp.Return(
					serialization.NewDeserializationError(enumspb.ENCODING_TYPE_PROTO3, errors.New("test error")),
					failpoint.When(func(request *persistence.GetWorkflowExecutionRequest) bool {
						return request != nil && strings.HasPrefix(request.WorkflowID, *w.failingWorkflowIDPrefix.Load())
					}),
				)
			},
		))
	}
	w.TestEnv = testcore.NewEnv(s.T(), opts...)
	w.SdkWorker().RegisterWorkflow(s.myWorkflow)

	var err error
	w.dlq, err = w.GetTestCluster().TestBase().Factory.NewHistoryTaskQueueManager()
	s.NoError(err)
	s.T().Cleanup(w.dlq.Close)

	w.systemSDKClient, err = sdkclient.Dial(sdkclient.Options{
		HostPort:  w.FrontendGRPCAddress(),
		Namespace: primitives.SystemLocalNamespace,
	})
	s.NoError(err)
	s.T().Cleanup(w.systemSDKClient.Close)

	return w
}

func (env *dlqTestEnv) runTdbg(ctx context.Context, args []string) error {
	return tdbgtest.NewCliApp(
		func(params *tdbg.Params) {
			params.ClientFactory = tdbg.NewClientFactory(tdbg.WithFrontendAddress(env.FrontendGRPCAddress()))
			params.Writer = &env.writer
		},
	).RunContext(ctx, args)
}

func (s *DLQSuite) myWorkflow(workflow.Context) (string, error) {
	return "hello", nil
}

func (s *DLQSuite) TestReadArtificialDLQTasks() {
	env := s.newTestEnv()

	namespaceID := "test-namespace"
	workflowID := "test-workflow-id"
	workflowKey := definition.NewWorkflowKey(namespaceID, workflowID, "test-run-id")

	category := tasks.CategoryTransfer
	sourceCluster := "test-source-cluster-" + s.T().Name()

	// Note: it's ok that this isn't unique across tests because the queue name will still be unique due to the source
	// cluster name being included in the queue name. We use the current cluster name because that's what the default
	// is if the target cluster flag isn't specified.
	targetCluster := "active"
	queueKey := persistence.QueueKey{
		QueueType:     persistence.QueueTypeHistoryDLQ,
		Category:      category,
		SourceCluster: sourceCluster,
		TargetCluster: targetCluster,
	}
	_, err := env.dlq.CreateQueue(s.Context(), &persistence.CreateQueueRequest{
		QueueKey: queueKey,
	})
	s.NoError(err)
	for i := range 4 {
		task := &tasks.WorkflowTask{
			WorkflowKey: workflowKey,
			TaskID:      int64(42 + i),
		}
		_, err := env.dlq.EnqueueTask(s.Context(), &persistence.EnqueueTaskRequest{
			QueueType:     queueKey.QueueType,
			SourceCluster: queueKey.SourceCluster,
			TargetCluster: queueKey.TargetCluster,
			Task:          task,
			SourceShardID: tasks.GetShardIDForTask(task, int(env.GetTestClusterConfig().HistoryConfig.NumHistoryShards)),
		})
		s.NoError(err)
	}
	for _, tc := range []dlqTestCase{
		{
			name: "max message count exceeded",
			configure: func(params *dlqTestParams) {
				params.maxMessageCount = "2"
				params.lastMessageID = "999"
				params.expectedNumMessages = 2
			},
		},
		{
			name: "last message ID exceeded",
			configure: func(params *dlqTestParams) {
				params.maxMessageCount = "999"
				params.lastMessageID = "2" // first message is 0, so this should return 3 messages: 0, 1, 2
				params.expectedNumMessages = 3
			},
		},
		{
			name: "target cluster specified",
			configure: func(params *dlqTestParams) {
			},
		},
		{
			name: "target cluster not specified",
			configure: func(params *dlqTestParams) {
				params.targetCluster = ""
			},
		},
	} {
		s.Run(tc.name, func(s *DLQSuite) {
			file := testutils.CreateTemp(s.T(), "", "*")
			tc.maxMessageCount = "999"
			tc.lastMessageID = "999"
			tc.expectedNumMessages = 4
			tc.targetCluster = targetCluster
			tc.configure(&tc.dlqTestParams)
			args := []string{
				"tdbg",
				"--" + tdbg.FlagYes,
				"dlq",
				"read",
				"--" + tdbg.FlagDLQType, strconv.Itoa(tasks.CategoryTransfer.ID()),
				"--" + tdbg.FlagCluster, sourceCluster,
				"--" + tdbg.FlagPageSize, "1",
				"--" + tdbg.FlagMaxMessageCount, tc.maxMessageCount,
				"--" + tdbg.FlagLastMessageID, tc.lastMessageID,
				"--" + tdbg.FlagOutputFilename, file.Name(),
			}
			if tc.targetCluster != "" {
				args = append(args, "--"+tdbg.FlagTargetCluster, tc.targetCluster)
			}
			cmdString := strings.Join(args, " ")
			s.T().Log("TDBG command:", cmdString)
			err := env.runTdbg(s.Context(), args)
			s.NoError(err)

			s.T().Log("TDBG output:")
			s.T().Log("========================================")
			output, err := io.ReadAll(file)
			s.NoError(err)
			s.T().Log(string(output))
			_, err = file.Seek(0, io.SeekStart)
			s.NoError(err)
			s.T().Log("========================================")
			s.verifyNumTasks(file, tc.expectedNumMessages)
		})
	}
}

// This test executes an actual workflow for which we've set up an executor wrapper to return a terminal error. This
// causes the workflow task to be added to the DLQ. This tests the end-to-end functionality of the DLQ, whereas the
// above test is more for testing specific CLI flags when reading from the DLQ. After the workflow task is added to the
// DLQ, this test then purges the DLQ and verifies that the task was deleted.
// This test will then call DescribeDLQJob and CancelDLQJob api to verify.
func (s *DLQSuite) TestPurgeRealWorkflow() {
	env := s.newTestEnvWithDoomedWorkflows(testcore.WithWorkerService("dlq purge workflow"))

	_, dlqMessageID := s.executeDoomedWorkflow(env)

	// Delete the workflow task from the DLQ.
	token := s.purgeMessages(env, dlqMessageID)

	// Verify that the workflow task is no longer in the DLQ.
	dlqTasks := s.readDLQTasks(env)
	s.Empty(dlqTasks, "expected DLQ to be empty after purge")

	// Run DescribeJob and validate
	response := s.describeJob(env, token)
	s.Equal(enumsspb.DLQ_OPERATION_TYPE_PURGE, response.OperationType)
	s.Equal(enumsspb.DLQ_OPERATION_STATE_COMPLETED, response.OperationState)
	s.Equal(dlqMessageID, response.MaxMessageId)
	s.Equal(dlqMessageID, response.LastProcessedMessageId)
	s.Equal(int64(1), response.MessagesProcessed)

	// Try to cancel completed workflow
	cancelResponse := s.cancelJob(env, token)
	s.False(cancelResponse.Canceled)
}

// This test executes actual workflows for which we've set up an executor wrapper to return a terminal error. This
// causes the workflow tasks to be added to the DLQ. This tests the end-to-end functionality of the DLQ, whereas the
// above test is more for testing specific CLI flags when reading from the DLQ.
// This test will then call DescribeDLQJob and CancelDLQJob api to verify.
func (s *DLQSuite) TestMergeRealWorkflow() {
	env := s.newTestEnvWithDoomedWorkflows(testcore.WithWorkerService("dlq merge workflow"))

	// Verify that we can execute a normal workflow.
	run := s.executeWorkflow(env, "dlq-test-ok-workflow-id")
	s.validateWorkflowRun(env, run)

	// Execute several doomed workflows.
	numWorkflows := 3
	var dlqMessageID int64
	var runs []sdkclient.WorkflowRun
	for range numWorkflows {
		run, dlqMessageID = s.executeDoomedWorkflow(env)
		runs = append(runs, run)
	}

	// Re-enqueue the workflow tasks from the DLQ, but don't fail its WFTs this time.
	nonExistantID := "some-workflow-id-that-wont-exist"
	env.failingWorkflowIDPrefix.Store(&nonExistantID)
	token := s.mergeMessages(env, dlqMessageID)

	// Verify that the workflow task was deleted from the DLQ after merging.
	dlqTasks := s.readDLQTasks(env)
	s.Empty(dlqTasks)

	// Verify that the workflows now eventually complete successfully.
	for i := range numWorkflows {
		s.validateWorkflowRun(env, runs[i])
	}

	// Run DescribeJob and validate
	response := s.describeJob(env, token)
	s.Equal(enumsspb.DLQ_OPERATION_TYPE_MERGE, response.OperationType)
	s.Equal(enumsspb.DLQ_OPERATION_STATE_COMPLETED, response.OperationState)
	s.Equal(dlqMessageID, response.MaxMessageId)
	s.Equal(dlqMessageID, response.LastProcessedMessageId)
	s.Equal(int64(numWorkflows), response.MessagesProcessed)

	// Try to cancel completed workflow
	cancelResponse := s.cancelJob(env, token)
	s.False(cancelResponse.Canceled)
}

func (s *DLQSuite) TestCancelRunningMerge() {
	env := s.newTestEnvWithDoomedWorkflows(testcore.WithWorkerService("dlq merge workflow"))

	// DeleteDLQTasks is used to block the dlq job workflow until it is cancelled.
	deleteBlockCh := make(chan any)
	env.InjectHook(testonlyfailpoint.NewValueHook(
		history.HistoryDLQTaskDeleteInterceptor,
		func(
			ctx context.Context,
			request *historyservice.DeleteDLQTasksRequest,
			deleteTasks func(context.Context, *historyservice.DeleteDLQTasksRequest) (*historyservice.DeleteDLQTasksResponse, error),
		) (*historyservice.DeleteDLQTasksResponse, error) {
			<-deleteBlockCh
			return deleteTasks(ctx, request)
		},
		testonlyfailpoint.GlobalMatcher,
	))

	// Execute several doomed workflows.
	_, dlqMessageID := s.executeDoomedWorkflow(env)

	token := s.mergeMessagesWithoutBlocking(env, dlqMessageID)

	// Try to cancel running workflow
	cancelResponse := s.cancelJob(env, token)
	s.True(cancelResponse.Canceled)
	// Unblock waiting tests on Delete
	close(deleteBlockCh)
	// Delete the workflow task from the DLQ.
	s.purgeMessages(env, dlqMessageID)
}

func (s *DLQSuite) TestListQueues() {
	env := s.newTestEnv()
	targetCluster := "active"
	category := tasks.CategoryTransfer
	sourceCluster := "test-source-cluster-" + s.T().Name()

	queueKey1 := persistence.QueueKey{
		QueueType:     persistence.QueueTypeHistoryDLQ,
		Category:      category,
		SourceCluster: sourceCluster + "_1",
		TargetCluster: targetCluster,
	}
	_, err := env.dlq.CreateQueue(s.Context(), &persistence.CreateQueueRequest{
		QueueKey: queueKey1,
	})
	s.NoError(err)

	queueKey2 := persistence.QueueKey{
		QueueType:     persistence.QueueTypeHistoryDLQ,
		Category:      category,
		SourceCluster: sourceCluster + "_2",
		TargetCluster: targetCluster,
	}
	_, err = env.dlq.CreateQueue(s.Context(), &persistence.CreateQueueRequest{
		QueueKey: queueKey2,
	})
	s.NoError(err)

	// Insert a message to second queue
	_, err = env.dlq.EnqueueTask(s.Context(), &persistence.EnqueueTaskRequest{
		QueueType:     persistence.QueueTypeHistoryDLQ,
		SourceCluster: sourceCluster + "_2",
		TargetCluster: targetCluster,
		Task:          &tasks.WorkflowTask{},
		SourceShardID: 1,
	})
	s.NoError(err)

	queueInfos := s.listQueues(env)
	qi0 := adminservice.ListQueuesResponse_QueueInfo{
		QueueName:     queueKey1.GetQueueName(),
		MessageCount:  0,
		LastMessageId: -1,
	}
	qi1 := adminservice.ListQueuesResponse_QueueInfo{
		QueueName:     queueKey2.GetQueueName(),
		MessageCount:  1,
		LastMessageId: 0,
	}
	var found0, found1 bool
	for _, qi := range queueInfos {
		found0 = found0 || proto.Equal(qi, &qi0)
		found1 = found1 || proto.Equal(qi, &qi1)

	}
	s.True(found0, "unable to find %v in %v", &qi0, queueInfos)
	s.True(found1, "unable to find %v in %v", &qi1, queueInfos)
}

// TestDLQErrorRules covers the rule "DLQ tasks of one namespace that fail with the busy workflow error for at least
// MinAttempts attempts". Each non-target group breaks exactly one of those conditions and must stay out of the DLQ.
// Workflows that would match the rule run before it is configured and after it is deleted, and must stay out too.
func (s *DLQSuite) TestDLQErrorRules() {
	const (
		minAttempts      = 2
		overAttempts     = minAttempts + 2
		underAttempts    = minAttempts - 1
		numPerGroup      = 3
		targetPrefix     = "dlq-rule-target-"
		fewerPrefix      = "dlq-rule-fewer-attempts-"
		otherErrPrefix   = "dlq-rule-other-error-"
		otherNSPrefix    = "dlq-rule-other-namespace-"
		beforeRulePrefix = "dlq-rule-before-rule-"
		afterRulePrefix  = "dlq-rule-after-rule-"
	)
	busyErr := &serviceerror.ResourceExhausted{
		Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW,
		Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
		Message: "Workflow is busy.",
	}
	otherErr := errors.New("dlq-rule-test other failure")

	// Fails the transfer task overAttempts times, and every other caller until the transfer task's own load
	// succeeds, so no other caller can cache the workflow and let the transfer task skip persistence.
	mustFailForOverAttempts := func(transferFailures int, kind taskExecutorKind, passed bool) bool {
		if kind == transferExecutor {
			return transferFailures < overAttempts
		}
		return !passed
	}
	// Every caller's load fails while a workflow is failing, so it is never cached and each task attempt reloads it.
	var mu sync.Mutex
	failures := map[string]map[taskExecutorKind]int{}
	transferPassed := map[string]bool{}
	faultOpt := testcore.WithFailpoint(
		faultinjection.FailpointWrapper(config.ExecutionStoreName, "GetWorkflowExecution").Before(),
		func(fp *failpoint.Failpoint[error]) {
			fp.CallWith(func(_ context.Context, request *persistence.GetWorkflowExecutionRequest) error {
				if request == nil {
					return nil
				}
				id := request.WorkflowID
				kind := callingTaskExecutor()
				mu.Lock()
				defer mu.Unlock()
				if failures[id] == nil {
					failures[id] = map[taskExecutorKind]int{}
				}
				var injected error
				switch {
				case strings.HasPrefix(id, targetPrefix):
					injected = busyErr
				case strings.HasPrefix(id, fewerPrefix) && kind != otherCaller && failures[id][kind] < underAttempts:
					injected = busyErr
				case strings.HasPrefix(id, otherErrPrefix) && mustFailForOverAttempts(failures[id][transferExecutor], kind, transferPassed[id]):
					injected = otherErr
				case (strings.HasPrefix(id, otherNSPrefix) || strings.HasPrefix(id, beforeRulePrefix) || strings.HasPrefix(id, afterRulePrefix)) &&
					mustFailForOverAttempts(failures[id][transferExecutor], kind, transferPassed[id]):
					injected = busyErr
				default:
				}
				if injected == nil {
					if kind == transferExecutor {
						transferPassed[id] = true
					}
					return nil
				}
				failures[id][kind]++
				return injected
			})
		},
	)
	env := s.newTestEnv(
		faultOpt,
		// Keep the unexpected-error limit (70 by default) out of the way so only the rule can DLQ a task.
		testcore.WithDynamicConfig(dynamicconfig.HistoryTaskDLQUnexpectedErrorAttempts, 1000),
	)
	targetMetrics := env.StartNamespaceMetricCapture()
	otherNSMetrics := env.StartNamespaceMetricCaptureFor(env.ExternalNamespace().String())

	runUntilTransferPasses := func(prefix string) {
		var ids []string
		var runs []sdkclient.WorkflowRun
		for i := range numPerGroup {
			run := s.executeWorkflow(env, prefix+env.Tv().WithWorkflowIDNumber(i).WorkflowID())
			ids = append(ids, run.GetID())
			runs = append(runs, run)
		}
		for _, run := range runs {
			s.validateWorkflowRun(env, run)
		}
		s.Await(func(s *DLQSuite) {
			mu.Lock()
			defer mu.Unlock()
			for _, id := range ids {
				s.True(transferPassed[id], "transfer task of %s has not succeeded", id)
			}
		})
	}

	runUntilTransferPasses(beforeRulePrefix)
	s.Empty(s.readDLQTasks(env))
	s.Empty(s.readVisibilityDLQTasks(env))
	s.Empty(targetMetrics.Metric(metrics.TaskDLQErrorRuleMatches.Name()))

	rulesPublished := make(chan struct{}, 1)
	env.InjectHook(testonlyfailpoint.NewValueHook(queues.HistoryDLQErrorRulesPublished, func() {
		select {
		case rulesPublished <- struct{}{}:
		default:
		}
	}, testonlyfailpoint.GlobalMatcher))
	awaitRulesPublished := func() {
		select {
		case <-rulesPublished:
		case <-s.Context().Done():
			s.FailNow("history did not publish the updated DLQ error rules")
		}
	}

	deleteRule := env.OverrideDynamicConfig(dynamicconfig.HistoryTaskDLQErrorRules, []dynamicconfig.TaskDLQErrorRule{{
		ErrorPattern: `^Workflow is busy\.$`,
		Namespaces:   []string{env.Namespace().String()},
		MinAttempts:  minAttempts,
		ExpiryTime:   time.Now().Add(time.Hour),
	}})
	awaitRulesPublished()

	otherNSClient, err := sdkclient.Dial(sdkclient.Options{
		HostPort:  env.FrontendGRPCAddress(),
		Namespace: env.ExternalNamespace().String(),
	})
	s.NoError(err)
	defer otherNSClient.Close()

	targetRunIDs := make(map[string]bool)
	var completingRuns []sdkclient.WorkflowRun
	// Workflows whose transfer task fails more than minAttempts times before it may succeed.
	var overAttemptsIDs []string
	for i := range numPerGroup {
		suffix := env.Tv().WithWorkflowIDNumber(i).WorkflowID()
		targetRunIDs[s.executeWorkflow(env, targetPrefix+suffix).GetRunID()] = true
		completingRuns = append(completingRuns, s.executeWorkflow(env, fewerPrefix+suffix))
		otherErrRun := s.executeWorkflow(env, otherErrPrefix+suffix)
		completingRuns = append(completingRuns, otherErrRun)
		overAttemptsIDs = append(overAttemptsIDs, otherErrRun.GetID())
		otherNSRun, err := otherNSClient.ExecuteWorkflow(s.Context(), sdkclient.StartWorkflowOptions{
			ID:        otherNSPrefix + suffix,
			TaskQueue: env.WorkerTaskQueue(),
		}, s.myWorkflow)
		s.NoError(err)
		overAttemptsIDs = append(overAttemptsIDs, otherNSRun.GetID())
	}

	for _, run := range completingRuns {
		s.validateWorkflowRun(env, run)
	}
	s.Await(func(s *DLQSuite) {
		mu.Lock()
		defer mu.Unlock()
		for _, id := range overAttemptsIDs {
			s.True(transferPassed[id], "transfer task of %s has not succeeded", id)
		}
	})
	s.Await(func(s *DLQSuite) {
		s.Len(s.readDLQTasks(env), numPerGroup)
		s.Len(s.readVisibilityDLQTasks(env), numPerGroup)
	})

	deleteRule()
	awaitRulesPublished()
	runUntilTransferPasses(afterRulePrefix)

	transferRunIDs := make(map[string]bool)
	for _, task := range s.readDLQTasks(env) {
		s.Equal(enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK, task.Payload.GetTaskType())
		s.Equal(env.NamespaceID().String(), task.Payload.GetNamespaceId())
		transferRunIDs[task.Payload.GetRunId()] = true
	}
	s.Equal(targetRunIDs, transferRunIDs)
	visibilityRunIDs := make(map[string]bool)
	for _, task := range s.readVisibilityDLQTasks(env) {
		s.Equal(env.NamespaceID().String(), task.Payload.GetNamespaceId())
		visibilityRunIDs[task.Payload.GetRunId()] = true
	}
	s.Equal(targetRunIDs, visibilityRunIDs)

	s.Len(targetMetrics.Metric(metrics.TaskDLQErrorRuleMatches.Name()), 2*numPerGroup)
	s.Empty(otherNSMetrics.Metric(metrics.TaskDLQErrorRuleMatches.Name()))

	mu.Lock()
	defer mu.Unlock()
	for id, byKind := range failures {
		switch {
		case strings.HasPrefix(id, targetPrefix):
			s.Equal(minAttempts, byKind[transferExecutor], "transfer attempts of %s", id)
			s.Equal(minAttempts, byKind[visibilityExecutor], "visibility attempts of %s", id)
		case strings.HasPrefix(id, fewerPrefix):
			s.LessOrEqual(byKind[transferExecutor], underAttempts, "transfer attempts of %s", id)
			s.LessOrEqual(byKind[visibilityExecutor], underAttempts, "visibility attempts of %s", id)
		case strings.HasPrefix(id, otherErrPrefix), strings.HasPrefix(id, otherNSPrefix),
			strings.HasPrefix(id, beforeRulePrefix), strings.HasPrefix(id, afterRulePrefix):
			s.Equal(overAttempts, byKind[transferExecutor], "transfer attempts of %s", id)
		default:
		}
	}
}

type taskExecutorKind int

const (
	otherCaller taskExecutorKind = iota
	transferExecutor
	visibilityExecutor
)

// callingTaskExecutor tells which queue's task executor is on the call stack. Persistence faults see only the
// request, and the transfer and visibility tasks of a workflow load it independently.
func callingTaskExecutor() taskExecutorKind {
	pcs := make([]uintptr, 256)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		switch {
		case strings.Contains(frame.Function, "transferQueueActiveTaskExecutor"):
			return transferExecutor
		case strings.Contains(frame.Function, "visibilityQueueTaskExecutor"):
			return visibilityExecutor
		default:
		}
		if !more {
			return otherCaller
		}
	}
}

func (s *DLQSuite) validateWorkflowRun(env *dlqTestEnv, run sdkclient.WorkflowRun) {
	var result string
	err := run.Get(s.Context(), &result)
	s.NoError(err)
	s.Equal("hello", result)
}

// executeDoomedWorkflow runs a workflow that is guaranteed to produce a workflow task that will be added to the DLQ. It
// then returns the sdk workflow run and the message ID of the DLQ message for the failed workflow task.
func (s *DLQSuite) executeDoomedWorkflow(env *dlqTestEnv) (sdkclient.WorkflowRun, int64) {
	// Execute a workflow.
	// Use a random workflow ID to ensure that we don't have any collisions with other runs.
	run := s.executeWorkflow(env, *env.failingWorkflowIDPrefix.Load()+uuid.NewString())

	// Wait for the workflow task to be added to the DLQ.
	var found *tdbgtest.DLQMessage[*persistencespb.TransferTaskInfo]
	s.Await(func(s *DLQSuite) {
		dlqTasks := s.readDLQTasks(env)
		for _, task := range dlqTasks {
			if task.Payload.RunId == run.GetRunID() {
				found = &task
				return
			}
		}
		s.Failf("workflow task not found in DLQ", "run ID: %s", run.GetRunID())
	})

	return run, found.MessageID
}

// executeWorkflow just executes a simple no-op workflow that returns "hello" and returns the sdk workflow run.
func (s *DLQSuite) executeWorkflow(env *dlqTestEnv, workflowID string) sdkclient.WorkflowRun {
	run, err := env.SdkClient().ExecuteWorkflow(s.Context(), sdkclient.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: env.WorkerTaskQueue(),
	}, s.myWorkflow)
	s.NoError(err)
	return run
}

// purgeMessages from the DLQ up to and including the specified message ID, blocking until the purge workflow completes.
func (s *DLQSuite) purgeMessages(env *dlqTestEnv, maxMessageIDToDelete int64) string {
	args := []string{
		"tdbg",
		"--" + tdbg.FlagYes,
		"dlq",
		"purge",
		"--" + tdbg.FlagDLQType, strconv.Itoa(tasks.CategoryTransfer.ID()),
		"--" + tdbg.FlagLastMessageID, strconv.FormatInt(maxMessageIDToDelete, 10),
	}
	err := env.runTdbg(s.Context(), args)
	s.NoError(err)
	output := env.writer.Bytes()
	env.writer.Truncate(0)
	var data map[string]string
	err = json.Unmarshal(output, &data)
	s.NoError(err)
	tokenString := data["jobToken"]

	var response adminservice.PurgeDLQTasksResponse
	s.NoError(protojson.Unmarshal(output, &response))
	var token adminservice.DLQJobToken
	s.NoError(proto.Unmarshal(response.GetJobToken(), &token))

	run := env.systemSDKClient.GetWorkflow(s.Context(), token.WorkflowId, token.RunId)
	s.NoError(run.Get(s.Context(), nil))
	return tokenString
}

// mergeMessages from the DLQ up to and including the specified message ID, blocking until the merge workflow completes.
func (s *DLQSuite) mergeMessages(env *dlqTestEnv, maxMessageID int64) string {
	tokenString := s.mergeMessagesWithoutBlocking(env, maxMessageID)
	tokenBytes, err := base64.StdEncoding.DecodeString(tokenString)
	s.NoError(err)
	var token adminservice.DLQJobToken
	s.NoError(token.Unmarshal(tokenBytes))
	run := env.systemSDKClient.GetWorkflow(s.Context(), token.WorkflowId, token.RunId)
	s.NoError(run.Get(s.Context(), nil))
	return tokenString
}

// mergeMessages from the DLQ up to and including the specified message ID, returns immediately after running tdbg command.
func (s *DLQSuite) mergeMessagesWithoutBlocking(env *dlqTestEnv, maxMessageID int64) string {
	args := []string{
		"tdbg",
		"--" + tdbg.FlagYes,
		"dlq",
		"merge",
		"--" + tdbg.FlagDLQType, strconv.Itoa(tasks.CategoryTransfer.ID()),
		"--" + tdbg.FlagLastMessageID, strconv.FormatInt(maxMessageID, 10),
		"--" + tdbg.FlagPageSize, "1", // to ensure that we test pagination
	}
	err := env.runTdbg(s.Context(), args)
	s.NoError(err)
	output := env.writer.Bytes()
	env.writer.Truncate(0)
	var data map[string]string
	err = json.Unmarshal(output, &data)
	s.NoError(err)
	tokenString := data["jobToken"]
	var response adminservice.MergeDLQTasksResponse
	s.NoError(protojson.Unmarshal(output, &response))
	return tokenString
}

// readDLQTasks from the transfer task DLQ for this cluster and return them.
func (s *DLQSuite) readDLQTasks(env *dlqTestEnv) []tdbgtest.DLQMessage[*persistencespb.TransferTaskInfo] {
	file := testutils.CreateTemp(s.T(), "", "*")
	args := []string{
		"tdbg",
		"--" + tdbg.FlagYes,
		"dlq",
		"read",
		"--" + tdbg.FlagDLQType, strconv.Itoa(tasks.CategoryTransfer.ID()),
		"--" + tdbg.FlagOutputFilename, file.Name(),
	}
	s.NoError(env.runTdbg(s.Context(), args))
	dlqTasks := s.readTransferTasks(file)
	return dlqTasks
}

func (s *DLQSuite) readVisibilityDLQTasks(env *dlqTestEnv) []tdbgtest.DLQMessage[*persistencespb.VisibilityTaskInfo] {
	file := testutils.CreateTemp(s.T(), "", "*")
	args := []string{
		"tdbg",
		"--" + tdbg.FlagYes,
		"dlq",
		"read",
		"--" + tdbg.FlagDLQType, strconv.Itoa(tasks.CategoryVisibility.ID()),
		"--" + tdbg.FlagOutputFilename, file.Name(),
	}
	s.NoError(env.runTdbg(s.Context(), args))
	dlqTasks, err := tdbgtest.ParseDLQMessages(file, func() *persistencespb.VisibilityTaskInfo {
		return new(persistencespb.VisibilityTaskInfo)
	})
	s.NoError(err)
	return dlqTasks
}

// Calls describe dlq job and verify the output
func (s *DLQSuite) describeJob(env *dlqTestEnv, token string) *adminservice.DescribeDLQJobResponse {
	args := []string{
		"tdbg",
		"dlq",
		"job",
		"describe",
		"--" + tdbg.FlagJobToken, token,
	}
	err := env.runTdbg(s.Context(), args)
	s.NoError(err)
	output := env.writer.Bytes()
	s.T().Log(string(output))
	env.writer.Truncate(0)
	var response adminservice.DescribeDLQJobResponse
	s.NoError(protojson.Unmarshal(output, &response))
	return &response
}

// Calls delete dlq job and verify the output
func (s *DLQSuite) cancelJob(env *dlqTestEnv, token string) *adminservice.CancelDLQJobResponse {
	args := []string{
		"tdbg",
		"dlq",
		"job",
		"cancel",
		"--" + tdbg.FlagJobToken, token,
		"--" + tdbg.FlagReason, "testing cancel",
	}
	err := env.runTdbg(s.Context(), args)
	s.NoError(err)
	output := env.writer.Bytes()
	s.T().Log(string(output))
	env.writer.Truncate(0)
	var response adminservice.CancelDLQJobResponse
	s.NoError(protojson.Unmarshal(output, &response))
	return &response
}

// List all queues
func (s *DLQSuite) listQueues(env *dlqTestEnv) []*adminservice.ListQueuesResponse_QueueInfo {
	args := []string{
		"tdbg",
		"dlq",
		"list",
		"--" + tdbg.FlagPrintJSON,
	}

	err := env.runTdbg(s.Context(), args)
	s.NoError(err)
	b := env.writer.Bytes()
	env.writer.Truncate(0)
	var arr []*adminservice.ListQueuesResponse_QueueInfo
	jsonpb := codec.NewJSONPBEncoder()
	err = jsonpb.DecodeSlice(b, func() proto.Message {
		resp := &adminservice.ListQueuesResponse_QueueInfo{}
		arr = append(arr, resp)
		return resp
	})
	s.NoError(err)
	return arr
}

// verifyNumTasks verifies that the specified file contains the expected number of DLQ tasks, and that each task has the
// expected metadata and payload.
func (s *DLQSuite) verifyNumTasks(file *os.File, expectedNumTasks int) {
	dlqTasks := s.readTransferTasks(file)
	s.Len(dlqTasks, expectedNumTasks)

	for i, task := range dlqTasks {
		s.Equal(int64(persistence.FirstQueueMessageID+i), task.MessageID)
		taskInfo := task.Payload
		s.Equal(enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK, taskInfo.TaskType)
		s.Equal("test-namespace", taskInfo.NamespaceId)
		s.Equal("test-workflow-id", taskInfo.WorkflowId)
		s.Equal("test-run-id", taskInfo.RunId)
		s.Equal(int64(42+i), taskInfo.TaskId)
	}
}

func (s *DLQSuite) readTransferTasks(file *os.File) []tdbgtest.DLQMessage[*persistencespb.TransferTaskInfo] {
	dlqTasks, err := tdbgtest.ParseDLQMessages(file, func() *persistencespb.TransferTaskInfo {
		return new(persistencespb.TransferTaskInfo)
	})
	s.NoError(err)
	return dlqTasks
}
