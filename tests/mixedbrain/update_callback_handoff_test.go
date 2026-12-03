package mixedbrain

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/omes/devserver"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	protocolpb "go.temporal.io/api/protocol/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	chasmworkflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"go.temporal.io/testx/await"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	_ "modernc.org/sqlite" // Register the driver for cleaning up this test cluster’s membership.
)

func testUpdateCallbackMixedVersionHandoff(t *testing.T, releaseOptions devserver.Options) {
	t.Helper()
	const (
		namespace       = "update-callback-handoff"
		workflowID      = "workflow"
		updateID        = "update"
		requestID       = "attach-callback"
		bufferedEventID = int64(-123)
		eventType       = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
		result          = `"handoff-ok"`
	)
	dbDir := t.TempDir()
	dbPath := filepath.Join(dbDir, "temporal.db")
	t.Setenv("DBNAME", dbPath)
	t.Setenv("VISIBILITY_DBNAME", filepath.Join(dbDir, "visibility.db"))
	configureSharedSQLite(t)
	db, err := sql.Open("sqlite", dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	type delivery struct {
		method string
		header http.Header
		body   []byte
		err    error
	}
	deliveries := make(chan delivery, 1)
	var deliveryCount atomic.Int32
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if deliveryCount.Add(1) == 1 {
			deliveries <- delivery{method: r.Method, header: r.Header, body: body, err: err}
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(callback.Close)
	callbackURL, err := url.Parse(callback.URL)
	require.NoError(t, err)

	dynamicConfig := map[string]any{
		"history.enableChasm":           true,
		"history.enableCHASMCallbacks":  true,
		"history.enableUpdateCallbacks": true,
		"callback.allowedAddresses":     []any{map[string]any{"Pattern": callbackURL.Host, "AllowInsecure": true}},
	}
	logRoot := logDir(t)
	start := func(phase string, opts devserver.Options) (*devserver.Server, *grpc.ClientConn) {
		startedAt := time.Now()
		opts.DynamicConfigValues = dynamicConfig
		opts.Namespace = namespace
		server, _ := startDevServer(t, phase, filepath.Join(logRoot, "update_callback_handoff_"+phase+".log"), opts)
		conn, err := grpc.NewClient(server.FrontendHostPort(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		waitForClusterFormation(t, conn, 90*time.Second, server.Ports())
		t.Logf("%s server ready after %s", phase, time.Since(startedAt).Round(time.Millisecond))
		return server, conn
	}
	stop := func(server *devserver.Server) {
		err := server.Stop()
		// Stop waits for the process to exit. A shutdown timeout triggers SIGKILL,
		// which is also a valid handoff once the writes under test are durable.
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signal() == syscall.SIGKILL {
				t.Log("devserver killed the stopped process after its shutdown deadline")
				err = nil
			}
		}
		require.NoError(t, err)

		// Each process uses new ports. Retired ports in the test database can
		// stall discovery on restart even though the previous process exited.
		// At this point no server is running, so every membership row is stale.
		_, err = db.ExecContext(t.Context(), "DELETE FROM cluster_membership")
		require.NoError(t, err)
	}
	currentOptions := devserver.Options{SourceDir: sourceRoot()}

	// Establish the accepted Update and then buffer the attachment on the same server.
	current, conn := start("buffer", currentOptions)
	client := workflowservice.NewWorkflowServiceClient(conn)
	queue := &taskqueuepb.TaskQueue{Name: "callback-handoff"}
	started, err := client.StartWorkflowExecution(t.Context(), &workflowservice.StartWorkflowExecutionRequest{
		Namespace:           namespace,
		WorkflowId:          workflowID,
		RequestId:           "start",
		WorkflowType:        &commonpb.WorkflowType{Name: "workflow"},
		TaskQueue:           queue,
		WorkflowTaskTimeout: durationpb.New(2 * time.Minute),
	})
	require.NoError(t, err)
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: started.GetRunId()}
	request := &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace:         namespace,
		WorkflowExecution: execution,
		WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
		Request:           &updatepb.Request{Meta: &updatepb.Meta{UpdateId: updateID}, Input: &updatepb.Input{Name: "update"}},
	}

	poll := func() *workflowservice.PollWorkflowTaskQueueResponse {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		task, err := client.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: namespace, TaskQueue: queue, Identity: "handoff-worker",
		})
		require.NoError(t, err)
		require.NotEmpty(t, task.GetTaskToken())
		return task
	}
	completeTask := func(task *workflowservice.PollWorkflowTaskQueueResponse, message *protocolpb.Message) {
		req := &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: namespace, TaskToken: task.GetTaskToken(), Identity: "handoff-worker",
		}
		if message != nil {
			req.Messages = []*protocolpb.Message{message}
			req.Commands = []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_PROTOCOL_MESSAGE,
				Attributes: &commandpb.Command_ProtocolMessageCommandAttributes{
					ProtocolMessageCommandAttributes: &commandpb.ProtocolMessageCommandAttributes{MessageId: message.GetId()},
				},
			}}
		}
		_, err := client.RespondWorkflowTaskCompleted(t.Context(), req)
		require.NoError(t, err)
	}
	type updateResult struct {
		response *workflowservice.UpdateWorkflowExecutionResponse
		err      error
	}
	initial := make(chan updateResult, 1)
	initialClient := client
	go func() {
		response, err := initialClient.UpdateWorkflowExecution(t.Context(), request)
		initial <- updateResult{response: response, err: err}
	}()
	task := poll()
	if len(task.GetMessages()) == 0 {
		completeTask(task, nil)
		task = poll()
	}
	require.Len(t, task.GetMessages(), 1)
	message := task.GetMessages()[0]
	workerRequest := &updatepb.Request{}
	require.NoError(t, message.GetBody().UnmarshalTo(workerRequest))
	body, err := anypb.New(&updatepb.Acceptance{
		AcceptedRequestMessageId: message.GetId(), AcceptedRequestSequencingEventId: message.GetEventId(),
		AcceptedRequest: workerRequest,
	})
	require.NoError(t, err)
	completeTask(task, &protocolpb.Message{
		Id: "accept", ProtocolInstanceId: message.GetProtocolInstanceId(), Body: body,
	})
	var accepted updateResult
	select {
	case accepted = <-initial:
	case <-time.After(time.Minute):
		t.Fatal("timed out waiting for Update acceptance")
	}
	require.NoError(t, accepted.err)
	require.Equal(t, enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, accepted.response.GetStage())

	signal := func(id string) {
		_, err := client.SignalWorkflowExecution(t.Context(), &workflowservice.SignalWorkflowExecutionRequest{
			Namespace: namespace, WorkflowExecution: execution, SignalName: id, RequestId: id,
		})
		require.NoError(t, err)
	}
	signal("hold-task")
	held := poll()
	request.Request.RequestId = requestID
	request.Request.CompletionCallbacks = []*commonpb.Callback{{
		Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: callback.URL}},
	}}
	_, err = client.UpdateWorkflowExecution(t.Context(), request)
	require.NoError(t, err)

	readIDs := func() (legacyID, chasmID int64) {
		response, err := adminservice.NewAdminServiceClient(conn).DescribeMutableState(t.Context(), &adminservice.DescribeMutableStateRequest{
			Namespace: namespace, Execution: execution, Archetype: "workflow.workflow",
		})
		require.NoError(t, err)
		state := response.GetDatabaseMutableState()
		node := state.GetChasmNodes()["Updates#"+updateID]
		require.NotNil(t, node)
		updateState := &chasmworkflowpb.UpdateState{}
		require.NoError(t, proto.Unmarshal(node.GetData().GetData(), updateState))
		reference := updateState.GetCallbackAttachmentEventReferences()[requestID]
		legacyInfo := state.GetExecutionState().GetRequestIds()[requestID]
		require.Equal(t, eventType, reference.GetEventType())
		require.Equal(t, eventType, legacyInfo.GetEventType())
		return legacyInfo.GetEventId(), reference.GetEventId()
	}
	legacyID, chasmID := readIDs()
	require.Equal(t, bufferedEventID, legacyID)
	require.Equal(t, bufferedEventID, chasmID)
	// Flush the attachment on the current server. Some previous releases
	// predate the per-Update request ID on buffered OptionsUpdated events.
	completeTask(held, nil)
	originalEventID, chasmID := readIDs()
	require.Positive(t, originalEventID)
	require.Equal(t, originalEventID, chasmID)
	t.Logf("Current server flushed attachment: legacy=%d CHASM=%d", originalEventID, chasmID)

	signal("handoff-task")
	handoffTask := poll()
	stop(current)

	// The release must load and update the execution before the current server retries.
	release, conn := start("handoff", releaseOptions)
	client = workflowservice.NewWorkflowServiceClient(conn)
	completeTask(handoffTask, nil)
	legacyID, chasmID = readIDs()
	require.Equal(t, originalEventID, legacyID)
	require.Equal(t, originalEventID, chasmID)
	t.Logf("Release server %s completed the task and preserved attachment event %d", releaseOptions.Ref, originalEventID)
	stop(release)

	_, conn = start("retry", currentOptions)
	client = workflowservice.NewWorkflowServiceClient(conn)
	legacyID, chasmID = readIDs()
	require.Equal(t, originalEventID, legacyID)
	require.Equal(t, originalEventID, chasmID)
	retry, err := client.UpdateWorkflowExecution(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED, retry.GetStage())
	link := retry.GetLink().GetWorkflowEvent()
	require.Equal(t, namespace, link.GetNamespace())
	require.Equal(t, workflowID, link.GetWorkflowId())
	require.Equal(t, execution.GetRunId(), link.GetRunId())
	require.Equal(t, requestID, link.GetRequestIdRef().GetRequestId())
	require.Equal(t, eventType, link.GetRequestIdRef().GetEventType())
	legacyID, chasmID = readIDs()
	require.Equal(t, originalEventID, legacyID)
	require.Equal(t, originalEventID, chasmID)

	signal("complete-update")
	task = poll()
	body, err = anypb.New(&updatepb.Response{
		Meta: &updatepb.Meta{UpdateId: updateID},
		Outcome: &updatepb.Outcome{Value: &updatepb.Outcome_Success{Success: &commonpb.Payloads{
			Payloads: []*commonpb.Payload{{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(result)}},
		}}},
	})
	require.NoError(t, err)
	completeTask(task, &protocolpb.Message{Id: "complete", ProtocolInstanceId: updateID, Body: body})

	history, err := client.GetWorkflowExecutionHistory(t.Context(), &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: namespace, Execution: execution,
	})
	require.NoError(t, err)
	require.Empty(t, history.GetNextPageToken())
	var attachmentIDs []int64
	for _, event := range history.GetHistory().GetEvents() {
		for _, options := range event.GetWorkflowExecutionOptionsUpdatedEventAttributes().GetWorkflowUpdateOptions() {
			if options.GetUpdateId() == updateID && options.GetAttachedRequestId() == requestID {
				attachmentIDs = append(attachmentIDs, event.GetEventId())
			}
		}
	}
	require.Equal(t, []int64{originalEventID}, attachmentIDs)
	t.Logf("Retry returned %s and history contains one attachment event at ID %d", retry.GetStage(), originalEventID)

	deliveryCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	select {
	case delivered := <-deliveries:
		require.NoError(t, delivered.err)
		require.Equal(t, http.MethodPost, delivered.method)
		require.Equal(t, "succeeded", delivered.header.Get("Nexus-Operation-State"))
		require.JSONEq(t, result, string(delivered.body))
		// Match the delivered URL to the RequestIdRef returned by the retry.
		value := delivered.header.Get("Nexus-Link")
		rawURL, _, ok := strings.Cut(strings.TrimPrefix(value, "<"), ">")
		require.True(t, ok, "expected a Nexus-Link URL in %q", value)
		backlink, err := url.Parse(rawURL)
		require.NoError(t, err)
		require.Equal(t, "temporal", backlink.Scheme)
		require.Equal(t, "/namespaces/"+namespace+"/workflows/"+workflowID+"/"+execution.GetRunId()+"/history", backlink.Path)
		require.Equal(t, "RequestIdReference", backlink.Query().Get("referenceType"))
		require.Equal(t, requestID, backlink.Query().Get("requestID"))
		require.Equal(t, eventType.String(), backlink.Query().Get("eventType"))
		t.Logf("Callback POST delivered %s with backlink %s", delivered.body, backlink)
	case <-deliveryCtx.Done():
		t.Fatal(deliveryCtx.Err())
	}

	describeRequest := &workflowservice.DescribeWorkflowExecutionRequest{Namespace: namespace, Execution: execution}
	await.Require(t.Context(), t, func(t *await.T) {
		description, err := client.DescribeWorkflowExecution(t.Context(), describeRequest)
		require.NoError(t, err)
		require.Len(t, description.GetCallbacks(), 1)
		require.Equal(t, enumspb.CALLBACK_STATE_SUCCEEDED, description.GetCallbacks()[0].GetState())
		info := description.GetWorkflowExtendedInfo().GetRequestIdInfos()[requestID]
		require.Equal(t, originalEventID, info.GetEventId())
		require.Equal(t, eventType, info.GetEventType())
		require.False(t, info.GetBuffered())
	}, await.Timeout(30*time.Second), await.PollFixed(100*time.Millisecond))
	require.EqualValues(t, 1, deliveryCount.Load())
	t.Logf("DescribeWorkflow resolved the callback backlink to durable event %d and reported one succeeded callback", originalEventID)
}
