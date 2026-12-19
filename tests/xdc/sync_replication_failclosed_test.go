package xdc

import (
	"context"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	commonsr "go.temporal.io/server/common/syncreplication"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// Fail CLOSED (SURF-C-SDK1): a FAIL-mode request where sync replication does not apply (here: a LOCAL,
// non-replicated namespace) is rejected before commit with a definitive ReplicationUnavailable
// NOT_ENABLED; the same request in ASYNC mode succeeds with no status (today's behavior).
func (s *SyncReplicationTestSuite) TestFailClosed_LocalNamespace() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 3*time.Minute)
	defer cancel()
	ns := s.createNamespaceInCluster0(false)
	tq := s.newTQ()
	fe := s.clusters[0].FrontendClient()

	// Start.
	wfID := "failclosed-" + uuid.NewString()
	r := s.syncStart(ctx, 0, ns, wfID, uuid.NewString(), tq, "fail", 2000)
	s.True(commonsr.IsNotEnabledError(r.err), "FAIL start on a local namespace must be rejected NOT_ENABLED: %v", r.err)
	s.True(commonsr.IsUnavailableError(r.err), "it is a ReplicationUnavailable (definitive, not started)")
	_, err := fe.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID}})
	var nf *serviceerror.NotFound
	s.ErrorAs(err, &nf, "nothing was started")
	a := s.syncStart(ctx, 0, ns, wfID, uuid.NewString(), tq, "async", 2000)
	s.Require().NoError(a.err, "ASYNC proceeds")
	s.Empty(a.status, "status none")

	// Signal.
	var md metadata.MD
	_, err = fe.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}, SignalName: "s",
		RequestId: uuid.NewString(), Header: syncHeader("fail", 2000)})
	s.True(commonsr.IsNotEnabledError(err), "FAIL signal: %v", err)
	_, err = fe.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}, SignalName: "s",
		RequestId: uuid.NewString(), Header: syncHeader("async", 2000)}, grpc.Header(&md))
	s.Require().NoError(err)
	s.Empty(statusOf(md))

	// Activity (and so the AwaitReplicated barrier): never dispatched, failed ReplicationUnavailable.
	task := s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)
	s.respondWFT(ctx, 0, task, syncActivityCommand("act-fail", tq, "fail", 2000))
	next := s.pollWFTEventually(ctx, 0, ns, tq, 30*time.Second)
	failed := false
	for _, e := range next.GetHistory().GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED {
			af := e.GetActivityTaskFailedEventAttributes().GetFailure().GetApplicationFailureInfo()
			s.Equal(commonsr.ActivityUnavailableFailureType, af.GetType())
			s.True(af.GetNonRetryable())
			failed = true
		}
	}
	s.True(failed, "the FAIL-mode activity failed with ReplicationUnavailable")
	s.Nil(s.pollAT(ctx, 0, ns, tq, 3*time.Second), "and was never dispatched")
	s.respondWFT(ctx, 0, next)

	// Client ops (cancel / terminate / consistent describe).
	_, err = fe.RequestCancelWorkflowExecution(replCtx(ctx, "fail", 2000), &workflowservice.RequestCancelWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}, RequestId: uuid.NewString()})
	s.True(commonsr.IsNotEnabledError(err), "FAIL cancel: %v", err)
	_, err = fe.DescribeWorkflowExecution(replCtx(ctx, "fail", 2000), &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: wfID}})
	s.True(commonsr.IsNotEnabledError(err), "FAIL consistent describe: %v", err)
	_, err = fe.TerminateWorkflowExecution(replCtx(ctx, "fail", 2000), &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}})
	s.True(commonsr.IsNotEnabledError(err), "FAIL terminate: %v", err)
	md = nil
	_, err = fe.TerminateWorkflowExecution(replCtx(ctx, "async", 2000), &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: wfID}}, grpc.Header(&md))
	s.Require().NoError(err, "ASYNC terminate proceeds")
	s.Empty(statusOf(md))
}

// The capability is advertised (prototype: GetSystemInfo response header).
func (s *SyncReplicationTestSuite) TestFailClosed_CapabilityAdvertised() {
	var md metadata.MD
	_, err := s.clusters[0].FrontendClient().GetSystemInfo(s.T().Context(), &workflowservice.GetSystemInfoRequest{}, grpc.Header(&md))
	s.Require().NoError(err)
	s.Equal([]string{"true"}, md.Get(commonsr.CapabilityHeader))
}

