package workercontroller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ComputeClient runs provider operations; history provides an in-process or delegated implementation.
type ComputeClient interface {
	// Supports reports whether CHASM can drive providerType at all; unsupported WCIs stay workflows.
	Supports(namespaceName, providerType string) bool
	// ValidateSpec checks provider configs only; algorithm configs are validated in history.
	ValidateSpec(ctx context.Context, rc compute.RequestContext, spec *iface.WorkerControllerInstanceSpec) error
	// requestID is stable across retries of one invoke; "" when there is nothing to de-duplicate.
	InvokeWorker(ctx context.Context, rc compute.RequestContext, cfg *iface.ComputeProviderSpec, requestID string) error
	UpdateWorkerSetSize(ctx context.Context, rc compute.RequestContext, cfg *iface.ComputeProviderSpec, size int32) error
	// ComputePath is where a call for providerType runs now (wcimetrics.ComputePathInProcess or Remote); "" if
	// unsupported.
	ComputePath(namespaceName, providerType string) string
	// LaunchStrategy is the provider type's launch strategy; false when this history can't build the provider
	// (not enabled, or not compiled in), and the compatibility check is skipped.
	LaunchStrategy(namespaceName, providerType string) (compute.LaunchStrategy, bool)
}

// ErrProviderNotSupportedOnCHASM means there is no CHASM compute path for this provider type yet.
var ErrProviderNotSupportedOnCHASM = serviceerror.NewFailedPrecondition("compute provider not supported on CHASM")

// ErrNexusComputeCHASMOnly means the workflow backend has no Nexus compute path.
var ErrNexusComputeCHASMOnly = serviceerror.NewFailedPrecondition("a WCI with a nexus compute provider runs on CHASM only")

func (w *WorkerControllerInstance) usesNexusCompute() bool {
	for _, spec := range w.ScalingGroupSpecs {
		if spec.GetCompute().GetProviderType() == string(iface.ComputeProviderTypeNexus) {
			return true
		}
	}
	return false
}

// ErrRegionsNotSupportedOnCHASM means region IDs on a history with no host region. It carries the sentinel's message,
// so callers keep the WCI a workflow.
var ErrRegionsNotSupportedOnCHASM = serviceerror.NewFailedPrecondition(ErrProviderNotSupportedOnCHASM.Error() + ": scaling groups with region IDs need the history's region")

const (
	// Today's workflow uses MaximumAttempts: 2 for InvokeWorker.
	maxInvokeAttempts = 2
	// Resizes for groups that serve nothing in the host region get the workflow's UpdateWorkerSetSize attempts.
	maxInactiveResizeAttempts = 2
	computeTaskGroup          = "wci-compute"
	// The workflow's InvokeWorker and UpdateWorkerSetSize activity timeouts, in place of the outbound default (11 s).
	computeTaskTimeout = 2 * time.Minute
	// The workflow's ValidateSpec activity timeout, per group here.
	validateGroupTaskTimeout = 15 * time.Second
)

var resizeBackoff = backoff.NewExponentialRetryPolicy(time.Second).WithMaximumInterval(time.Minute)

// retryable: transient provider failures back off and retry; anything the customer must fix fails.
func retryable(err error) bool {
	if errors.Is(err, ErrProviderNotSupportedOnCHASM) {
		return false
	}
	var pErr *compute.ProviderError
	if !errors.As(err, &pErr) {
		return true
	}
	switch pErr.Class {
	case compute.FailureRejected, compute.FailureNotFound, compute.FailureAccessDenied, compute.FailureInternal:
		return false
	default:
		return true
	}
}

// providerOutcome: the provider answered (or isn't supported on CHASM). Anything else is our infrastructure
// (transport, timeouts, an unreachable WCI process), which must never fail the customer's WCI or spec.
func providerOutcome(err error) bool {
	var pErr *compute.ProviderError
	return errors.As(err, &pErr) || errors.Is(err, ErrProviderNotSupportedOnCHASM)
}

// destinationDown reports transport and WCI-side failures to the breaker, which covers the namespace's provider; a
// provider's answer is about one resource, so the group's backoff handles it. The breaker unwraps it to saveErr.
func destinationDown(callErr, saveErr error) error {
	if callErr == nil || providerOutcome(callErr) || errors.Is(callErr, context.Canceled) {
		return saveErr
	}
	return queueserrors.NewDestinationDownError(callErr.Error(), saveErr)
}

func requestContext(ctx chasm.Context, w *WorkerControllerInstance) compute.RequestContext {
	return compute.RequestContext{
		NamespaceID:       ctx.NamespaceEntry().ID().String(),
		NamespaceName:     ctx.NamespaceEntry().Name().String(),
		DeploymentName:    w.DeploymentName,
		DeploymentBuildID: w.BuildId,
	}
}

// recordValidation updates the status and signals the version workflow, as the workflow does.
func (w *WorkerControllerInstance) recordValidation(ctx chasm.MutableContext, err error) {
	status := &workercontrollerpb.ValidationStatus{LastValidationTime: timestamppb.New(ctx.Now(w)), Result: workercontrollerpb.VALIDATION_RESULT_SUCCESS}
	if err != nil {
		status.Result = workercontrollerpb.VALIDATION_RESULT_FAILED
		status.ErrMessage = err.Error()
	}
	w.ValidationStatus = status
	ctx.AddTask(w, chasm.TaskAttributes{}, &workercontrollerpb.SignalVersionWorkflowTask{LastValidationTime: common.CloneProto(status.LastValidationTime)})
}

// startValidationRound sends each group's provider validation to the outbound queue, keyed by its destination.
func (w *WorkerControllerInstance) startValidationRound(ctx chasm.MutableContext, at *timestamppb.Timestamp) {
	round := &workercontrollerpb.ValidationRound{ValidationTime: common.CloneProto(at)}
	for _, id := range slices.Sorted(maps.Keys(w.ScalingGroupSpecs)) {
		g, ok := w.ScalingGroups[id].TryGet(ctx)
		if !ok {
			continue
		}
		round.PendingGroupIds = append(round.PendingGroupIds, id)
		ctx.AddTask(g, chasm.TaskAttributes{Destination: taskDestination(w.ScalingGroupSpecs[id])}, &workercontrollerpb.ValidateGroupTask{ValidationTime: common.CloneProto(at)})
	}
	if len(round.PendingGroupIds) == 0 {
		w.ValidationRound = nil
		recordOperation(metricsFor(ctx, w, ""), wcimetrics.OperationTypeValidateSpec, wcimetrics.ErrorTypeNone)
		w.recordValidation(ctx, nil)
		return
	}
	w.ValidationRound = round
}

func (w *WorkerControllerInstance) validationPending(groupID string, at *timestamppb.Timestamp) bool {
	r := w.ValidationRound
	return w.Status == workercontrollerpb.WCI_STATUS_RUNNING && r != nil && proto.Equal(r.GetValidationTime(), at) &&
		slices.Contains(r.GetPendingGroupIds(), groupID)
}

// recordGroupValidation takes one group's result; the last one records the WCI's status, as one ValidateSpec would.
func (w *WorkerControllerInstance) recordGroupValidation(ctx chasm.MutableContext, groupID string, err error, transient bool) {
	r := w.ValidationRound
	r.PendingGroupIds = slices.DeleteFunc(r.PendingGroupIds, func(id string) bool { return id == groupID })
	switch {
	case transient:
		r.Incomplete = true
	case err != nil && (r.FailureGroupId == "" || groupID < r.FailureGroupId):
		r.FailureGroupId = groupID
		r.Failure = fmt.Sprintf("%s: %s", groupID, err)
		r.FailureErrorType = string(computeErrorType(err))
	default:
	}
	if len(r.PendingGroupIds) > 0 {
		return
	}
	w.ValidationRound = nil
	h := metricsFor(ctx, w, "")
	switch {
	case r.Failure != "":
		recordOperation(h, wcimetrics.OperationTypeValidateSpec, wcimetrics.ErrorType(r.FailureErrorType))
		w.recordValidation(ctx, errors.New(r.Failure))
	case r.Incomplete:
		// Infrastructure failures aren't spec failures; keep the last status, as the workflow does.
	default:
		recordOperation(h, wcimetrics.OperationTypeValidateSpec, wcimetrics.ErrorTypeNone)
		w.recordValidation(ctx, nil)
	}
}
