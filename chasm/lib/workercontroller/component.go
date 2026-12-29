// Package wci is the CHASM archetype for a Worker Controller Instance.
package workercontroller

import (
	"bytes"
	"slices"
	"time"

	"github.com/google/uuid"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/server/chasm"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/worker_versioning"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	// ErrClosed: migrated to the workflow or deleted; callers fall back to the workflow backend.
	ErrClosed = serviceerror.NewFailedPrecondition("worker controller instance is closed")
	// ErrMigrationPending: retryable while migrating to the workflow backend. FailedPrecondition, so the history
	// client doesn't retry it past the router into a re-create; controllerclient returns it as Unavailable.
	ErrMigrationPending = serviceerror.NewFailedPrecondition("worker controller instance is migrating to the workflow backend")
	// ErrMigrationNotPending: Activate/Abort on a target that is no longer pending with that token.
	ErrMigrationNotPending = serviceerror.NewFailedPrecondition("worker controller instance migration is not pending")
	// errPendingInvisible: a pending migration target looks absent, so callers keep using the workflow.
	errPendingInvisible = serviceerror.NewNotFound("worker controller instance not found")

	errConflictTokenMismatch = serviceerror.NewFailedPrecondition("conflict token mismatch")
	// ErrClosedDuringUpdate: retryable through the router, which re-probes and finds the new owner; not by the
	// history client, whose retry would re-create over a WCI the workflow now owns. As ErrMigrationPending.
	ErrClosedDuringUpdate = serviceerror.NewFailedPrecondition("worker controller instance closed during the update")
	// errSpecChangedDuringUpdate: the update validated another spec. Unavailable, so the history client retries it
	// with a fresh read; the instance stays running, so a retry can only apply to it.
	errSpecChangedDuringUpdate = serviceerror.NewUnavailable("worker controller instance spec changed during the update")
)

var (
	_ chasm.RootComponent                              = (*WorkerControllerInstance)(nil)
	_ chasm.StateMachine[workercontrollerpb.WciStatus] = (*WorkerControllerInstance)(nil)
	_ chasm.VisibilityMemoProvider                     = (*WorkerControllerInstance)(nil)
	_ chasm.VisibilitySearchAttributesProvider         = (*WorkerControllerInstance)(nil)
)

const (
	statusSearchAttributeName = "WorkerControllerInstanceStatus"
	// StatusRunning is a running instance's status search attribute and described status.
	StatusRunning = "Running"
	// RunningListQuery lists only live instances. A migrating one is left out: its pending workflow
	// run is already listed by the workflow backend.
	RunningListQuery = statusSearchAttributeName + " = '" + StatusRunning + "'"
)

// Search attributes change only on transitions, validation and spec updates; per-poll state stays
// out, since every change is a visibility write.
var (
	StatusSearchAttribute           = chasm.NewSearchAttributeKeyword(statusSearchAttributeName, chasm.SearchAttributeFieldLowCardinalityKeyword01)
	ValidationStatusSearchAttribute = chasm.NewSearchAttributeKeyword("WCIValidationStatus", chasm.SearchAttributeFieldKeyword01)
	ComputeProvidersSearchAttribute = chasm.NewSearchAttributeKeywordList("WCIComputeProviders", chasm.SearchAttributeFieldKeywordList01)
	// Not the predefined TemporalWorkerDeployment*: CHASM components may not register reserved aliases.
	DeploymentNameSearchAttribute    = chasm.NewSearchAttributeKeyword("WorkerDeploymentName", chasm.SearchAttributeFieldKeyword02)
	DeploymentVersionSearchAttribute = chasm.NewSearchAttributeKeyword("WorkerDeploymentVersion", chasm.SearchAttributeFieldKeyword03)

	statusNames = map[workercontrollerpb.WciStatus]string{
		workercontrollerpb.WCI_STATUS_RUNNING:               StatusRunning,
		workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION:    "PendingActivation",
		workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW: "MigratingToWorkflow",
		workercontrollerpb.WCI_STATUS_MIGRATED:              "Migrated",
		workercontrollerpb.WCI_STATUS_DELETED:               "Deleted",
		workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED:     "MigrationAborted",
	}
	validationNames = map[workercontrollerpb.ValidationResult]string{
		workercontrollerpb.VALIDATION_RESULT_SUCCESS: string(iface.ValidationResultSuccess),
		workercontrollerpb.VALIDATION_RESULT_FAILED:  string(iface.ValidationResultFailed),
	}
)

// WorkerControllerInstance is the root component; the spec lives here, group runtime state on children.
type WorkerControllerInstance struct {
	chasm.UnimplementedComponent

	*workercontrollerpb.WorkerControllerInstanceState

	ScalingGroups chasm.Map[string, *ScalingGroup]
	Visibility    chasm.Field[*chasm.Visibility]
}

// NewWorkerControllerInstance creates a running instance with one ScalingGroup per spec entry.
func NewWorkerControllerInstance(
	ctx chasm.MutableContext,
	deploymentName string,
	buildID string,
	specs map[string]*workercontrollerpb.ScalingGroupSpec,
	validationInterval time.Duration,
) *WorkerControllerInstance {
	w := &WorkerControllerInstance{
		WorkerControllerInstanceState: &workercontrollerpb.WorkerControllerInstanceState{
			DeploymentName:    deploymentName,
			BuildId:           buildID,
			Status:            workercontrollerpb.WCI_STATUS_RUNNING,
			ScalingGroupSpecs: specs,
		},
		ScalingGroups: make(chasm.Map[string, *ScalingGroup], len(specs)),
		Visibility:    chasm.NewComponentField(ctx, chasm.NewVisibility(ctx)),
	}
	now := ctx.Now(w)
	w.CreateTime = timestamppb.New(now)
	w.recordSpecChange(ctx)
	for id := range specs {
		w.ScalingGroups[id] = chasm.NewComponentField(ctx, NewScalingGroup(id))
	}
	// Same first-poll delay as the workflow.
	w.armPollTimer(ctx, now.Add(maxPollInterval))
	w.armValidationTimer(ctx, now.Add(validationInterval))
	wcimetrics.InstanceCreated.With(metricsFor(ctx, w, "")).Record(1)
	return w
}

func (w *WorkerControllerInstance) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	switch w.Status {
	case workercontrollerpb.WCI_STATUS_MIGRATED, workercontrollerpb.WCI_STATUS_DELETED, workercontrollerpb.WCI_STATUS_MIGRATION_ABORTED:
		return chasm.LifecycleStateCompleted
	default:
		return chasm.LifecycleStateRunning
	}
}

func (w *WorkerControllerInstance) ContextMetadata(_ chasm.Context) map[string]string {
	return nil
}

// Terminate force-closes the instance as deleted.
func (w *WorkerControllerInstance) Terminate(
	_ chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	if w.LifecycleState(nil).IsClosed() {
		return chasm.TerminateComponentResponse{}, ErrClosed
	}
	w.Status = workercontrollerpb.WCI_STATUS_DELETED
	return chasm.TerminateComponentResponse{}, nil
}

func (w *WorkerControllerInstance) Memo(_ chasm.Context) proto.Message {
	return &workercontrollerpb.WorkerControllerInstanceMemo{
		DeploymentName: w.DeploymentName,
		BuildId:        w.BuildId,
		CreateTime:     w.CreateTime,
		LastUpdateTime: w.LastUpdateTime,
	}
}

func (w *WorkerControllerInstance) SearchAttributes(_ chasm.Context) []chasm.SearchAttributeKeyValue {
	version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: w.DeploymentName, BuildId: w.BuildId}
	out := []chasm.SearchAttributeKeyValue{
		StatusSearchAttribute.Value(statusNames[w.Status]),
		DeploymentNameSearchAttribute.Value(w.DeploymentName),
		DeploymentVersionSearchAttribute.Value(worker_versioning.ExternalWorkerDeploymentVersionToString(version)),
	}
	if result, ok := validationNames[w.GetValidationStatus().GetResult()]; ok {
		out = append(out, ValidationStatusSearchAttribute.Value(result))
	}
	var providers []string
	for _, group := range w.ScalingGroupSpecs {
		if p := group.GetCompute().GetProviderType(); p != "" && !slices.Contains(providers, p) {
			providers = append(providers, p)
		}
	}
	if len(providers) > 0 {
		slices.Sort(providers)
		out = append(out, ComputeProvidersSearchAttribute.Value(providers))
	}
	return out
}

func (w *WorkerControllerInstance) StateMachineState() workercontrollerpb.WciStatus {
	return w.Status
}

func (w *WorkerControllerInstance) SetStateMachineState(status workercontrollerpb.WciStatus) {
	w.Status = status
}

// CheckMutable maps the root status to the error a mutating request should return.
func (w *WorkerControllerInstance) CheckMutable() error {
	switch w.Status {
	case workercontrollerpb.WCI_STATUS_RUNNING:
		return nil
	case workercontrollerpb.WCI_STATUS_MIGRATING_TO_WORKFLOW:
		return ErrMigrationPending
	case workercontrollerpb.WCI_STATUS_PENDING_ACTIVATION:
		return errPendingInvisible
	default:
		return ErrClosed
	}
}

// hostRegionFn is the region this history serves: the StaticConfig's when supplied, else HostRegion.
func hostRegionFn(sc *wciconfig.StaticConfig, dc *dynamicconfig.Collection) dynamicconfig.StringPropertyFn {
	if sc != nil {
		region := sc.RegionID
		return func() string { return region }
	}
	if dc == nil {
		return func() string { return "" }
	}
	return HostRegion.Get(dc)
}

// recordSpecChange mints a random token so tokens from a deleted run never match its successor; CHASM mutations aren't replayed.
func (w *WorkerControllerInstance) recordSpecChange(ctx chasm.Context) {
	w.ConflictToken = []byte(uuid.NewString())
	w.LastUpdateTime = timestamppb.New(ctx.Now(w))
}

// checkConflictToken under the lock: two updates holding the same token can both pass the pre-read check.
func (w *WorkerControllerInstance) checkConflictToken(token []byte) error {
	if len(token) > 0 && !bytes.Equal(token, w.ConflictToken) {
		return errConflictTokenMismatch
	}
	return nil
}

// maxPollInterval is also the first-poll delay and the overdue margin; a var only so multi-cluster tests can
// shorten it (SetMaxPollIntervalForTest).
var maxPollInterval = 5 * time.Minute

func (w *WorkerControllerInstance) armPollTimer(ctx chasm.MutableContext, at time.Time) {
	w.NextPollTime = timestamppb.New(at)
	ctx.AddTask(w, chasm.TaskAttributes{ScheduledTime: at}, &workercontrollerpb.MetricsPollTimerTask{PollTime: common.CloneProto(w.NextPollTime)})
}

// armValidationTimer schedules the next periodic validation; the new next_validation_time invalidates any older one.
func (w *WorkerControllerInstance) armValidationTimer(ctx chasm.MutableContext, at time.Time) {
	w.NextValidationTime = timestamppb.New(at)
	ctx.AddTask(w, chasm.TaskAttributes{ScheduledTime: at}, &workercontrollerpb.ValidateSpecTask{ValidationTime: common.CloneProto(w.NextValidationTime)})
}
