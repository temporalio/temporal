package workercontroller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	wciconfig "go.temporal.io/auto-scaled-workers/wci/client"
	"go.temporal.io/auto-scaled-workers/wci/compute"
	wcimetrics "go.temporal.io/auto-scaled-workers/wci/metrics"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	scalingalgorithm "go.temporal.io/auto-scaled-workers/wci/workflow/scaling_algorithm"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/chasmtest"
	workercontrollerpb "go.temporal.io/server/chasm/lib/workercontroller/gen/workercontrollerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/sdk"
	queueserrors "go.temporal.io/server/service/history/queues/errors"
	historytasks "go.temporal.io/server/service/history/tasks"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	testNamespaceID = "ns-id"
	testInstanceID  = "temporal-sys-worker-controller-instance:dep:build"
)

type fakeCompute struct {
	mu         sync.Mutex
	calls      []string
	sizes      []int32
	requestIDs []string
	callErr    error
	// Per-group ValidateSpec errors, by the only group a per-group validation sends; callErr otherwise.
	validateErrs map[string]error
	// Provider types run in history and served by the WCI process.
	inProcess, remote []string
	// onResize runs inside UpdateWorkerSetSize, i.e. while the resize task holds no lock.
	onResize func()
	// onValidate runs inside ValidateSpec, i.e. while an update holds no lock.
	onValidate func()
	// Group IDs the last ValidateSpec saw.
	validated []string
}

func (f *fakeCompute) LaunchStrategy(_, providerType string) (compute.LaunchStrategy, bool) {
	switch providerType {
	case "test-invoke":
		return compute.LaunchStrategyInvoke, true
	case "test-worker-set":
		return compute.LaunchStrategyWorkerSet, true
	}
	return "", false
}

func (f *fakeCompute) ComputePath(namespaceName, providerType string) string {
	switch {
	case slices.Contains(f.inProcess, providerType):
		return wcimetrics.ComputePathInProcess
	case slices.Contains(f.remote, providerType):
		return wcimetrics.ComputePathRemote
	}
	return ""
}

func (f *fakeCompute) Supports(namespaceName, providerType string) bool {
	return slices.Contains(f.inProcess, providerType) || slices.Contains(f.remote, providerType)
}

func (f *fakeCompute) record(call string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
	return f.callErr
}

func (f *fakeCompute) ValidateSpec(_ context.Context, _ compute.RequestContext, spec *iface.WorkerControllerInstanceSpec) error {
	f.mu.Lock()
	f.validated = slices.Sorted(maps.Keys(spec.ScalingGroupSpecs))
	f.mu.Unlock()
	if f.onValidate != nil {
		f.onValidate()
	}
	err := f.record("validate")
	if len(spec.ScalingGroupSpecs) == 1 {
		for id := range spec.ScalingGroupSpecs {
			if e, ok := f.validateErrs[id]; ok {
				return e
			}
		}
	}
	return err
}

func (f *fakeCompute) InvokeWorker(_ context.Context, _ compute.RequestContext, _ *iface.ComputeProviderSpec, requestID string) error {
	f.mu.Lock()
	f.requestIDs = append(f.requestIDs, requestID)
	f.mu.Unlock()
	return f.record("invoke")
}

func (f *fakeCompute) UpdateWorkerSetSize(_ context.Context, _ compute.RequestContext, _ *iface.ComputeProviderSpec, size int32) error {
	f.mu.Lock()
	f.sizes = append(f.sizes, size)
	f.mu.Unlock()
	if f.onResize != nil {
		f.onResize()
	}
	return f.record("resize")
}

type fakeFrontend struct {
	workflowservice.WorkflowServiceClient
	resp *workflowservice.DescribeWorkerDeploymentVersionResponse
	// failNext fails that many Describes.
	failNext int
	// onDescribe runs while the fetch is outside the lock, before its write-back.
	onDescribe func()
}

func (f *fakeFrontend) DescribeWorkerDeploymentVersion(context.Context, *workflowservice.DescribeWorkerDeploymentVersionRequest, ...grpc.CallOption) (*workflowservice.DescribeWorkerDeploymentVersionResponse, error) {
	if f.onDescribe != nil {
		f.onDescribe()
	}
	if f.failNext > 0 {
		f.failNext--
		return nil, serviceerror.NewUnavailable("frontend down")
	}
	if f.resp == nil {
		return &workflowservice.DescribeWorkerDeploymentVersionResponse{}, nil
	}
	return f.resp, nil
}

type fakeHistory struct {
	historyservice.HistoryServiceClient

	startErr error
	starts   []*historyservice.StartWorkflowExecutionRequest
	// Activation outcome: nil accepts; updateErr is returned as the call error.
	rejectActivation *failurepb.Failure
	rejectAbort      *failurepb.Failure
	updateErr        error
	updates          []*updatepb.Request
	// onUpdate runs while the migrate task waits on the update, outside the lock.
	onUpdate func()
}

func (f *fakeHistory) UpdateWorkflowExecution(_ context.Context, req *historyservice.UpdateWorkflowExecutionRequest, _ ...grpc.CallOption) (*historyservice.UpdateWorkflowExecutionResponse, error) {
	f.updates = append(f.updates, req.GetRequest().GetRequest())
	if f.onUpdate != nil {
		f.onUpdate()
	}
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	outcome := &updatepb.Outcome{Value: &updatepb.Outcome_Success{}}
	if f.rejectActivation != nil && req.GetRequest().GetRequest().GetInput().GetName() == iface.UpdateActivateMigration {
		outcome = &updatepb.Outcome{Value: &updatepb.Outcome_Failure{Failure: f.rejectActivation}}
	}
	if f.rejectAbort != nil && req.GetRequest().GetRequest().GetInput().GetName() == iface.UpdateAbortMigration {
		outcome = &updatepb.Outcome{Value: &updatepb.Outcome_Failure{Failure: f.rejectAbort}}
	}
	return &historyservice.UpdateWorkflowExecutionResponse{Response: &workflowservice.UpdateWorkflowExecutionResponse{Outcome: outcome}}, nil
}

func (f *fakeHistory) StartWorkflowExecution(_ context.Context, req *historyservice.StartWorkflowExecutionRequest, _ ...grpc.CallOption) (*historyservice.StartWorkflowExecutionResponse, error) {
	f.starts = append(f.starts, req)
	return &historyservice.StartWorkflowExecutionResponse{}, f.startErr
}

func (*fakeHistory) SignalWorkflowExecution(context.Context, *historyservice.SignalWorkflowExecutionRequest, ...grpc.CallOption) (*historyservice.SignalWorkflowExecutionResponse, error) {
	return &historyservice.SignalWorkflowExecutionResponse{}, nil
}

type e2e struct {
	ctx      context.Context
	engine   *chasmtest.Engine
	handler  *handler
	compute  *fakeCompute
	frontend *fakeFrontend
	lib      *Library
	history  *fakeHistory
	metrics  *metricstest.CaptureHandler
	clock    *clock.EventTimeSource
	registry *chasm.Registry
}

// e2eHandover builds the handover task handlers; the handover tests set it.
var e2eHandover = func(*fakeHistory, *dynamicconfig.Collection, *metricstest.CaptureHandler, *wciconfig.StaticConfig) HandoverTaskHandlers {
	return HandoverTaskHandlers{}
}

// e2eMoveHandover points the handover handlers at a host region; the handover tests set it.
var e2eMoveHandover = func(*e2e, func() string) {}

func newE2E(t *testing.T, script fakeAlgo) *e2e {
	t.Helper()
	return newE2EInRegion(t, script, "")
}

// newE2EInRegion wires the handlers with the history's host region.
func newE2EInRegion(t *testing.T, script fakeAlgo, region string) *e2e {
	t.Helper()
	return newE2EWithConfig(t, script, region, nil)
}

// newE2EWithConfig also takes dynamic config settings.
func newE2EWithConfig(t *testing.T, script fakeAlgo, region string, settings dynamicconfig.StaticClient) *e2e {
	t.Helper()
	dc := dynamicconfig.NewNoopCollection()
	if settings != nil {
		dc = dynamicconfig.NewCollection(settings, log.NewNoopLogger())
	}
	*fake = script
	staticConfig := &wciconfig.StaticConfig{RegionID: region}

	registry := namespace.NewMockRegistry(gomock.NewController(t))
	registry.EXPECT().GetNamespaceName(gomock.Any()).Return(namespace.Name("ns"), nil).AnyTimes()

	// The test providers run in history for these tests only; nothing runs there by default.
	computeClient := &fakeCompute{inProcess: []string{"test-invoke", "test-worker-set"}}
	frontend := &fakeFrontend{}
	metricsHandler := metricstest.NewCaptureHandler()
	h := newHandler(HandlerOptions{
		ComputeClient:     computeClient,
		FrontendClient:    frontend,
		NamespaceRegistry: registry,
		Logger:            log.NewNoopLogger(),
		MetricsHandler:    metricsHandler,
		StaticConfig:      staticConfig,
		DynamicConfig:     dc,
	})
	snapshotOpts := SnapshotTaskHandlerOptions{FrontendClient: frontend, Logger: log.NewNoopLogger(), MetricsHandler: metricsHandler, StaticConfig: staticConfig, DynamicConfig: dc}
	history := &fakeHistory{}
	computeOpts := ComputeTaskHandlerOptions{ComputeClient: computeClient, HistoryClient: history, Logger: log.NewNoopLogger(), StaticConfig: staticConfig, DynamicConfig: dc}
	lib := NewLibrary(h,
		NewMetricsPollTimerTaskHandler(snapshotOpts), NewDeferredDecisionTaskHandler(snapshotOpts),
		NewResizeTaskHandler(computeOpts), NewInvokeTaskHandler(computeOpts),
		NewValidateSpecTaskHandler(computeOpts), NewValidateGroupTaskHandler(computeOpts), NewSignalVersionWorkflowTaskHandler(computeOpts),
		e2eHandover(history, dc, metricsHandler, staticConfig))

	chasmRegistry := chasm.NewRegistry(log.NewTestLogger())
	require.NoError(t, chasmRegistry.Register(&chasm.CoreLibrary{}))
	require.NoError(t, chasmRegistry.Register(lib))
	ts := clock.NewEventTimeSource()
	ts.Update(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	engine := chasmtest.NewEngine(t, chasmRegistry, chasmtest.WithMetricsHandler(metricsHandler), chasmtest.WithTimeSource(ts))
	return &e2e{ctx: chasm.NewEngineContext(context.Background(), engine), engine: engine, handler: h, compute: computeClient, frontend: frontend, lib: lib, history: history, metrics: metricsHandler, clock: ts, registry: chasmRegistry}
}

func groupUpsert(provider string) map[string]*workercontrollerpb.ScalingGroupSpecUpdate {
	return map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"g": {Spec: &workercontrollerpb.ScalingGroupSpec{
		TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
		Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: provider},
	}}}
}

func typedGroupUpsert(id string, taskType enumspb.TaskQueueType) map[string]*workercontrollerpb.ScalingGroupSpecUpdate {
	return map[string]*workercontrollerpb.ScalingGroupSpecUpdate{id: {Spec: &workercontrollerpb.ScalingGroupSpec{
		TaskTypes: []enumspb.TaskQueueType{taskType},
		Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"},
	}}}
}

func (e *e2e) update(upserts map[string]*workercontrollerpb.ScalingGroupSpecUpdate, remove ...string) (*workercontrollerpb.UpdateWorkerControllerInstanceResponse, error) {
	return e.handler.UpdateWorkerControllerInstance(e.ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID, DeploymentName: "dep", BuildId: "build",
		Identity: "me", UpsertScalingGroups: upserts, RemoveScalingGroups: remove,
	})
}

func (e *e2e) describe() (*workercontrollerpb.DescribeWorkerControllerInstanceResponse, error) {
	return e.handler.DescribeWorkerControllerInstance(e.ctx, &workercontrollerpb.DescribeWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
}

func (e *e2e) recordTaskAdd() error {
	_, err := e.handler.RecordTaskAdd(e.ctx, &workercontrollerpb.RecordTaskAddRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID,
		Event: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW},
	})
	return err
}

// live returns the engine's root and group "g".
func (e *e2e) live(t *testing.T) (*WorkerControllerInstance, *ScalingGroup) {
	t.Helper()
	type out struct {
		w *WorkerControllerInstance
		g *ScalingGroup
	}
	o, err := chasm.ReadComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (out, error) {
		g, _ := w.ScalingGroups["g"].TryGet(cctx)
		return out{w: w, g: g}, nil
	}, nil)
	require.NoError(t, err)
	return o.w, o.g
}

func TestE2E_CreateRegistersAndDescribes(t *testing.T) {
	e := newE2E(t, fakeAlgo{regActions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(1))}}})

	resp, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.Contains(t, resp.GetScalingGroupSpecs(), "g")
	require.Equal(t, []string{"validate", "resize"}, e.compute.calls, "validated, then sized up to register task queues")

	desc, err := e.describe()
	require.NoError(t, err)
	require.Equal(t, "dep", desc.GetDeploymentName())
	require.Equal(t, workercontrollerpb.VALIDATION_RESULT_SUCCESS, desc.GetValidationStatus().GetResult())
	require.Equal(t, StatusRunning, desc.GetStatus())

	_, g := e.live(t)
	require.EqualValues(t, 1, g.AppliedSize, "the registration size is recorded on the group")
}

func TestE2E_RegistrationSkippedWhenQueuesRegistered(t *testing.T) {
	e := newE2E(t, fakeAlgo{regActions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeInvokeWorker}}})
	e.frontend.resp = &workflowservice.DescribeWorkerDeploymentVersionResponse{
		VersionTaskQueues: []*workflowservice.DescribeWorkerDeploymentVersionResponse_VersionTaskQueue{{Type: enumspb.TASK_QUEUE_TYPE_WORKFLOW}},
	}
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.Equal(t, []string{"validate"}, e.compute.calls)
}

func TestE2E_InvalidUpdateWritesNothing(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	e.compute.callErr = compute.NewProviderError(compute.FailureRejected, errors.New("bad provider config"))
	_, err := e.update(groupUpsert("test-invoke"))
	var invalid *serviceerror.InvalidArgument
	require.ErrorAs(t, err, &invalid)

	_, err = e.describe()
	var notFound *serviceerror.NotFound
	require.ErrorAs(t, err, &notFound)
}

// The workflow's updates series: one per update or dry run by outcome; only rejected specs are failures.
func TestE2E_UpdatesSeries(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	capture := e.metrics.StartCapture()
	defer e.metrics.StopCapture(capture)
	updates := func() []string {
		var out []string
		for _, r := range capture.Snapshot()[wcimetrics.Updates.Name()] {
			out = append(out, r.Tags[wcimetrics.UpdateTypeTagName]+"/"+r.Tags[wcimetrics.ErrorTypeTagName])
			require.Equal(t, "dep", r.Tags[wcimetrics.WorkerDeploymentNameTag])
			require.Equal(t, wcimetrics.ComputeProviderNone, r.Tags[wcimetrics.ComputeProviderTag])
		}
		return out
	}

	_, err := e.update(groupUpsert("aws-lambda"))
	require.ErrorIs(t, err, ErrProviderNotSupportedOnCHASM)
	require.Empty(t, updates(), "an unsupported provider moves to the workflow, so it isn't a rejected spec")

	_, err = e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	e.compute.callErr = compute.NewProviderError(compute.FailureRejected, errors.New("bad provider config"))
	change := groupUpsert("test-invoke")
	change["g"].UpdateMask = []string{"provider"}
	_, err = e.update(change)
	require.Error(t, err)
	bad := groupUpsert("test-invoke")
	bad["g"].UpdateMask = []string{"no_such_field"}
	_, err = e.update(bad)
	require.Error(t, err)
	_, err = e.handler.ValidateWorkerControllerInstanceSpec(e.ctx, &workercontrollerpb.ValidateWorkerControllerInstanceSpecRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID, UpsertScalingGroups: change,
	})
	require.Error(t, err)

	require.Equal(t, []string{
		"update_instance/none",
		"update_instance/invalid_spec",
		"update_instance/build_updated_spec_failure",
		"validate_spec/invalid_spec",
	}, updates())
}

func TestE2E_UnsupportedProviderStaysWorkflow(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("aws-lambda"))
	require.ErrorIs(t, err, ErrProviderNotSupportedOnCHASM)
}

// An existing CHASM WCI can't switch to a provider CHASM can't run: the update fails and the spec stays.
func TestE2E_UnsupportedProviderUpdateKeepsSpec(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	change := groupUpsert("aws-lambda")
	change["g"].UpdateMask = []string{"provider"}
	_, err = e.update(change)
	require.ErrorIs(t, err, ErrProviderNotSupportedOnCHASM)
	w, _ := e.live(t)
	require.Equal(t, "test-invoke", w.ScalingGroupSpecs["g"].GetCompute().GetProviderType())
	require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status)
}

// Without a host region, region IDs could never match here, so the WCI stays a workflow.
func TestE2E_RegionScopedSpecsStayWorkflowsWithoutHostRegion(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	regional := groupUpsert("test-invoke")
	regional["g"].Spec.RegionIds = []string{"us-east-1"}

	_, err := e.update(regional)
	require.ErrorIs(t, err, ErrRegionsNotSupportedOnCHASM)
	require.Empty(t, e.compute.calls, "rejected before any provider call")

	var notFound *serviceerror.NotFound
	_, err = e.describe()
	require.ErrorAs(t, err, &notFound, "nothing was created")
}

func regionalUpserts(east, west string) map[string]*workercontrollerpb.ScalingGroupSpecUpdate {
	out := map[string]*workercontrollerpb.ScalingGroupSpecUpdate{}
	for id, region := range map[string]string{"east": east, "west": west} {
		out[id] = &workercontrollerpb.ScalingGroupSpecUpdate{Spec: &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW},
			RegionIds: []string{region},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"},
		}}
	}
	return out
}

func TestE2E_RegionScopedSpecsOnCHASM(t *testing.T) {
	const east, west = "aws-us-east-1", "aws-us-west-2"
	t.Run("create", func(t *testing.T) {
		e := newE2EInRegion(t, fakeAlgo{}, east)
		_, err := e.update(regionalUpserts(east, west))
		require.NoError(t, err)
		resp, err := e.describe()
		require.NoError(t, err)
		require.Equal(t, []string{east}, resp.GetScalingGroupSpecs()["east"].GetRegionIds())

		fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(3))}}
		require.NoError(t, e.recordTaskAdd())
		require.Equal(t, []string{"wci/test-invoke/" + east}, e.destinations(t, "resize"), "only the host region's group scales")
	})
}

func TestE2E_SharedWorkerSetRejected(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	e.compute.remote = []string{"gcp-cloud-run"}
	upserts := map[string]*workercontrollerpb.ScalingGroupSpecUpdate{}
	for id, spec := range sharedWorkerSetSpecs(t) {
		upserts[id] = &workercontrollerpb.ScalingGroupSpecUpdate{Spec: spec}
	}

	var invalid *serviceerror.InvalidArgument
	_, err := e.update(upserts)
	require.ErrorAs(t, err, &invalid)
	require.ErrorContains(t, err, "both resize gcp-cloud-run worker set p/r/pool")
	require.Empty(t, e.compute.calls, "rejected before any provider call")
}

// sharedWorkerSetSpecs gives two groups that resize the same Cloud Run worker pool.
func sharedWorkerSetSpecs(t *testing.T) map[string]*workercontrollerpb.ScalingGroupSpec {
	t.Helper()
	pool, err := sdk.PreferProtoDataConverter.ToPayload(map[string]string{"project": "p", "region": "r", "worker_pool": "pool"})
	require.NoError(t, err)
	specs := map[string]*workercontrollerpb.ScalingGroupSpec{}
	for id, taskType := range map[string]enumspb.TaskQueueType{"g": enumspb.TASK_QUEUE_TYPE_WORKFLOW, "h": enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
		specs[id] = &workercontrollerpb.ScalingGroupSpec{
			TaskTypes: []enumspb.TaskQueueType{taskType},
			Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: "gcp-cloud-run", Config: pool},
		}
	}
	return specs
}

func TestE2E_UpdateValidatesOnlyChangedCompute(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.Equal(t, []string{"g"}, e.compute.validated)

	added := map[string]*workercontrollerpb.ScalingGroupSpecUpdate{"h": {Spec: &workercontrollerpb.ScalingGroupSpec{
		TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_ACTIVITY},
		Compute:   &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"},
	}}}
	_, err = e.update(added)
	require.NoError(t, err)
	require.Equal(t, []string{"h"}, e.compute.validated, "g's compute is unchanged")

	_, err = e.handler.ValidateWorkerControllerInstanceSpec(e.ctx, &workercontrollerpb.ValidateWorkerControllerInstanceSpecRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
	require.NoError(t, err)
	require.Equal(t, []string{"g", "h"}, e.compute.validated, "a request without changes validates every group")
}

func TestE2E_RemoteProviderRunsOnCHASM(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	e.compute.remote = []string{"aws-lambda"}

	_, err := e.update(groupUpsert("aws-lambda"))
	require.NoError(t, err, "served by the WCI process, so it no longer stays a workflow")
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status)
	require.Contains(t, e.compute.calls, "validate", "the provider config is validated through the compute service")
	require.NoError(t, e.recordTaskAdd(), "task-adds reach the CHASM instance")
}

func TestE2E_TaskAddThenResizeEndToEnd(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))}}
	require.NoError(t, e.recordTaskAdd())
	_, g := e.live(t)
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status)

	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{Destination: "test-invoke"}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
	require.NoError(t, err)
	require.False(t, dropped)

	_, g = e.live(t)
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_IDLE, g.Status)
	require.EqualValues(t, 4, g.AppliedSize)
	require.Equal(t, []int32{4}, e.compute.sizes)
}

// A regional group's retried invokes and resizes keep their region's breaker key.
func TestE2E_RegionalDestinationsSurviveRetries(t *testing.T) {
	const east = "aws-us-east-1"
	want := "wci/test-invoke/" + east
	transient := compute.NewProviderError(compute.FailureUnavailable, errors.New("down"))
	setup := func(t *testing.T, action scalingalgorithm.ScalingAction) (*e2e, *ScalingGroup) {
		e := newE2EInRegion(t, fakeAlgo{}, east)
		_, err := e.update(groupUpsert("test-invoke"))
		require.NoError(t, err)
		// The handler rejects regional specs; scope the group directly.
		_, _, err = chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, _ chasm.MutableContext, _ any) (struct{}, error) {
			w.ScalingGroupSpecs["g"].RegionIds = []string{east}
			return struct{}{}, nil
		}, nil)
		require.NoError(t, err)
		fake.actions = []scalingalgorithm.ScalingAction{action}
		require.NoError(t, e.recordTaskAdd())
		e.compute.callErr = transient
		_, g := e.live(t)
		return e, g
	}

	t.Run("invoke", func(t *testing.T) {
		e, g := setup(t, scalingalgorithm.ScalingAction{Action: scalingalgorithm.ActionTypeInvokeWorker})
		_, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.InvokeTask](e.lib.InvokeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.InvokeTask{RequestId: g.InflightInvokeId, Attempt: g.InflightInvokeAttempt})
		requireProviderAnswerSaved(t, err)
		_, g = e.live(t)
		_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.InvokeBackoffTask](&InvokeBackoffTaskHandler{}), chasm.TaskAttributes{}, &workercontrollerpb.InvokeBackoffTask{RequestId: g.InflightInvokeId, Attempt: g.InflightInvokeAttempt})
		require.NoError(t, err)
		require.Equal(t, []string{want, want}, e.destinations(t, "invoke"), "first attempt and its retry after backoff")
	})
	t.Run("resize_after_backoff", func(t *testing.T) {
		e, g := setup(t, scalingalgorithm.ScalingAction{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))})
		_, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
		requireProviderAnswerSaved(t, err)
		_, g = e.live(t)
		require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, g.Status)
		_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ScalingGroupBackoffTask](&ScalingGroupBackoffTaskHandler{}), chasm.TaskAttributes{ScheduledTime: g.NextAttemptTime.AsTime()}, &workercontrollerpb.ScalingGroupBackoffTask{Attempt: g.Attempt})
		require.NoError(t, err)
		require.Equal(t, []string{want, want}, e.destinations(t, "resize"), "first attempt and the one after backoff")
	})
}

// A resize for a group that serves nothing in the host region gets the workflow's two attempts, e.g. one
// carried over a failover whose old region is down; a group serving here keeps retrying.
func TestE2E_ResizeOutsideHostRegionGivesUp(t *testing.T) {
	const east, west = "aws-us-east-1", "aws-us-west-2"
	for _, tc := range []struct {
		name     string
		failover bool
		want     workercontrollerpb.ScalingGroupStatus
	}{
		{name: "carried_over", failover: true, want: workercontrollerpb.SCALING_GROUP_STATUS_IDLE},
		{name: "serves_here", want: workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2EInRegion(t, fakeAlgo{}, east)
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
			_, _, err = chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, _ chasm.MutableContext, _ any) (struct{}, error) {
				w.ScalingGroupSpecs["g"].RegionIds = []string{east}
				return struct{}{}, nil
			}, nil)
			require.NoError(t, err)
			fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))}}
			require.NoError(t, e.recordTaskAdd())
			if tc.failover {
				e.moveTo(west)
			}
			e.compute.callErr = compute.NewProviderError(compute.FailureUnavailable, errors.New("down"))

			runResize := func() {
				_, g := e.live(t)
				_, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
				requireProviderAnswerSaved(t, err)
			}
			runResize()
			_, g := e.live(t)
			require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, g.Status, "the first failure backs off either way")
			_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ScalingGroupBackoffTask](&ScalingGroupBackoffTaskHandler{}), chasm.TaskAttributes{ScheduledTime: g.NextAttemptTime.AsTime()}, &workercontrollerpb.ScalingGroupBackoffTask{Attempt: g.Attempt})
			require.NoError(t, err)
			runResize()

			w, g := e.live(t)
			require.Equal(t, tc.want, g.Status)
			require.NotEqual(t, workercontrollerpb.VALIDATION_RESULT_FAILED, w.GetValidationStatus().GetResult(), "a region that may be down isn't the customer's error")
			require.Len(t, e.compute.sizes, 2)
		})
	}
}

// After a failover the first poll hands scaling to the new region's group, and the old region's group is
// scaled down and starts fresh, as the workflow's PullStats does; failing back mirrors it.
func TestE2E_FailoverSwapsTheActiveRegionsGroup(t *testing.T) {
	const east, west = "aws-us-east-1", "aws-us-west-2"
	e := newE2EInRegion(t, fakeAlgo{}, east)
	_, err := e.update(map[string]*workercontrollerpb.ScalingGroupSpecUpdate{
		"east": {Spec: &workercontrollerpb.ScalingGroupSpec{TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW}, Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"}}},
		"west": {Spec: &workercontrollerpb.ScalingGroupSpec{TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_ACTIVITY}, Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"}}},
	})
	require.NoError(t, err)
	// The handler rejects regional specs; scope both groups to WORKFLOW in their own region directly.
	_, _, err = chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, _ chasm.MutableContext, _ any) (struct{}, error) {
		for id, region := range map[string]string{"east": east, "west": west} {
			w.ScalingGroupSpecs[id].RegionIds = []string{region}
			w.ScalingGroupSpecs[id].TaskTypes = []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW}
		}
		return struct{}{}, nil
	}, nil)
	require.NoError(t, err)
	fake.status = iface.ScalingAlgorithmStatus{"active": true}
	fake.inactive = &scalingalgorithm.MetricsPollResponse{Actions: []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(0))}}}

	groups := func() map[string]*ScalingGroup {
		out := map[string]*ScalingGroup{}
		for _, id := range []string{"east", "west"} {
			g, err := chasm.ReadComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (*ScalingGroup, error) {
				g, _ := w.ScalingGroups[id].TryGet(cctx)
				return g, nil
			}, nil)
			require.NoError(t, err)
			out[id] = g
		}
		return out
	}
	poll := func(active, inactive string) {
		t.Helper()
		require.False(t, e.poll(t))
		g := groups()
		require.NotNil(t, g[active].AlgorithmStatus, "%s scales here", active)
		require.Nil(t, g[inactive].AlgorithmStatus, "%s starts fresh", inactive)
		require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g[inactive].Status, "%s is scaled down", inactive)
		require.EqualValues(t, 0, g[inactive].DesiredSize)
	}

	poll("east", "west")
	e.moveTo(west)
	poll("west", "east")
	e.moveTo(east)
	poll("east", "west")
}

// Off by default: CHASM emissions carry no backend tag unless workercontroller.metrics.tags asks.
func TestE2E_BackendTagOffByDefault(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	capture := e.metrics.StartCapture()
	defer e.metrics.StopCapture(capture)

	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NoError(t, e.recordTaskAdd())
	snap := capture.Snapshot()
	require.NotEmpty(t, snap[wcimetrics.Signals.Name()])
	for name, recs := range snap {
		for _, r := range recs {
			require.NotContains(t, r.Tags, wcimetrics.BackendTagName, name)
		}
	}
}

func TestE2E_EmitsWorkflowMetricsTaggedCHASM(t *testing.T) {
	e := newE2EWithConfig(t, fakeAlgo{}, "", dynamicconfig.StaticClient{
		wciconfig.WorkerControllerMetricTags.Key(): map[string]any{"IncludeBackendTag": true},
	})
	capture := e.metrics.StartCapture()
	defer e.metrics.StopCapture(capture)

	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))}, {Action: scalingalgorithm.ActionTypeInvokeWorker}}
	require.NoError(t, e.recordTaskAdd())
	_, g := e.live(t)
	_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{Destination: "test-invoke"}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
	require.NoError(t, err)

	snap := capture.Snapshot()
	for _, name := range []string{
		wcimetrics.InstanceCreated.Name(), wcimetrics.Signals.Name(), wcimetrics.ScaleUpCount.Name(),
		wcimetrics.Operations.Name(), wcimetrics.TargetWorkerCount.Name(),
		wcimetrics.ScalingActionProcessingLatency.Name(),
	} {
		require.NotEmpty(t, snap[name], name)
		for _, r := range snap[name] {
			require.Equal(t, backendCHASM, r.Tags[wcimetrics.BackendTagName], name)
		}
	}
	require.Equal(t, "test-invoke", snap[wcimetrics.ScaleUpCount.Name()][0].Tags[wcimetrics.ComputeProviderTag])
	require.Equal(t, "dep", snap[wcimetrics.ScaleUpCount.Name()][0].Tags[wcimetrics.WorkerDeploymentNameTag])
	require.InDelta(t, 4.0, snap[wcimetrics.TargetWorkerCount.Name()][0].Value, 0)
	require.Equal(t, wcimetrics.PathTaskAdd, snap[wcimetrics.ScalingActionProcessingLatency.Name()][0].Tags[wcimetrics.PathTagName])
	resize := snap[wcimetrics.Operations.Name()][0]
	require.Equal(t, wcimetrics.OperationTypeUpdateWorkerSetSize, resize.Tags[wcimetrics.OperationTagName])
	require.Equal(t, string(wcimetrics.ErrorTypeNone), resize.Tags[wcimetrics.ErrorTypeTagName])
}

func TestE2E_InvokeTaskPassesItsRequestID(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeInvokeWorker}}
	require.NoError(t, e.recordTaskAdd())
	_, g := e.live(t)
	// Copied: finishing the invoke resets the live group's in-flight ID.
	requestID, attempt := g.InflightInvokeId, g.InflightInvokeAttempt
	require.NotZero(t, requestID)

	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.InvokeTask](e.lib.InvokeTaskHandler), chasm.TaskAttributes{Destination: "test-invoke"}, &workercontrollerpb.InvokeTask{RequestId: requestID, Attempt: attempt})
	require.NoError(t, err)
	require.False(t, dropped)
	require.Equal(t, []string{strconv.FormatInt(requestID, 10)}, e.compute.requestIDs, "the provider can de-duplicate retries on it")
}

func TestE2E_PollTimerRunsPoll(t *testing.T) {
	next := 2 * minPollInterval
	e := newE2E(t, fakeAlgo{nextPoll: &next})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	e.frontend.resp = &workflowservice.DescribeWorkerDeploymentVersionResponse{
		VersionTaskQueues: []*workflowservice.DescribeWorkerDeploymentVersionResponse_VersionTaskQueue{
			{Type: enumspb.TASK_QUEUE_TYPE_WORKFLOW, Stats: &taskqueuepb.TaskQueueStats{ApproximateBacklogCount: 5}},
		},
	}

	require.False(t, e.poll(t))

	require.EqualValues(t, 5, fake.seen.Workflow.LastBacklogCount)
	w, _ := e.live(t)
	require.Equal(t, e.clock.Now().Add(next), w.NextPollTime.AsTime(), "the poll re-armed the timer")
}

// poll fires the poll timer at next_poll_time.
func (e *e2e) poll(t *testing.T) bool {
	t.Helper()
	w, _ := e.live(t)
	// The queue fires a timer at or after its scheduled time.
	e.clock.Update(w.NextPollTime.AsTime())
	return e.pollAt(t, w.NextPollTime)
}

// pollAt runs a poll timer armed for pollTime and reports whether it was dropped as stale.
func (e *e2e) pollAt(t *testing.T, pollTime *timestamppb.Timestamp) bool {
	t.Helper()
	w, _ := e.live(t)
	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, w, chasm.SideEffectTaskHandler[*WorkerControllerInstance, *workercontrollerpb.MetricsPollTimerTask](e.lib.MetricsPollTimerTaskHandler), chasm.TaskAttributes{ScheduledTime: pollTime.AsTime()}, &workercontrollerpb.MetricsPollTimerTask{PollTime: pollTime})
	require.NoError(t, err)
	return dropped
}

// An overdue poll timer is re-armed and counted by whatever finds it; a WCI with no task-adds is found by its
// periodic validation.
func TestE2E_PollTimerHealIsCounted(t *testing.T) {
	healed := func(e *e2e, capture *metricstest.Capture) []string {
		var out []string
		for _, r := range capture.Snapshot()[PollTimerHealedCount.Name()] {
			out = append(out, r.Tags[healTriggerTagName])
		}
		return out
	}
	for trigger, find := range map[string]func(*testing.T, *e2e){
		healTriggerTaskAdd: func(t *testing.T, e *e2e) { require.NoError(t, e.recordTaskAdd()) },
		healTriggerUpdate: func(t *testing.T, e *e2e) {
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
		},
		healTriggerValidation: func(t *testing.T, e *e2e) {
			w, _ := e.live(t)
			e.fireValidationTimer(t, w.NextValidationTime)
		},
	} {
		t.Run(trigger, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
			capture := e.metrics.StartCapture()
			defer e.metrics.StopCapture(capture)

			find(t, e)
			require.Empty(t, healed(e, capture), "on time: nothing to heal")

			w, _ := e.live(t)
			lost := w.NextPollTime
			late := lost.AsTime().Add(maxPollInterval + time.Second)
			if trigger == healTriggerValidation {
				late = later(late, w.NextValidationTime.AsTime())
			}
			e.clock.Update(late)
			find(t, e)
			require.Equal(t, []string{trigger}, healed(e, capture))
			w, _ = e.live(t)
			require.NotEqual(t, lost.AsTime(), w.NextPollTime.AsTime(), "re-armed")
		})
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Each poll records how late it ran.
func TestE2E_PollLag(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	capture := e.metrics.StartCapture()
	defer e.metrics.StopCapture(capture)

	w, _ := e.live(t)
	e.clock.Update(w.NextPollTime.AsTime().Add(7 * time.Second))
	require.False(t, e.pollAt(t, w.NextPollTime))
	recs := capture.Snapshot()[PollLag.Name()]
	require.Len(t, recs, 1)
	require.Equal(t, 7*time.Second, recs[0].Value)
}

func TestE2E_SupersededPollDoesNotApply(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	t.Run("at_validation", func(t *testing.T) {
		w, _ := e.live(t)
		stale := w.NextPollTime
		require.False(t, e.poll(t))
		require.True(t, e.pollAt(t, stale), "the poll re-armed, so the old timer is stale")
	})
	t.Run("at_write_back", func(t *testing.T) {
		w, _ := e.live(t)
		first := w.NextPollTime
		e.clock.Update(first.AsTime())
		var rearmed *timestamppb.Timestamp
		e.frontend.onDescribe = func() {
			e.frontend.onDescribe = nil
			// While this poll fetches, it falls overdue and an update re-arms it (healPollTimer).
			e.clock.Update(first.AsTime().Add(maxPollInterval + time.Second))
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
			w, _ := e.live(t)
			rearmed = w.NextPollTime
		}
		require.False(t, e.pollAt(t, first))
		require.NotNil(t, rearmed)
		require.NotEqual(t, first.AsTime(), rearmed.AsTime(), "the update re-armed the poll")
		w, _ = e.live(t)
		require.Equal(t, rearmed.AsTime(), w.NextPollTime.AsTime(), "the stale write-back left the newer timer")
	})
}

// validate fires the periodic validation at next_validation_time.
func (e *e2e) validate(t *testing.T) bool {
	t.Helper()
	w, _ := e.live(t)
	e.clock.Update(w.NextValidationTime.AsTime())
	return e.validateAt(t, w.NextValidationTime)
}

// validateAt runs a validation armed for validationTime and reports whether it was dropped as stale.
func (e *e2e) validateAt(t *testing.T, validationTime *timestamppb.Timestamp) bool {
	t.Helper()
	dropped := e.fireValidationTimer(t, validationTime)
	e.runValidationRound(t)
	return dropped
}

// fireValidationTimer runs the validation timer armed for validationTime, which starts a round.
func (e *e2e) fireValidationTimer(t *testing.T, validationTime *timestamppb.Timestamp) bool {
	t.Helper()
	w, _ := e.live(t)
	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, w, chasm.SideEffectTaskHandler[*WorkerControllerInstance, *workercontrollerpb.ValidateSpecTask](e.lib.ValidateSpecTaskHandler), chasm.TaskAttributes{ScheduledTime: validationTime.AsTime()}, &workercontrollerpb.ValidateSpecTask{ValidationTime: validationTime})
	require.NoError(t, err)
	return dropped
}

// runValidationRound runs the outbound validation of every group still pending in the round.
func (e *e2e) runValidationRound(t *testing.T) {
	t.Helper()
	w, _ := e.live(t)
	round := w.GetValidationRound()
	for _, id := range slices.Clone(round.GetPendingGroupIds()) {
		_, err := e.validateGroup(t, id, round.GetValidationTime())
		if _, ok := errors.AsType[*queueserrors.DestinationDownError](err); !ok {
			require.NoError(t, err)
		}
	}
}

// validateGroup runs one group's validation task for the round at validationTime.
func (e *e2e) validateGroup(t *testing.T, id string, validationTime *timestamppb.Timestamp) (bool, error) {
	t.Helper()
	g, err := chasm.ReadComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (*ScalingGroup, error) {
		g, _ := w.ScalingGroups[id].TryGet(cctx)
		return g, nil
	}, nil)
	require.NoError(t, err)
	require.NotNil(t, g, id)
	return chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ValidateGroupTask](e.lib.ValidateGroupTaskHandler), chasm.TaskAttributes{Destination: "wci/test"}, &workercontrollerpb.ValidateGroupTask{ValidationTime: validationTime})
}

func TestE2E_PeriodicValidationRecordsAndRearms(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	e.compute.callErr = compute.NewProviderError(compute.FailureRejected, errors.New("provider rejected the config"))
	require.False(t, e.validate(t))
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.VALIDATION_RESULT_FAILED, w.ValidationStatus.GetResult())
	require.Equal(t, e.clock.Now(), w.ValidationStatus.GetLastValidationTime().AsTime())
	require.Equal(t, e.clock.Now().Add(testValidationInterval), w.NextValidationTime.AsTime())
}

func TestE2E_TransientValidationFailureKeepsStatusAndRearms(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	w, _ := e.live(t)
	before := w.ValidationStatus

	e.compute.callErr = context.DeadlineExceeded
	require.False(t, e.validate(t))
	w, _ = e.live(t)
	require.Equal(t, before.GetLastValidationTime().AsTime(), w.ValidationStatus.GetLastValidationTime().AsTime(), "a transient failure isn't recorded")
	require.Equal(t, e.clock.Now().Add(testValidationInterval), w.NextValidationTime.AsTime(), "the cadence continues")
}

func TestE2E_SupersededValidationDoesNotApply(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	t.Run("at_validation", func(t *testing.T) {
		w, _ := e.live(t)
		stale := w.NextValidationTime
		require.False(t, e.validate(t))
		require.True(t, e.validateAt(t, stale), "the validation re-armed, so the old timer is stale")
	})
	t.Run("at_write_back", func(t *testing.T) {
		w, _ := e.live(t)
		first := w.NextValidationTime
		e.clock.Update(first.AsTime())
		require.False(t, e.fireValidationTimer(t, first))
		providerErr := compute.NewProviderError(compute.FailureRejected, errors.New("provider rejected the config"))
		e.compute.callErr = providerErr
		e.compute.onValidate = func() {
			e.compute.onValidate = nil
			// The next round replaces this one while its group validates; this group's result then fails.
			w, _ := e.live(t)
			e.clock.Update(w.NextValidationTime.AsTime())
			require.False(t, e.fireValidationTimer(t, w.NextValidationTime))
		}
		dropped, err := e.validateGroup(t, "g", first)
		require.NoError(t, err)
		require.False(t, dropped)
		w, _ = e.live(t)
		require.Equal(t, workercontrollerpb.VALIDATION_RESULT_SUCCESS, w.ValidationStatus.GetResult(), "the stale write-back recorded nothing")
		require.NotEqual(t, first.AsTime(), w.GetValidationRound().GetValidationTime().AsTime(), "the newer round is still open")
	})
}

// moveTo points every handler at a new host region, as after a failover.
func (e *e2e) moveTo(region string) {
	at := func() string { return region }
	e.handler.hostRegion = at
	e.lib.MetricsPollTimerTaskHandler.hostRegion = at
	e2eMoveHandover(e, at)
	e.lib.ResizeTaskHandler.hostRegion = at
}

// Nothing persists the region: a task-add resolves groups for the region of the history handling it, so after a
// failover the new region's group takes it at once.
func TestE2E_TaskAddResolvesGroupsForTheHandlingRegion(t *testing.T) {
	const east, west = "aws-us-east-1", "aws-us-west-2"
	e := newE2EInRegion(t, fakeAlgo{}, east)
	_, err := e.update(map[string]*workercontrollerpb.ScalingGroupSpecUpdate{
		"east": {Spec: &workercontrollerpb.ScalingGroupSpec{TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW}, Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"}}},
		"west": {Spec: &workercontrollerpb.ScalingGroupSpec{TaskTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_ACTIVITY}, Compute: &workercontrollerpb.ComputeProviderSpec{ProviderType: "test-invoke"}}},
	})
	require.NoError(t, err)
	_, _, err = chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, _ chasm.MutableContext, _ any) (struct{}, error) {
		for id, region := range map[string]string{"east": east, "west": west} {
			w.ScalingGroupSpecs[id].RegionIds = []string{region}
			w.ScalingGroupSpecs[id].TaskTypes = []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW}
		}
		return struct{}{}, nil
	}, nil)
	require.NoError(t, err)
	fake.status = iface.ScalingAlgorithmStatus{"seen": true}
	decided := func(id string) bool {
		g, err := chasm.ReadComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, cctx chasm.Context, _ any) (*ScalingGroup, error) {
			g, _ := w.ScalingGroups[id].TryGet(cctx)
			return g, nil
		}, nil)
		require.NoError(t, err)
		return g.AlgorithmStatus != nil
	}

	require.NoError(t, e.recordTaskAdd())
	require.True(t, decided("east"))
	require.False(t, decided("west"))

	e.moveTo(west)
	require.NoError(t, e.recordTaskAdd())
	require.True(t, decided("west"), "the first task-add after the failover goes to the new region's group")
}

func TestE2E_DeleteThenTaskAddIsClosed(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	_, err = e.handler.DeleteWorkerControllerInstance(e.ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
	require.NoError(t, err)

	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))}}
	require.ErrorIs(t, e.recordTaskAdd(), ErrClosed)
	require.Zero(t, fake.taskAddCalls, "a deleted instance never runs the algorithm")
	_, err = e.describe()
	require.ErrorIs(t, err, ErrClosed)
}

func TestE2E_UpdateAfterDeleteRecreates(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	first, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	_, err = e.handler.DeleteWorkerControllerInstance(e.ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
	require.NoError(t, err)

	_, err = e.updateWithToken(first.GetConflictToken(), groupUpsert("test-invoke"))
	require.ErrorIs(t, err, errConflictTokenMismatch, "a token from the deleted instance never matches")

	second, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NotEqual(t, first.GetConflictToken(), second.GetConflictToken())
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.WCI_STATUS_RUNNING, w.Status)
	require.Contains(t, w.ScalingGroupSpecs, "g")
}

func TestE2E_UpdateRacingCloseIsRetryable(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)

	// The instance closes between the update's read and its apply.
	e.compute.onValidate = func() {
		e.compute.onValidate = nil
		_, err := e.handler.DeleteWorkerControllerInstance(e.ctx, &workercontrollerpb.DeleteWorkerControllerInstanceRequest{NamespaceId: testNamespaceID, InstanceId: testInstanceID})
		require.NoError(t, err)
	}
	_, err = e.update(groupUpsert("test-invoke"))
	require.ErrorIs(t, err, ErrClosedDuringUpdate)
	require.False(t, common.IsServiceClientTransientError(err), "the history client's retry would skip the router and re-create")
	_, err = e.describe()
	require.ErrorIs(t, err, ErrClosed, "no new execution replaced the closed one")

	_, err = e.update(groupUpsert("test-invoke"))
	require.NoError(t, err, "the retry re-creates")
}

// A spec change between an update's read and its apply would commit a merge no one validated, so the update fails
// for the history client to retry with a fresh read.
func TestE2E_UpdateRacingSpecChangeIsRetryable(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	before, _ := e.live(t)
	token := before.ConflictToken

	e.compute.onValidate = func() {
		e.compute.onValidate = nil
		_, err := e.update(typedGroupUpsert("h", enumspb.TASK_QUEUE_TYPE_ACTIVITY))
		require.NoError(t, err)
	}
	_, err = e.update(typedGroupUpsert("i", enumspb.TASK_QUEUE_TYPE_NEXUS))
	require.ErrorIs(t, err, errSpecChangedDuringUpdate)
	require.True(t, common.IsServiceClientTransientError(err), "the history client retries it")
	w, _ := e.live(t)
	require.NotContains(t, w.ScalingGroupSpecs, "i", "nothing applied")
	require.NotEqual(t, token, w.ConflictToken)

	_, err = e.update(typedGroupUpsert("i", enumspb.TASK_QUEUE_TYPE_NEXUS))
	require.NoError(t, err, "the retry reads the new spec")
	w, _ = e.live(t)
	require.Contains(t, w.ScalingGroupSpecs, "h")
	require.Contains(t, w.ScalingGroupSpecs, "i")
}

// An instance created between an update's read and its apply is a spec the update didn't validate against.
func TestE2E_UpdateRacingCreateIsRetryable(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	e.compute.onValidate = func() {
		e.compute.onValidate = nil
		_, err := e.update(typedGroupUpsert("h", enumspb.TASK_QUEUE_TYPE_ACTIVITY))
		require.NoError(t, err)
	}
	_, err := e.update(groupUpsert("test-invoke"))
	require.ErrorIs(t, err, errSpecChangedDuringUpdate)
	w, _ := e.live(t)
	require.NotContains(t, w.ScalingGroupSpecs, "g")
}

func TestE2E_TaskAddOnMissingIsNotFound(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	var notFound *serviceerror.NotFound
	require.ErrorAs(t, e.recordTaskAdd(), &notFound)
}

func TestE2E_ZeroGroupsDeletes(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	_, err = e.update(nil, "g")
	require.NoError(t, err)
	_, err = e.describe()
	require.ErrorIs(t, err, ErrClosed)
}

func TestE2E_ConflictTokenMismatch(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	_, err = e.handler.UpdateWorkerControllerInstance(e.ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID, ConflictToken: []byte("stale"),
		UpsertScalingGroups: groupUpsert("test-invoke"),
	})
	var precondition *serviceerror.FailedPrecondition
	require.ErrorAs(t, err, &precondition)
}

func (e *e2e) updateWithToken(token []byte, upserts map[string]*workercontrollerpb.ScalingGroupSpecUpdate, remove ...string) (*workercontrollerpb.UpdateWorkerControllerInstanceResponse, error) {
	return e.handler.UpdateWorkerControllerInstance(e.ctx, &workercontrollerpb.UpdateWorkerControllerInstanceRequest{
		NamespaceId: testNamespaceID, InstanceId: testInstanceID, DeploymentName: "dep", BuildId: "build",
		Identity: "me", ConflictToken: token, UpsertScalingGroups: upserts, RemoveScalingGroups: remove,
	})
}

func TestE2E_ConflictTokenRotates(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	created, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NotEmpty(t, created.GetConflictToken(), "minted at create")

	// An update without a token still rotates it, so earlier holders go stale.
	untokened, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	require.NotEqual(t, created.GetConflictToken(), untokened.GetConflictToken())
	_, err = e.updateWithToken(created.GetConflictToken(), groupUpsert("test-invoke"))
	require.ErrorIs(t, err, errConflictTokenMismatch)

	tokened, err := e.updateWithToken(untokened.GetConflictToken(), groupUpsert("test-invoke"))
	require.NoError(t, err)
	desc, err := e.describe()
	require.NoError(t, err)
	require.Equal(t, tokened.GetConflictToken(), desc.GetConflictToken())

	// Second holder of the same token loses.
	_, err = e.updateWithToken(untokened.GetConflictToken(), groupUpsert("test-invoke"))
	require.ErrorIs(t, err, errConflictTokenMismatch)
}

// A poll overdue past the margin (its timer discarded on a standby before failover) is re-armed by the next task-add or update.
func TestE2E_OverduePollReArmed(t *testing.T) {
	tests := []struct {
		name string
		call func(*e2e) error
	}{
		{name: "task_add", call: func(e *e2e) error { return e.recordTaskAdd() }},
		{name: "update", call: func(e *e2e) error { _, err := e.update(groupUpsert("test-invoke")); return err }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
			w, _ := e.live(t)
			nextPoll := w.NextPollTime.AsTime()

			e.clock.Update(nextPoll.Add(maxPollInterval))
			require.NoError(t, tc.call(e))
			w, _ = e.live(t)
			require.Equal(t, nextPoll, w.NextPollTime.AsTime(), "within the margin the timer may just be late")

			e.clock.Advance(time.Second)
			require.NoError(t, tc.call(e))
			w, _ = e.live(t)
			require.Equal(t, e.clock.Now(), w.NextPollTime.AsTime())
		})
	}
}

// Spec changes stamp LastUpdateTime (state and memo); other transactions don't.
func TestE2E_LastUpdateTime(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	created := e.clock.Now()
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	w, _ := e.live(t)
	require.Equal(t, created, w.LastUpdateTime.AsTime())

	e.clock.Advance(time.Minute)
	require.NoError(t, e.recordTaskAdd())
	w, _ = e.live(t)
	require.Equal(t, created, w.LastUpdateTime.AsTime(), "task-adds aren't spec changes")

	e.clock.Advance(time.Minute)
	updated := e.clock.Now()
	_, err = e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	w, _ = e.live(t)
	require.Equal(t, updated, w.LastUpdateTime.AsTime())
	require.Equal(t, updated, w.Memo(nil).(*workercontrollerpb.WorkerControllerInstanceMemo).GetLastUpdateTime().AsTime())
}

func TestE2E_ConflictTokenOnImplicitDelete(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	created, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	_, err = e.updateWithToken([]byte("stale"), nil, "g")
	require.ErrorIs(t, err, errConflictTokenMismatch, "implicit delete checks the token too")
	deleted, err := e.updateWithToken(created.GetConflictToken(), nil, "g")
	require.NoError(t, err)
	require.NotEqual(t, created.GetConflictToken(), deleted.GetConflictToken())
}

func TestE2E_ConflictTokenForMissingInstance(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.updateWithToken([]byte("any"), groupUpsert("test-invoke"))
	require.ErrorIs(t, err, errConflictTokenMismatch)
}

// The pre-read check runs without the lock; this is the re-check that serialises same-token updates.
func TestCheckConflictToken(t *testing.T) {
	w := &WorkerControllerInstance{WorkerControllerInstanceState: &workercontrollerpb.WorkerControllerInstanceState{ConflictToken: []byte("cur")}}
	require.NoError(t, w.checkConflictToken(nil))
	require.NoError(t, w.checkConflictToken([]byte("cur")))
	require.ErrorIs(t, w.checkConflictToken([]byte("old")), errConflictTokenMismatch)
}

func groupUpsertSpecs(provider string) map[string]*workercontrollerpb.ScalingGroupSpec {
	return map[string]*workercontrollerpb.ScalingGroupSpec{"g": groupUpsert(provider)["g"].GetSpec()}
}

// scheduled counts the physical side-effect tasks of the named type generated so far.
func (e *e2e) scheduled(t *testing.T, name string) int {
	t.Helper()
	byCategory, err := e.engine.Tasks(refFor(testNamespaceID, testInstanceID))
	require.NoError(t, err)
	n := 0
	for _, list := range byCategory {
		for _, task := range list {
			if ct, ok := task.(*historytasks.ChasmTask); ok {
				if fqn, ok := e.registry.TaskFqnByID(ct.Info.GetTypeId()); ok && strings.HasSuffix(fqn, "."+name) {
					n++
				}
			}
		}
	}
	return n
}

// destinations lists the outbound destinations of the named task type generated so far, in order.
func (e *e2e) destinations(t *testing.T, name string) []string {
	t.Helper()
	byCategory, err := e.engine.Tasks(refFor(testNamespaceID, testInstanceID))
	require.NoError(t, err)
	var out []string
	for _, list := range byCategory {
		for _, task := range list {
			if ct, ok := task.(*historytasks.ChasmTask); ok {
				if fqn, ok := e.registry.TaskFqnByID(ct.Info.GetTypeId()); ok && strings.HasSuffix(fqn, "."+name) {
					out = append(out, ct.Destination)
				}
			}
		}
	}
	return out
}

// A backoff timer for an attempt the group has moved past is a no-op, whether caught at validation or,
// as for a duplicate delivery racing the first, at write-back.
func TestE2E_SupersededBackoffDoesNotApply(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))}}
	require.NoError(t, e.recordTaskAdd())
	e.compute.callErr = compute.NewProviderError(compute.FailureUnavailable, errors.New("down"))
	_, g := e.live(t)
	_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
	requireProviderAnswerSaved(t, err)
	_, g = e.live(t)
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, g.Status)
	spent := &workercontrollerpb.ScalingGroupBackoffTask{Attempt: g.Attempt}
	attrs := chasm.TaskAttributes{ScheduledTime: g.NextAttemptTime.AsTime()}
	backoff := &ScalingGroupBackoffTaskHandler{}
	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ScalingGroupBackoffTask](backoff), attrs, spent)
	require.NoError(t, err)
	require.False(t, dropped)
	_, g = e.live(t)
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status, "the elapsed backoff restarts the resize")

	t.Run("at_validation", func(t *testing.T) {
		dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ScalingGroupBackoffTask](backoff), attrs, spent)
		require.NoError(t, err)
		require.True(t, dropped)
	})
	t.Run("at_write_back", func(t *testing.T) {
		_, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ScalingGroupBackoffTask](validAtRead{backoff}), attrs, spent)
		require.NoError(t, err)
		_, g := e.live(t)
		require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status)
	})
}

// validAtRead passes validation, as a task does when the state moves on between its validation and its write-back.
type validAtRead struct {
	*ScalingGroupBackoffTaskHandler
}

func (validAtRead) Validate(chasm.Context, *ScalingGroup, chasm.TaskInvocation, *workercontrollerpb.ScalingGroupBackoffTask) (bool, error) {
	return true, nil
}

// requireProviderAnswerSaved checks a provider's answer was saved without reaching the breaker, which covers every
// WCI on the provider.
func requireProviderAnswerSaved(t *testing.T, err error) {
	t.Helper()
	var down *queueserrors.DestinationDownError
	require.NotErrorAs(t, err, &down, "a provider's answer doesn't count against the destination")
	require.NoError(t, err, "the result was saved")
}

// requireDestinationDown checks a retryable failure reached the breaker with the result saved.
func requireDestinationDown(t *testing.T, err error) {
	t.Helper()
	var down *queueserrors.DestinationDownError
	require.ErrorAs(t, err, &down)
	require.NoError(t, down.Unwrap(), "the result was saved")
}

// A validation that can't reach the compute path reports to the breaker, as invoke and resize do.
func TestE2E_ValidationFailureReachesTheBreaker(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	w, _ := e.live(t)
	at := w.NextValidationTime
	e.clock.Update(at.AsTime())
	require.False(t, e.fireValidationTimer(t, at))
	e.compute.callErr = serviceerror.NewUnavailable("no hosts")
	_, err = e.validateGroup(t, "g", at)
	requireDestinationDown(t, err)
}

// A permanent invoke failure fails the WCI and doesn't count against the provider.
func TestE2E_PermanentInvokeFailureIsNotDestinationDown(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeInvokeWorker}}
	require.NoError(t, e.recordTaskAdd())
	e.compute.callErr = compute.NewProviderError(compute.FailureAccessDenied, errors.New("denied"))
	_, g := e.live(t)
	_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.InvokeTask](e.lib.InvokeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.InvokeTask{RequestId: g.InflightInvokeId, Attempt: g.InflightInvokeAttempt})
	require.NoError(t, err)
}

// Our own outage during create isn't a spec error; the caller gets it back to retry.
func TestE2E_CreateDuringOutageIsNotInvalidArgument(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	e.compute.callErr = serviceerror.NewUnavailable("matching unavailable")
	_, err := e.update(groupUpsert("test-invoke"))
	var unavailable *serviceerror.Unavailable
	require.ErrorAs(t, err, &unavailable)
	var invalid *serviceerror.InvalidArgument
	require.NotErrorAs(t, err, &invalid)
}

// An unreachable compute service keeps the last validation status.
func TestE2E_ValidationDuringOutageKeepsStatus(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	w, _ := e.live(t)
	before := w.ValidationStatus

	e.compute.callErr = fmt.Errorf("g: %w", serviceerror.NewUnavailable("no hosts"))
	require.False(t, e.validate(t))
	w, _ = e.live(t)
	require.Equal(t, before.GetResult(), w.ValidationStatus.GetResult())
	require.Equal(t, before.GetLastValidationTime().AsTime(), w.ValidationStatus.GetLastValidationTime().AsTime())
}

// An invoke that runs out of attempts on our outage is dropped without failing the WCI; one that runs
// out on the provider's answer fails it, as the workflow does.
func TestE2E_InvokeOutOfAttemptsFailsOnlyOnProviderOutcome(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		result workercontrollerpb.ValidationResult
		down   bool
	}{
		{"outage", serviceerror.NewUnavailable("no hosts"), workercontrollerpb.VALIDATION_RESULT_SUCCESS, true},
		{"provider", compute.NewProviderError(compute.FailureUnavailable, errors.New("lambda down")), workercontrollerpb.VALIDATION_RESULT_FAILED, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			_, err := e.update(groupUpsert("test-invoke"))
			require.NoError(t, err)
			fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeInvokeWorker}}
			require.NoError(t, e.recordTaskAdd())
			e.compute.callErr = tc.err
			for range maxInvokeAttempts {
				_, g := e.live(t)
				_, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.InvokeTask](e.lib.InvokeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.InvokeTask{RequestId: g.InflightInvokeId, Attempt: g.InflightInvokeAttempt})
				if tc.down {
					requireDestinationDown(t, err)
				} else {
					requireProviderAnswerSaved(t, err)
				}
			}
			w, g := e.live(t)
			require.Zero(t, g.InflightInvokeId, "the invoke is dropped")
			require.Equal(t, tc.result, w.ValidationStatus.GetResult())
		})
	}
}

// A backoff timer for an attempt that's no longer current schedules nothing.
func TestE2E_StaleInvokeBackoffDoesNotInvoke(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeInvokeWorker}}
	require.NoError(t, e.recordTaskAdd())
	_, g := e.live(t)
	before := len(e.destinations(t, "invoke"))

	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.InvokeBackoffTask](&InvokeBackoffTaskHandler{}), chasm.TaskAttributes{}, &workercontrollerpb.InvokeBackoffTask{RequestId: g.InflightInvokeId, Attempt: g.InflightInvokeAttempt + 1})
	require.NoError(t, err)
	require.True(t, dropped)
	require.Len(t, e.destinations(t, "invoke"), before)
}

// A create pairing an algorithm with an incompatible provider is a spec error, as on the workflow.
func TestE2E_CreateRejectsIncompatibleAlgorithm(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	upserts := groupUpsert("test-invoke")
	upserts["g"].Spec.Scaling = &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmRateBased)}
	_, err := e.update(upserts)
	var invalid *serviceerror.InvalidArgument
	require.ErrorAs(t, err, &invalid)
	require.ErrorContains(t, err, "not compatible")
}

// Periodic validation fails a WCI whose spec no longer passes the checks.
func TestE2E_PeriodicValidationRejectsIncompatibleAlgorithm(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	_, _, err = chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, _ chasm.MutableContext, _ any) (struct{}, error) {
		w.ScalingGroupSpecs["g"].Scaling = &workercontrollerpb.ScalingAlgorithmSpec{ScalingAlgorithm: string(iface.ScalingAlgorithmRateBased)}
		return struct{}{}, nil
	}, nil)
	require.NoError(t, err)

	require.False(t, e.validate(t))
	w, _ := e.live(t)
	require.Equal(t, workercontrollerpb.VALIDATION_RESULT_FAILED, w.ValidationStatus.GetResult())
}

// twoGroups upserts groups "a" and "b" on test-invoke.
func twoGroups() map[string]*workercontrollerpb.ScalingGroupSpecUpdate {
	upserts := groupUpsert("test-invoke")
	b := groupUpsert("test-invoke")["g"]
	b.Spec.TaskTypes = []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_ACTIVITY}
	upserts["a"], upserts["b"] = upserts["g"], b
	delete(upserts, "g")
	return upserts
}

// The timer makes no provider call; it sends each group's validation to the outbound queue, keyed by
// the group's destination, so each gets its own deadline and breaker.
func TestE2E_ValidationTimerStartsOneOutboundTaskPerGroup(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(twoGroups())
	require.NoError(t, err)
	w, _ := e.live(t)
	calls := len(e.compute.calls)
	e.clock.Update(w.NextValidationTime.AsTime())
	require.False(t, e.fireValidationTimer(t, w.NextValidationTime))

	require.Len(t, e.compute.calls, calls, "no provider call from the timer")
	require.Equal(t, []string{"wci/test-invoke", "wci/test-invoke"}, e.destinations(t, "validateGroup"))
	w, _ = e.live(t)
	require.Equal(t, []string{"a", "b"}, w.GetValidationRound().GetPendingGroupIds())
}

// The round records once every group has reported: a provider failure in any group fails the WCI; with
// none, our own outage in any group keeps the last status.
func TestE2E_ValidationRoundRecordsWhenEveryGroupReports(t *testing.T) {
	outage := serviceerror.NewUnavailable("no hosts")
	rejected := compute.NewProviderError(compute.FailureRejected, errors.New("bad config"))
	for _, tc := range []struct {
		name string
		errs map[string]error
		want workercontrollerpb.ValidationResult
		msg  string
	}{
		{"all pass", nil, workercontrollerpb.VALIDATION_RESULT_SUCCESS, ""},
		{"one rejected", map[string]error{"b": rejected}, workercontrollerpb.VALIDATION_RESULT_FAILED, "b: "},
		{"rejected beats outage", map[string]error{"a": outage, "b": rejected}, workercontrollerpb.VALIDATION_RESULT_FAILED, "b: "},
		{"lowest group's failure", map[string]error{"a": rejected, "b": rejected}, workercontrollerpb.VALIDATION_RESULT_FAILED, "a: "},
		{"outage keeps status", map[string]error{"a": outage}, workercontrollerpb.VALIDATION_RESULT_SUCCESS, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			_, err := e.update(twoGroups())
			require.NoError(t, err)
			w, _ := e.live(t)
			before := w.ValidationStatus
			at := w.NextValidationTime
			e.clock.Update(at.AsTime())
			require.False(t, e.fireValidationTimer(t, at))
			e.compute.validateErrs = tc.errs

			_, _ = e.validateGroup(t, "a", at)
			w, _ = e.live(t)
			require.True(t, proto.Equal(before, w.ValidationStatus), "nothing recorded while b is pending")

			_, _ = e.validateGroup(t, "b", at)
			w, _ = e.live(t)
			require.Nil(t, w.ValidationRound)
			require.Equal(t, tc.want, w.ValidationStatus.GetResult())
			if tc.msg != "" {
				require.True(t, strings.HasPrefix(w.ValidationStatus.GetErrMessage(), tc.msg), w.ValidationStatus.GetErrMessage())
			}
			if tc.name == "outage keeps status" {
				require.Equal(t, before.GetLastValidationTime().AsTime(), w.ValidationStatus.GetLastValidationTime().AsTime())
			}
		})
	}
}

// An update validates the whole spec, so it ends a round in progress; the round's late tasks are stale.
func TestE2E_UpdateEndsTheValidationRound(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(twoGroups())
	require.NoError(t, err)
	w, _ := e.live(t)
	at := w.NextValidationTime
	e.clock.Update(at.AsTime())
	require.False(t, e.fireValidationTimer(t, at))

	upserts := twoGroups()
	upserts["a"].Spec.TaskTypes = []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_NEXUS}
	_, err = e.update(upserts)
	require.NoError(t, err)
	w, _ = e.live(t)
	require.Nil(t, w.ValidationRound)

	e.compute.validateErrs = map[string]error{"a": compute.NewProviderError(compute.FailureRejected, errors.New("bad"))}
	dropped, err := e.validateGroup(t, "a", at)
	require.NoError(t, err)
	require.True(t, dropped)
	w, _ = e.live(t)
	require.Equal(t, workercontrollerpb.VALIDATION_RESULT_SUCCESS, w.ValidationStatus.GetResult())
}

// Invoke and resize metrics say where the call ran, from the provider lists at call time.
func TestE2E_ComputeMetricsCarryTheComputePath(t *testing.T) {
	for _, tc := range []struct {
		provider string
		remote   []string
		want     string
	}{
		{"test-invoke", nil, wcimetrics.ComputePathInProcess},
		{"aws-lambda", []string{"aws-lambda"}, wcimetrics.ComputePathRemote},
	} {
		t.Run(tc.provider, func(t *testing.T) {
			e := newE2E(t, fakeAlgo{})
			e.compute.remote = tc.remote
			_, err := e.update(groupUpsert(tc.provider))
			require.NoError(t, err)
			capture := e.metrics.StartCapture()
			defer e.metrics.StopCapture(capture)
			fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(2))}, {Action: scalingalgorithm.ActionTypeInvokeWorker}}
			require.NoError(t, e.recordTaskAdd())
			_, g := e.live(t)
			_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
			require.NoError(t, err)
			_, g = e.live(t)
			_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.InvokeTask](e.lib.InvokeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.InvokeTask{RequestId: g.InflightInvokeId, Attempt: g.InflightInvokeAttempt})
			require.NoError(t, err)

			ops := map[string]string{}
			for _, r := range capture.Snapshot()[wcimetrics.Operations.Name()] {
				ops[r.Tags[wcimetrics.OperationTagName]] = r.Tags[wcimetrics.ComputePathTagName]
			}
			require.Equal(t, tc.want, ops[wcimetrics.OperationTypeInvokeWorker])
			for op, path := range ops {
				require.Equal(t, tc.want, path, op)
			}
		})
	}
}

// An interval override applies to CHASM WCIs too: at create and when validation re-arms.
func TestE2E_ValidationTimerUsesTheConfiguredInterval(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	hour := func() time.Duration { return time.Hour }
	e.handler.validationInterval = hour
	e.lib.ValidateSpecTaskHandler.validationInterval = hour

	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	w, _ := e.live(t)
	require.Equal(t, e.clock.Now().Add(time.Hour), w.NextValidationTime.AsTime())

	require.False(t, e.validate(t))
	w, _ = e.live(t)
	require.Equal(t, e.clock.Now().Add(time.Hour), w.NextValidationTime.AsTime())
}

// A resize with no count means 1 and a negative count is skipped with a metric, as on the workflow.
func TestE2E_ResizeCountHandlingMatchesTheWorkflow(t *testing.T) {
	t.Run("nil means 1", func(t *testing.T) {
		e := newE2E(t, fakeAlgo{})
		_, err := e.update(groupUpsert("test-invoke"))
		require.NoError(t, err)
		fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize}}
		require.NoError(t, e.recordTaskAdd())
		_, g := e.live(t)
		require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status)
		require.EqualValues(t, 1, g.DesiredSize)
	})
	t.Run("negative is skipped", func(t *testing.T) {
		e := newE2E(t, fakeAlgo{})
		_, err := e.update(groupUpsert("test-invoke"))
		require.NoError(t, err)
		capture := e.metrics.StartCapture()
		defer e.metrics.StopCapture(capture)
		fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(-2))}}
		require.NoError(t, e.recordTaskAdd())
		_, g := e.live(t)
		require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_IDLE, g.Status)
		require.Empty(t, e.destinations(t, "resize"))
		var skipped []string
		for _, r := range capture.Snapshot()[wcimetrics.Operations.Name()] {
			if r.Tags[wcimetrics.OperationTagName] == wcimetrics.OperationTypeUpdateWorkerSetSize {
				skipped = append(skipped, r.Tags[wcimetrics.SkipReasonTagName])
			}
		}
		require.Equal(t, []string{string(wcimetrics.SkippedReasonInvalidRequest)}, skipped)
	})
}

// A stale success is a successful call, so it doesn't use up the retry an inactive group gets: its next
// retryable failure still backs off once, as the workflow's MaximumAttempts: 2 does.
func TestE2E_StaleResizeSuccessIsNotARetry(t *testing.T) {
	const east, west = "aws-us-east-1", "aws-us-west-2"
	e := newE2EInRegion(t, fakeAlgo{}, east)
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	_, _, err = chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, _ chasm.MutableContext, _ any) (struct{}, error) {
		w.ScalingGroupSpecs["g"].RegionIds = []string{east}
		return struct{}{}, nil
	}, nil)
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))}}
	require.NoError(t, e.recordTaskAdd())
	e.moveTo(west)

	runResize := func() error {
		_, g := e.live(t)
		_, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
		return err
	}
	// The desired size moves while the call runs, so the success is stale.
	e.compute.onResize = func() {
		e.compute.onResize = nil
		_, _, err := chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, mctx chasm.MutableContext, _ any) (struct{}, error) {
			w.ScalingGroups["g"].Get(mctx).DesiredSize = 5
			return struct{}{}, nil
		}, nil)
		require.NoError(t, err)
	}
	require.NoError(t, runResize())
	_, g := e.live(t)
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_SCALING, g.Status, "stale: resize again")
	require.Zero(t, g.ResizeFailures)

	e.compute.callErr = compute.NewProviderError(compute.FailureUnavailable, errors.New("down"))
	requireProviderAnswerSaved(t, runResize())
	_, g = e.live(t)
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, g.Status, "the first failure still gets its retry")
	require.EqualValues(t, 1, g.ResizeFailures)
}

// A transport failure that keeps a group's resize retrying still lands in operations, once per failed call.
func TestE2E_RetryableResizeFailureIsAnOperation(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeUpdateWorkerSetSize, Count: new(int32(4))}}
	require.NoError(t, e.recordTaskAdd())
	capture := e.metrics.StartCapture()
	defer e.metrics.StopCapture(capture)

	// Not a provider answer, as from an unreachable WCI process.
	e.compute.callErr = serviceerror.NewUnavailable("no poller")
	_, g := e.live(t)
	_, err = chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.ResizeTask](e.lib.ResizeTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.ResizeTask{Attempt: g.Attempt})
	requireDestinationDown(t, err)
	_, g = e.live(t)
	require.Equal(t, workercontrollerpb.SCALING_GROUP_STATUS_BACKING_OFF, g.Status)

	recs := capture.Snapshot()[wcimetrics.Operations.Name()]
	require.Len(t, recs, 1)
	require.Equal(t, wcimetrics.OperationTypeUpdateWorkerSetSize, recs[0].Tags[wcimetrics.OperationTagName])
	require.Equal(t, string(wcimetrics.ErrorTypeComputeProviderFailed), recs[0].Tags[wcimetrics.ErrorTypeTagName])
}

// One failed Describe doesn't stall scaling for the whole max interval: the WCI is polled again within a minute.
func TestE2E_FailedPollRetriesWithinAMinute(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	e.frontend.failNext = 1

	require.False(t, e.poll(t))
	w, _ := e.live(t)
	require.Less(t, w.NextPollTime.AsTime().Sub(e.clock.Now()), time.Minute)
	require.EqualValues(t, 1, w.PollFailures)

	require.False(t, e.poll(t))
	w, _ = e.live(t)
	require.Zero(t, w.PollFailures, "the retry succeeded")
}

// A deferred decision is valid while its group has a spec on a running WCI.
func TestE2E_DeferredDecisionValidation(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeDeferredScalingDecision}}
	require.NoError(t, e.recordTaskAdd())
	_, g := e.live(t)
	pending := g.DeferredDecisionTime
	run := func(at *timestamppb.Timestamp) bool {
		_, g := e.live(t)
		return e.runDeferred(t, g, at)
	}
	require.True(t, run(timestamppb.New(pending.AsTime().Add(-time.Second))), "not the pending decision")
	require.False(t, run(pending))
	require.True(t, run(pending), "consumed")
	require.NoError(t, e.recordTaskAdd())
	_, g = e.live(t)
	pending = g.DeferredDecisionTime

	_, _, err = chasm.UpdateComponent(e.ctx, refFor(testNamespaceID, testInstanceID), func(w *WorkerControllerInstance, _ chasm.MutableContext, _ any) (struct{}, error) {
		delete(w.ScalingGroupSpecs, "g")
		return struct{}{}, nil
	}, nil)
	require.NoError(t, err)
	require.True(t, run(pending), "the group's spec is gone")
}

// runDeferred runs the group's deferred decision scheduled at deferredTime.
func (e *e2e) runDeferred(t *testing.T, g *ScalingGroup, deferredTime *timestamppb.Timestamp) bool {
	t.Helper()
	dropped, err := chasmtest.ExecuteSideEffectTask(e.ctx, e.engine, g, chasm.SideEffectTaskHandler[*ScalingGroup, *workercontrollerpb.DeferredDecisionTask](e.lib.DeferredDecisionTaskHandler), chasm.TaskAttributes{}, &workercontrollerpb.DeferredDecisionTask{ScalingGroupId: "g", TaskAdd: &workercontrollerpb.TaskAddEvent{TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, DeferredTime: deferredTime})
	require.NoError(t, err)
	return dropped
}

// A burst of task-adds that each defer leaves one pending decision per group, which re-fetches metrics when it
// runs: one task, one write and one Describe instead of one per signal.
func TestE2E_DeferredDecisionsCoalescePerGroup(t *testing.T) {
	e := newE2E(t, fakeAlgo{})
	_, err := e.update(groupUpsert("test-invoke"))
	require.NoError(t, err)
	fake.actions = []scalingalgorithm.ScalingAction{{Action: scalingalgorithm.ActionTypeDeferredScalingDecision}}
	for range 3 {
		require.NoError(t, e.recordTaskAdd())
	}
	require.Len(t, e.destinations(t, "deferredDecision"), 1)

	_, g := e.live(t)
	require.False(t, e.runDeferred(t, g, g.DeferredDecisionTime))
	_, g = e.live(t)
	require.Nil(t, g.DeferredDecisionTime)
	e.clock.Update(e.clock.Now().Add(time.Second))
	require.NoError(t, e.recordTaskAdd())
	_, g = e.live(t)
	require.NotNil(t, g.DeferredDecisionTime, "once it ran, the next burst defers again")

	// A pending decision older than the poll interval was lost; the next deferral replaces it.
	e.clock.Update(e.clock.Now().Add(maxPollInterval + time.Second))
	lost := g.DeferredDecisionTime
	require.NoError(t, e.recordTaskAdd())
	_, g = e.live(t)
	require.True(t, g.DeferredDecisionTime.AsTime().After(lost.AsTime()))
}
