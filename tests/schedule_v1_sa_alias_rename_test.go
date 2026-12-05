package tests

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/operatorservice/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/worker/scheduler"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/proto"
)

// updateCustomSearchAttributes diffs the update request (alias names) against
// workflow.GetInfo().SearchAttributes, which history aliases on read with the namespace's
// *current* mapping. Before StableCustomSearchAttributeDiff, renaming an alias after a no-op
// update makes that update replay as an UpsertWorkflowSearchAttributes command (TMPRL1100).
func (s *ScheduleV1Suite) TestCustomSearchAttributeAliasRenameBeforeStableDiff() {
	testScheduleV1CustomSearchAttributeAliasRename(s.T(), false,
		testcore.WithDynamicConfig(dynamicconfig.SchedulerV1VersionCeiling, int(scheduler.StableCustomSearchAttributeDiff)-1))
}

func (s *ScheduleV1Suite) TestCustomSearchAttributeAliasRenameStableDiff() {
	testScheduleV1CustomSearchAttributeAliasRename(s.T(), true,
		testcore.WithDynamicConfig(dynamicconfig.SchedulerV1VersionOverride, int(scheduler.StableCustomSearchAttributeDiff)))
}

func testScheduleV1CustomSearchAttributeAliasRename(t *testing.T, stable bool, versionOpt testcore.TestOption) {
	env := newScheduleEnv(t, append(scheduleCommonOpts(t), versionOpt)...)
	ctx := testcore.NewContext()
	ns := env.Namespace().String()

	const saName = "entity"
	_, err := env.OperatorClient().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		Namespace:        ns,
		SearchAttributes: map[string]enumspb.IndexedValueType{saName: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
	})
	require.NoError(t, err)

	field := fieldForAlias(ctx, t, env, saName)
	if field == "" {
		t.Skip("visibility store does not map aliases to field names")
	}

	saValue := sadefs.MustEncodeValue("campaigns", enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	sas := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{saName: saValue}}

	sid := testcore.RandomizeStr("sched-sa-alias")
	sched := &schedulepb.Schedule{
		Spec: intervalSpec(noOpInterval),
		Action: &schedulepb.ScheduleAction{
			Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowId:   testcore.RandomizeStr("sched-sa-alias-wf"),
					WorkflowType: &commonpb.WorkflowType{Name: "unused"},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: env.WorkerTaskQueue(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				},
			},
		},
	}
	_, err = env.FrontendClient().CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{
		Namespace:        ns,
		ScheduleId:       sid,
		Schedule:         sched,
		Identity:         "test",
		RequestId:        uuid.NewString(),
		SearchAttributes: sas,
	})
	require.NoError(t, err)

	// Update with identical SAs, as the customer's client does on every update: the
	// original execution sees no diff and records no upsert.
	_, err = env.FrontendClient().UpdateSchedule(ctx, &workflowservice.UpdateScheduleRequest{
		Namespace:        ns,
		ScheduleId:       sid,
		Schedule:         sched,
		Identity:         "test",
		RequestId:        uuid.NewString(),
		SearchAttributes: sas,
	})
	require.NoError(t, err)

	wid := scheduler.WorkflowIDPrefix + sid
	await.RequireTruef(t, func() bool {
		return updatesProcessed(getHistory(ctx, t, env, wid)) == 1
	}, awaitTimeout, pollInterval, "update signal never processed")

	h := getHistory(ctx, t, env, wid)
	for _, e := range h.Events {
		_, upserted := e.GetUpsertWorkflowSearchAttributesEventAttributes().GetSearchAttributes().GetIndexedFields()[saName]
		require.False(t, upserted, "no-op SA update should not upsert %q", saName)
	}
	require.NoError(t, replaySchedulerHistory(h), "control: replay before rename")

	// Same shape as prod: old field renamed to "<name>_old", new SA registered under the old name.
	// OSS refuses to re-alias an allocated field in one call, so clear then set.
	for _, alias := range []string{"", saName + "_old"} {
		_, err = env.FrontendClient().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
			Namespace: ns,
			Config: &namespacepb.NamespaceConfig{
				CustomSearchAttributeAliases: map[string]string{field: alias},
			},
		})
		require.NoError(t, err)
	}
	_, err = env.OperatorClient().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		Namespace:        ns,
		SearchAttributes: map[string]enumspb.IndexedValueType{saName: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
	})
	require.NoError(t, err)

	// Wait until reads alias the original field with the new name.
	await.RequireTruef(t, func() bool {
		h = getHistory(ctx, t, env, wid)
		_, renamed := h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetSearchAttributes().GetIndexedFields()[saName+"_old"]
		return renamed
	}, awaitTimeout, pollInterval, "alias rename never visible in history")
	require.Equal(t, stable, recordedVersion(t, h) >= int(scheduler.StableCustomSearchAttributeDiff))
	if stable {
		require.NoError(t, replaySchedulerHistory(h))

		// A real change after the rename must still upsert, and replay from the recorded diff.
		changed := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			saName: sadefs.MustEncodeValue("accounts", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
		}}
		_, err = env.FrontendClient().UpdateSchedule(ctx, &workflowservice.UpdateScheduleRequest{
			Namespace:        ns,
			ScheduleId:       sid,
			Schedule:         sched,
			Identity:         "test",
			RequestId:        uuid.NewString(),
			SearchAttributes: changed,
		})
		require.NoError(t, err)
		await.RequireTruef(t, func() bool {
			h = getHistory(ctx, t, env, wid)
			return updatesProcessed(h) == 2
		}, awaitTimeout, pollInterval, "second update never processed")
		var upsert *commonpb.SearchAttributes
		for _, e := range h.Events {
			if sa := e.GetUpsertWorkflowSearchAttributesEventAttributes().GetSearchAttributes(); sa.GetIndexedFields()[saName] != nil {
				upsert = sa
			}
		}
		require.NotNil(t, upsert, "changed SA was not upserted")
		require.Equal(t, changed.GetIndexedFields()[saName].GetData(), upsert.GetIndexedFields()[saName].GetData())
		require.NoError(t, replaySchedulerHistory(h))
		return
	}
	err = replaySchedulerHistory(h)
	require.ErrorContains(t, err, "nondeterministic")
	require.ErrorContains(t, err, "UpsertWorkflowSearchAttributes")
	require.ErrorContains(t, err, saName+"_old")
}

func fieldForAlias(ctx context.Context, t *testing.T, env *testcore.TestEnv, alias string) string {
	resp, err := env.FrontendClient().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{
		Namespace: env.Namespace().String(),
	})
	require.NoError(t, err)
	for f, a := range resp.GetConfig().GetCustomSearchAttributeAliases() {
		if a == alias {
			return f
		}
	}
	return ""
}

func getHistory(ctx context.Context, t *testing.T, env *testcore.TestEnv, wid string) *historypb.History {
	var events []*historypb.HistoryEvent
	var token []byte
	for {
		resp, err := env.FrontendClient().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace:     env.Namespace().String(),
			Execution:     &commonpb.WorkflowExecution{WorkflowId: wid},
			NextPageToken: token,
		})
		require.NoError(t, err)
		events = append(events, resp.GetHistory().GetEvents()...)
		if token = resp.GetNextPageToken(); len(token) == 0 {
			return &historypb.History{Events: events}
		}
	}
}

// Number of update signals followed by a completed workflow task.
func updatesProcessed(h *historypb.History) int {
	signals, processed := 0, 0
	for _, e := range h.Events {
		switch {
		case e.EventType == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED &&
			e.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == scheduler.SignalNameUpdate:
			signals++
		case e.EventType == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
			processed = signals
		default:
		}
	}
	return processed
}

// Highest tweakables version recorded in h.
func recordedVersion(t *testing.T, h *historypb.History) int {
	v := -1
	for _, e := range h.Events {
		attrs := e.GetMarkerRecordedEventAttributes()
		if attrs.GetMarkerName() != "MutableSideEffect" {
			continue
		}
		data := attrs.GetDetails()["data"].GetPayloads()
		var id string
		if len(data) != 2 || payload.Decode(data[0], &id) != nil || id != "tweakables" {
			continue
		}
		var payloads commonpb.Payloads
		require.NoError(t, proto.Unmarshal(data[1].GetData(), &payloads))
		var tw scheduler.TweakablePolicies
		require.NoError(t, payload.Decode(payloads.GetPayloads()[0], &tw))
		v = max(v, int(tw.Version))
	}
	return v
}

func replaySchedulerHistory(h *historypb.History) error {
	r := worker.NewWorkflowReplayer()
	r.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
	return r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), h)
}
