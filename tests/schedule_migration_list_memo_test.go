package tests

import (
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/service/worker/scheduler"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/protobuf/types/known/durationpb"
)

// V1->V2 migration must not carry V1's internal ScheduleInfo memo key into the V2 user memo,
// which ListSchedules would expose; SDK payload codecs that decode every memo field fail on it.
func (s *ScheduleMigrationTestSuite) TestScheduleMigrationV1ToV2ListMemo() {
	for _, tc := range []struct {
		name     string
		userMemo map[string]*commonpb.Payload
	}{
		{name: "no user memo"},
		{name: "with user memo", userMemo: map[string]*commonpb.Payload{"k": payload.EncodeString("v")}},
	} {
		s.RunSequential(tc.name, func(s *ScheduleMigrationTestSuite) {
			env := newScheduleEnv(s.T(), testcore.WithDynamicConfig(dynamicconfig.EnableChasm, true))
			ctx := s.Context()
			nsName := env.Namespace().String()
			nsID := env.NamespaceID().String()
			sid := testcore.RandomizeStr("sched-list-memo")

			var memo *commonpb.Memo
			if tc.userMemo != nil {
				memo = &commonpb.Memo{Fields: tc.userMemo}
			}

			env.OverrideDynamicConfig(dynamicconfig.EnableChasm, false)
			_, err := env.FrontendClient().CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{
				Namespace:  nsName,
				ScheduleId: sid,
				Schedule: &schedulepb.Schedule{
					Spec: &schedulepb.ScheduleSpec{
						Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}},
					},
					Action: &schedulepb.ScheduleAction{
						Action: &schedulepb.ScheduleAction_StartWorkflow{
							StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
								WorkflowId:   testcore.RandomizeStr("wf"),
								WorkflowType: &commonpb.WorkflowType{Name: "wt"},
								TaskQueue:    &taskqueuepb.TaskQueue{Name: "tq", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
							},
						},
					},
				},
				Identity:  "test",
				RequestId: uuid.NewString(),
				Memo:      memo,
			})
			s.NoError(err)
			v1WorkflowID := scheduler.WorkflowIDPrefix + sid

			describeV1 := func(t require.TestingT) *workflowpb.WorkflowExecutionInfo {
				desc, err := env.GetTestCluster().HistoryClient().DescribeWorkflowExecution(ctx,
					&historyservice.DescribeWorkflowExecutionRequest{
						NamespaceId: nsID,
						Request: &workflowservice.DescribeWorkflowExecutionRequest{
							Namespace: nsName,
							Execution: &commonpb.WorkflowExecution{WorkflowId: v1WorkflowID},
						},
					})
				require.NoError(t, err)
				return desc.GetWorkflowExecutionInfo()
			}

			// Wait for the per-namespace worker to run the V1 workflow.
			await.Require(ctx, s.T(), func(t *await.T) {
				require.Greater(t, describeV1(t).GetHistoryLength(), int64(3))
			}, 30*time.Second, 200*time.Millisecond)

			env.OverrideDynamicConfig(dynamicconfig.EnableChasm, true)
			env.OverrideDynamicConfig(dynamicconfig.EnableCHASMSchedulerMigration, true)
			_, err = env.AdminClient().MigrateSchedule(ctx, &adminservice.MigrateScheduleRequest{
				Namespace:  nsName,
				ScheduleId: sid,
				Target:     adminservice.MigrateScheduleRequest_SCHEDULER_TARGET_CHASM,
				Identity:   "test",
				RequestId:  uuid.NewString(),
			})
			s.NoError(err)

			await.Require(ctx, s.T(), func(t *await.T) {
				require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, describeV1(t).GetStatus())
			}, 30*time.Second, 200*time.Millisecond)

			// Wait for the V2 visibility record (Info.Spec is only set for V2 entries).
			var entry *schedulepb.ScheduleListEntry
			await.Require(ctx, s.T(), func(t *await.T) {
				resp, err := env.FrontendClient().ListSchedules(ctx, &workflowservice.ListSchedulesRequest{
					Namespace:       nsName,
					MaximumPageSize: 10,
				})
				require.NoError(t, err)
				require.Len(t, resp.GetSchedules(), 1)
				entry = resp.GetSchedules()[0]
				require.NotNil(t, entry.GetInfo().GetSpec())
			}, 30*time.Second, 200*time.Millisecond)

			s.Equal(sid, entry.GetScheduleId())
			s.NotContains(entry.GetMemo().GetFields(), scheduler.MemoFieldInfo)
			s.Equal(tc.userMemo == nil, len(entry.GetMemo().GetFields()) == 0)

			desc, err := env.FrontendClient().DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{
				Namespace: nsName, ScheduleId: sid,
			})
			s.NoError(err)
			s.NotContains(desc.GetMemo().GetFields(), scheduler.MemoFieldInfo)
		})
	}
}
