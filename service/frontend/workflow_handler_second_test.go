package frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	chasmspb "go.temporal.io/server/api/chasm/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	dc "go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/service/worker/scheduler"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
)

func TestCHASMSchedulerRoutingAndCreationGates(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		enableCreation    bool
		enableRouting     bool
		allowedExp        []string
		requestExperiment bool
		expectCreation    bool
		expectRouting     bool
	}{
		{
			name:           "routing-only config routes but does not create",
			enableCreation: false,
			enableRouting:  true,
			expectCreation: false,
			expectRouting:  true,
		},
		{
			name:           "creation config still enables both",
			enableCreation: true,
			enableRouting:  false,
			expectCreation: true,
			expectRouting:  true,
		},
		{
			name:              "experiment enables both",
			enableCreation:    false,
			enableRouting:     false,
			allowedExp:        []string{ChasmSchedulerExperiment},
			requestExperiment: true,
			expectCreation:    true,
			expectRouting:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			config := NewConfig(dc.NewNoopCollection(), 1)
			config.EnableCHASMSchedulerCreation = dc.GetBoolPropertyFnFilteredByNamespace(tc.enableCreation)
			config.CHASMSchedulerCreationRolloutPercent = dc.GetIntPropertyFnFilteredByNamespace(100)
			config.EnableCHASMSchedulerRouting = dc.GetBoolPropertyFnFilteredByNamespace(tc.enableRouting)
			config.AllowedExperiments = dc.GetTypedPropertyFnFilteredByNamespace(tc.allowedExp)

			wh := &WorkflowHandler{config: config}

			ctx := context.Background()
			if tc.requestExperiment {
				ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(headers.ExperimentHeaderName, ChasmSchedulerExperiment))
			}

			require.Equal(t, tc.expectCreation, wh.chasmSchedulerCreationEnabled(ctx, "test-namespace", "test-schedule"))
			require.Equal(t, tc.expectRouting, wh.chasmSchedulerEnabled(ctx, "test-namespace"))
		})
	}
}

func TestCHASMSchedulerCreationEnabledByDefault(t *testing.T) {
	t.Parallel()

	wh := &WorkflowHandler{config: NewConfig(dc.NewNoopCollection(), 1)}
	ctx := context.Background()

	require.True(t, wh.chasmSchedulerCreationEnabled(ctx, "test-namespace", "test-schedule"))
	require.True(t, wh.chasmSchedulerEnabled(ctx, "test-namespace"))
	require.True(t, wh.scheduleSentinelsEnabled("test-namespace"))
}

func TestListSchedulesChasmPreservesV2ScheduleIDs(t *testing.T) {
	controller := gomock.NewController(t)
	chasmVisibilityManager := chasm.NewMockVisibilityManager(controller)

	v2ListInfoPayload, err := payload.Encode(&schedulepb.ScheduleListInfo{Spec: &schedulepb.ScheduleSpec{}})
	require.NoError(t, err)
	v1ChasmMemoPayload, err := payload.Encode(&schedulepb.ScheduleListInfo{})
	require.NoError(t, err)
	v1ListInfoBytes, err := (&schedulepb.ScheduleListInfo{Spec: &schedulepb.ScheduleSpec{}}).Marshal()
	require.NoError(t, err)

	chasmVisibilityManager.EXPECT().ListExecutions(gomock.Any(), gomock.Any(), gomock.Any()).Return(
		&visibilityservice.ListChasmExecutionsResponse{Executions: []*chasmspb.VisibilityExecutionInfo{
			{BusinessId: "foo", ChasmMemo: v2ListInfoPayload},
			{BusinessId: scheduler.WorkflowIDPrefix + "foo", ChasmMemo: v2ListInfoPayload},
			{
				BusinessId: scheduler.WorkflowIDPrefix + "legacy",
				ChasmMemo:  v1ChasmMemoPayload,
				Memo: &commonpb.Memo{Fields: map[string]*commonpb.Payload{
					scheduler.MemoFieldInfo: payload.EncodeBytes(v1ListInfoBytes),
				}},
			},
		}}, nil,
	)

	wh := &WorkflowHandler{config: &Config{StripV2ScheduleInfoMemo: dc.GetBoolPropertyFnFilteredByNamespace(true)}}
	response, err := wh.listSchedulesChasm(
		chasm.NewVisibilityManagerContext(context.Background(), chasmVisibilityManager),
		&workflowservice.ListSchedulesRequest{MaximumPageSize: 10},
		"test-namespace",
		"test-namespace-id",
		"",
	)
	require.NoError(t, err)
	require.Equal(t, []string{"foo", scheduler.WorkflowIDPrefix + "foo", "legacy"}, []string{
		response.Schedules[0].ScheduleId,
		response.Schedules[1].ScheduleId,
		response.Schedules[2].ScheduleId,
	})
}

func TestListSchedulesChasmStripsScheduleInfoMemo(t *testing.T) {
	v2ListInfo, err := payload.Encode(&schedulepb.ScheduleListInfo{Spec: &schedulepb.ScheduleSpec{}})
	require.NoError(t, err)
	v1ChasmMemo, err := payload.Encode(&schedulepb.ScheduleListInfo{})
	require.NoError(t, err)
	v1ListInfoBytes, err := (&schedulepb.ScheduleListInfo{Spec: &schedulepb.ScheduleSpec{}}).Marshal()
	require.NoError(t, err)
	scheduleInfo := payload.EncodeBytes(v1ListInfoBytes)
	userValue := payload.EncodeString("v")

	for _, tc := range []struct {
		name          string
		chasmMemo     *commonpb.Payload
		memo          map[string]*commonpb.Payload
		stripDisabled bool
		wantFields    map[string]*commonpb.Payload
	}{
		{
			name:       "v2 migrated with leaked ScheduleInfo only",
			chasmMemo:  v2ListInfo,
			memo:       map[string]*commonpb.Payload{scheduler.MemoFieldInfo: scheduleInfo},
			wantFields: map[string]*commonpb.Payload{},
		},
		{
			name:       "v2 migrated with leaked ScheduleInfo and user memo",
			chasmMemo:  v2ListInfo,
			memo:       map[string]*commonpb.Payload{scheduler.MemoFieldInfo: scheduleInfo, "k": userValue},
			wantFields: map[string]*commonpb.Payload{"k": userValue},
		},
		{
			name:       "v2 with user memo only",
			chasmMemo:  v2ListInfo,
			memo:       map[string]*commonpb.Payload{"k": userValue},
			wantFields: map[string]*commonpb.Payload{"k": userValue},
		},
		{
			name:          "v2 migrated with leaked ScheduleInfo, kill switch off",
			chasmMemo:     v2ListInfo,
			memo:          map[string]*commonpb.Payload{scheduler.MemoFieldInfo: scheduleInfo, "k": userValue},
			stripDisabled: true,
			wantFields:    map[string]*commonpb.Payload{scheduler.MemoFieldInfo: scheduleInfo, "k": userValue},
		},
		{
			name:          "v1 with ScheduleInfo, kill switch off",
			chasmMemo:     v1ChasmMemo,
			memo:          map[string]*commonpb.Payload{scheduler.MemoFieldInfo: scheduleInfo, "k": userValue},
			stripDisabled: true,
			wantFields:    map[string]*commonpb.Payload{"k": userValue},
		},
		{
			name:       "v1 with ScheduleInfo and user memo",
			chasmMemo:  v1ChasmMemo,
			memo:       map[string]*commonpb.Payload{scheduler.MemoFieldInfo: scheduleInfo, "k": userValue},
			wantFields: map[string]*commonpb.Payload{"k": userValue},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chasmVisibilityManager := chasm.NewMockVisibilityManager(gomock.NewController(t))
			chasmVisibilityManager.EXPECT().ListExecutions(gomock.Any(), gomock.Any(), gomock.Any()).Return(
				&visibilityservice.ListChasmExecutionsResponse{Executions: []*chasmspb.VisibilityExecutionInfo{{
					BusinessId: "sched",
					ChasmMemo:  tc.chasmMemo,
					Memo:       &commonpb.Memo{Fields: tc.memo},
				}}}, nil,
			)

			wh := &WorkflowHandler{config: &Config{StripV2ScheduleInfoMemo: dc.GetBoolPropertyFnFilteredByNamespace(!tc.stripDisabled)}}
			response, err := wh.listSchedulesChasm(
				chasm.NewVisibilityManagerContext(context.Background(), chasmVisibilityManager),
				&workflowservice.ListSchedulesRequest{MaximumPageSize: 10},
				"test-namespace",
				"test-namespace-id",
				"",
			)
			require.NoError(t, err)
			require.Len(t, response.Schedules, 1)
			require.Equal(t, tc.wantFields, response.Schedules[0].GetMemo().GetFields())
			require.NotNil(t, response.Schedules[0].GetInfo().GetSpec())
		})
	}
}

func TestDescribeScheduleAnnotatesScheduledWorkflowWithTypes(t *testing.T) {
	makeWorkflowHandler := func(
		visibilityManager *manager.MockVisibilityManager,
		searchAttrProvider *searchattribute.MockProvider,
	) WorkflowHandler {
		h := WorkflowHandler{
			saMapperProvider: searchattribute.NewTestMapperProvider(&searchattribute.TestMapper{Namespace: "ns"}),
			visibilityMgr:    visibilityManager,
			saProvider:       searchAttrProvider,
		}
		return h
	}
	controller := gomock.NewController(t)
	visibilityManager := makeVisibilityManagerStub(controller)
	searchAttrProvider := makeSearchAttributesProviderStub(
		controller,
		map[string]enumspb.IndexedValueType{
			"Keyword01": enumspb.INDEXED_VALUE_TYPE_TEXT,
			"Bool01":    enumspb.INDEXED_VALUE_TYPE_BOOL,
		},
	)
	response := makeResponseWithScheduledWorkflowAttributes(
		map[string]string{"Keyword01": "keyword", "Bool01": "true"})

	h := makeWorkflowHandler(visibilityManager, searchAttrProvider)

	err := h.annotateSearchAttributesOfScheduledWorkflow(response, "ns")

	if err != nil {
		t.Fatalf("error %v", err)
	}
	assertScheduledWorkflowSearchAttributeHasAssociatedTypeOf(
		t, response, "Keyword01", enumspb.INDEXED_VALUE_TYPE_TEXT)
	assertScheduledWorkflowSearchAttributeHasAssociatedTypeOf(
		t, response, "Bool01", enumspb.INDEXED_VALUE_TYPE_BOOL)
}

func assertScheduledWorkflowSearchAttributeHasAssociatedTypeOf(
	t *testing.T,
	response *schedulespb.DescribeResponse,
	searchAttribute string,
	expectedType enumspb.IndexedValueType,
) {
	t.Helper()
	attributes := getScheduledWorkflowSearchAttributes(response)
	if attributes == nil || attributes.IndexedFields == nil {
		t.Fatal("response SearchAttributes or IndexedFields is nil")
	}
	key := "AliasFor" + searchAttribute
	field, ok := attributes.IndexedFields[key]
	if !ok {
		t.Fatalf("IndexedFields missing key %q", key)
	}
	actualAttributeType := field.Metadata[searchattribute.MetadataType]
	if string(actualAttributeType) != expectedType.String() {
		t.Errorf(
			"expected type %s for attribute %s, got %s",
			expectedType.String(),
			searchAttribute,
			string(actualAttributeType),
		)
	}
}

func getScheduledWorkflowSearchAttributes(response *schedulespb.DescribeResponse) *commonpb.SearchAttributes {
	return response.Schedule.Action.Action.(*schedulepb.ScheduleAction_StartWorkflow).StartWorkflow.SearchAttributes
}

func makeSearchAttributesProviderStub(
	controller *gomock.Controller,
	custom map[string]enumspb.IndexedValueType,
) *searchattribute.MockProvider {
	searchAttrProvider := searchattribute.NewMockProvider(controller)
	nameTypeMapStub := searchattribute.NewNameTypeMapStub(custom)
	searchAttrProvider.EXPECT().GetSearchAttributes("index", false).Return(nameTypeMapStub, nil).AnyTimes()
	return searchAttrProvider
}

func makeVisibilityManagerStub(controller *gomock.Controller) *manager.MockVisibilityManager {
	visibilityManager := manager.NewMockVisibilityManager(controller)
	visibilityManager.EXPECT().GetIndexName().Return("index").AnyTimes()
	return visibilityManager
}

func makeResponseWithScheduledWorkflowAttributes(nameValueMap map[string]string) *schedulespb.DescribeResponse {
	attributes := commonpb.SearchAttributes{
		IndexedFields: map[string]*commonpb.Payload{},
	}
	for name, value := range nameValueMap {
		attributes.IndexedFields["AliasFor"+name] = payload.EncodeString(value)
	}

	response := schedulespb.DescribeResponse{
		Schedule: &schedulepb.Schedule{
			Action: &schedulepb.ScheduleAction{
				Action: &schedulepb.ScheduleAction_StartWorkflow{
					StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
						SearchAttributes: &attributes,
					},
				},
			},
		},
	}
	return &response
}
