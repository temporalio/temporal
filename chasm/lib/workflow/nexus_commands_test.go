package workflow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/nexusoperation"
	nexusoperationpb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	"go.temporal.io/server/common/nexus/nexustest"
	"go.temporal.io/server/service/history/historybuilder"
	"go.temporal.io/server/service/history/tests"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type commandValidator struct {
	maxPayloadSize int
}

func (v commandValidator) IsValidPayloadSize(size int) bool {
	return size <= v.maxPayloadSize
}

type testContext struct {
	chasmCtx        *chasm.MockMutableContext
	wf              *Workflow
	backend         *chasm.MockNodeBackend
	execInfo        *persistencespb.WorkflowExecutionInfo
	scheduleHandler CommandHandler
	cancelHandler   CommandHandler
	history         *historypb.History
	registry        *Registry
	nexusProcessor  *chasm.NexusEndpointProcessor
	metricsCapture  *metricstest.Capture
}

func (tcx *testContext) setHasAnyBufferedEvent(value bool) {
	tcx.backend.HandleHasAnyBufferedEvent = func(filter historybuilder.BufferedEventFilter) bool {
		return value
	}
}

var defaultConfig = &nexusoperation.Config{
	EnableChasmNexusWorkflowOperations:         dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true),
	ChasmNexusWorkflowOperationsRolloutPercent: dynamicconfig.GetIntPropertyFnFilteredByNamespace(100),
	MaxServiceNameLength:                       dynamicconfig.GetIntPropertyFnFilteredByNamespace(len("service")),
	MaxOperationNameLength:                     dynamicconfig.GetIntPropertyFnFilteredByNamespace(len("op")),
	MaxConcurrentOperationsPerWorkflow:         dynamicconfig.GetIntPropertyFnFilteredByNamespace(2),
	MaxOperationHeaderSize:                     dynamicconfig.GetIntPropertyFnFilteredByNamespace(20),
	DisallowedOperationHeaders:                 dynamicconfig.GetTypedPropertyFn([]string{"request-timeout"}),
	TrackedHeaderPrefixes:                      dynamicconfig.GetTypedPropertyFnFilteredByNamespace([]string{"temporal-"}),
	RejectedHeaderPrefixes:                     dynamicconfig.GetTypedPropertyFnFilteredByNamespace([]string(nil)),
	MaxOperationScheduleToCloseTimeout:         dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Hour * 24),
}

func newTestContext(t *testing.T, cfg *nexusoperation.Config, workflowID ...string) testContext {
	wfID := ""
	if len(workflowID) > 0 {
		wfID = workflowID[0]
	}
	endpointReg := nexustest.FakeEndpointRegistry{
		OnGetByName: func(ctx context.Context, namespaceID namespace.ID, endpointName string) (*persistencespb.NexusEndpointEntry, error) {
			if endpointName == "endpoint caller namespace unauthorized" {
				return nil, serviceerror.NewPermissionDenied("caller namespace unauthorized", "")
			} else if endpointName != "endpoint" {
				return nil, serviceerror.NewNotFound("endpoint not found")
			}
			return &persistencespb.NexusEndpointEntry{Id: "endpoint-id"}, nil
		},
	}
	wfreg := NewRegistry()
	nexusProcessor := chasm.NewNexusEndpointProcessor()
	require.NoError(t, wfreg.Register(newNexusLibrary(cfg, nexusProcessor, log.NewTestLogger())))

	execInfo := &persistencespb.WorkflowExecutionInfo{}
	backend := &chasm.MockNodeBackend{
		HandleGetExecutionInfo: func() *persistencespb.WorkflowExecutionInfo {
			return execInfo
		},
		HandleGetNamespaceEntry: func() *namespace.Namespace {
			return tests.GlobalNamespaceEntry
		},
	}

	lastEventID := int64(4)
	history := &historypb.History{}
	backend.HandleAddHistoryEvent = func(t enumspb.EventType, setAttrs func(he *historypb.HistoryEvent)) *historypb.HistoryEvent {
		e := &historypb.HistoryEvent{
			Version:   1,
			EventId:   lastEventID,
			EventTime: timestamppb.Now(),
		}
		lastEventID++
		setAttrs(e)
		history.Events = append(history.Events, e)
		return e
	}

	metricsHandler := metricstest.NewCaptureHandler()
	metricsCapture := metricsHandler.StartCapture()
	t.Cleanup(func() { metricsHandler.StopCapture(metricsCapture) })

	chasmCtx := SetEventRegistryOnContext(&chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleMetricsHandler: func() metrics.Handler {
				return metricsHandler
			},
			HandleNamespaceEntry: func() *namespace.Namespace {
				return tests.GlobalNamespaceEntry
			},
			HandleEndpointByName: func(name string) (*persistencespb.NexusEndpointEntry, error) {
				return endpointReg.GetByName(context.Background(), tests.GlobalNamespaceEntry.ID(), name)
			},
			HandleExecutionKey: func() chasm.ExecutionKey {
				return chasm.ExecutionKey{
					NamespaceID: tests.GlobalNamespaceEntry.ID().String(),
					BusinessID:  wfID,
				}
			},
			GoCtx: context.WithValue(context.Background(), nexusoperation.OperationContextKey, &nexusoperation.OperationContext{MetricTagConfig: dynamicconfig.GetTypedPropertyFn(nexusoperation.NexusMetricTagConfig{})}),
		},
	}, wfreg)

	wf := &Workflow{
		MSPointer: chasm.NewMSPointer(backend),
	}

	scheduleHandler, ok := wfreg.CommandHandler(enumspb.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION)
	require.True(t, ok)
	cancelHandler, ok := wfreg.CommandHandler(enumspb.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION)
	require.True(t, ok)

	return testContext{
		chasmCtx:        chasmCtx,
		wf:              wf,
		backend:         backend,
		execInfo:        execInfo,
		history:         history,
		scheduleHandler: scheduleHandler,
		cancelHandler:   cancelHandler,
		registry:        wfreg,
		nexusProcessor:  nexusProcessor,
		metricsCapture:  metricsCapture,
	}
}

func TestHandleScheduleCommand(t *testing.T) {
	t.Run("chasm nexus not enabled", func(t *testing.T) {
		tcx := newTestContext(t, &nexusoperation.Config{
			EnableChasmNexusWorkflowOperations:         dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false),
			ChasmNexusWorkflowOperationsRolloutPercent: dynamicconfig.GetIntPropertyFnFilteredByNamespace(100),
		})
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.ErrorIs(t, err, ErrCommandNotSupported)
		require.Empty(t, tcx.history.Events)
	})

	validScheduleCmd := &commandpb.Command{
		Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
			ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
				Endpoint:  "endpoint",
				Service:   "service",
				Operation: "op",
			},
		},
	}

	t.Run("rollout percent 0 routes all operations to HSM", func(t *testing.T) {
		cfg := *defaultConfig
		cfg.ChasmNexusWorkflowOperationsRolloutPercent = dynamicconfig.GetIntPropertyFnFilteredByNamespace(0)
		tcx := newTestContext(t, &cfg, "any-workflow")
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, validScheduleCmd, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.ErrorIs(t, err, ErrCommandNotSupported)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("rollout percent 100 routes all operations to CHASM", func(t *testing.T) {
		cfg := *defaultConfig
		cfg.ChasmNexusWorkflowOperationsRolloutPercent = dynamicconfig.GetIntPropertyFnFilteredByNamespace(100)
		tcx := newTestContext(t, &cfg, "any-workflow")
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, validScheduleCmd, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
	})

	t.Run("rollout percent routes by workflow id", func(t *testing.T) {
		nsName := tests.GlobalNamespaceEntry.Name().String()
		const percent = 50
		// These IDs are pinned to opposite sides of the 50% rollout for this namespace.
		const insideID, outsideID = "wf-4", "wf-0"
		require.True(t, dynamicconfig.RolloutAccepts(fmt.Appendf(nil, "%s\x00%s", nsName, insideID), percent))
		require.False(t, dynamicconfig.RolloutAccepts(fmt.Appendf(nil, "%s\x00%s", nsName, outsideID), percent))

		cfg := *defaultConfig
		cfg.ChasmNexusWorkflowOperationsRolloutPercent = dynamicconfig.GetIntPropertyFnFilteredByNamespace(percent)

		scheduleFor := func(workflowID string) error {
			tcx := newTestContext(t, &cfg, workflowID)
			return tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, validScheduleCmd, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		}

		// A workflow inside the rollout routes to CHASM; one outside falls back to HSM.
		require.NoError(t, scheduleFor(insideID))
		require.ErrorIs(t, scheduleFor(outsideID), ErrCommandNotSupported)
	})

	t.Run("empty attributes", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("endpoint not found - rejected by config", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "not found",
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("caller namespace unauthorized", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint caller namespace unauthorized",
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("exceeds max service length", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "too long",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("exceeds max operation length", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "too long",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("exceeds max operation header size", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
					NexusHeader: map[string]string{
						"key1234567890": "value1234567890",
					},
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("invalid header keys", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
					NexusHeader: map[string]string{
						"request-timeout": "1s",
					},
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("header prefixes", func(t *testing.T) {
		newCommand := func() *commandpb.Command {
			return &commandpb.Command{
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  "endpoint",
						Service:   "service",
						Operation: "op",
						NexusHeader: map[string]string{
							"Temporal-Foo": "a",
							"temporal-bar": "b",
							"Tmprl-Baz":    "c",
						},
					},
				},
			}
		}
		requireRecorded := func(t *testing.T, capture *metricstest.Capture, rejected string, prefixes ...string) {
			recordings := capture.Snapshot()[nexusoperation.HeaderPrefixUsageCounter.Name()]
			require.Len(t, recordings, len(prefixes))
			recordedPrefixes := make([]string, len(recordings))
			for i, r := range recordings {
				require.Equal(t, int64(1), r.Value)
				require.Equal(t, tests.GlobalNamespaceEntry.Name().String(), r.Tags["namespace"])
				require.Equal(t, nexusoperation.HeaderPrefixSourceWorkflow, r.Tags["request_source"])
				require.Equal(t, rejected, r.Tags["rejected"])
				recordedPrefixes[i] = r.Tags["prefix"]
			}
			require.ElementsMatch(t, prefixes, recordedPrefixes)
		}
		newConfig := func(tracked, rejected []string) *nexusoperation.Config {
			cfg := *defaultConfig
			cfg.MaxOperationHeaderSize = dynamicconfig.GetIntPropertyFnFilteredByNamespace(100)
			cfg.TrackedHeaderPrefixes = dynamicconfig.GetTypedPropertyFnFilteredByNamespace(tracked)
			cfg.RejectedHeaderPrefixes = dynamicconfig.GetTypedPropertyFnFilteredByNamespace(rejected)
			return &cfg
		}

		t.Run("tracked with default prefix", func(t *testing.T) {
			tcx := newTestContext(t, newConfig([]string{"temporal-"}, nil))
			err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, newCommand(), CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
			require.NoError(t, err)
			require.Len(t, tcx.history.Events, 1)
			require.Equal(t,
				map[string]string{"temporal-foo": "a", "temporal-bar": "b", "tmprl-baz": "c"},
				tcx.history.Events[0].GetNexusOperationScheduledEventAttributes().GetNexusHeader(),
			)
			requireRecorded(t, tcx.metricsCapture, "false", "temporal-")
		})

		t.Run("tracks each matching prefix", func(t *testing.T) {
			tcx := newTestContext(t, newConfig([]string{"temporal-", "tmprl-", "unused-"}, nil))
			err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, newCommand(), CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
			require.NoError(t, err)
			requireRecorded(t, tcx.metricsCapture, "false", "temporal-", "tmprl-")
		})

		t.Run("not tracked without tracked prefixes", func(t *testing.T) {
			tcx := newTestContext(t, newConfig(nil, nil))
			err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, newCommand(), CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
			require.NoError(t, err)
			requireRecorded(t, tcx.metricsCapture, "false")
		})

		t.Run("rejected by config", func(t *testing.T) {
			tcx := newTestContext(t, newConfig([]string{"temporal-"}, []string{"tmprl-"}))
			err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, newCommand(), CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
			var failWFTErr FailWorkflowTaskError
			require.ErrorAs(t, err, &failWFTErr)
			require.False(t, failWFTErr.TerminateWorkflow)
			require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
			require.Contains(t, failWFTErr.Message, "rejected prefix")
			require.Contains(t, failWFTErr.Message, "tmprl-baz")
			require.Empty(t, tcx.history.Events)
			requireRecorded(t, tcx.metricsCapture, "true", "tmprl-")
		})

		t.Run("tracked when a later validation fails", func(t *testing.T) {
			cfg := newConfig([]string{"temporal-"}, nil)
			cfg.MaxConcurrentOperationsPerWorkflow = dynamicconfig.GetIntPropertyFnFilteredByNamespace(0)
			tcx := newTestContext(t, cfg)
			err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, newCommand(), CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
			var failWFTErr FailWorkflowTaskError
			require.ErrorAs(t, err, &failWFTErr)
			require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_PENDING_NEXUS_OPERATIONS_LIMIT_EXCEEDED, failWFTErr.Cause)
			requireRecorded(t, tcx.metricsCapture, "false", "temporal-")
		})
	})

	t.Run("exceeds max payload size", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
					Input: &commonpb.Payload{
						Data: []byte("ab"),
					},
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.True(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("exceeds max concurrent operations", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		tcx := newTestContext(t, defaultConfig)
		for range 2 {
			err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:  "endpoint",
						Service:   "service",
						Operation: "op",
					},
				},
			}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
			require.NoError(t, err)
		}
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_PENDING_NEXUS_OPERATIONS_LIMIT_EXCEEDED, failWFTErr.Cause)
		require.Len(t, tcx.history.Events, 2)
	})

	t.Run("schedule to close timeout capped by run timeout", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		tcx := newTestContext(t, defaultConfig)
		tcx.execInfo.WorkflowRunTimeout = durationpb.New(time.Hour)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:               "endpoint",
					Service:                "service",
					Operation:              "op",
					ScheduleToCloseTimeout: durationpb.New(time.Hour * 2),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		require.Equal(t, time.Hour, tcx.history.Events[0].GetNexusOperationScheduledEventAttributes().ScheduleToCloseTimeout.AsDuration())
	})

	t.Run("schedule to close timeout capped by dynamic config", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		cfg := *defaultConfig
		cfg.MaxOperationScheduleToCloseTimeout = dynamicconfig.GetDurationPropertyFnFilteredByNamespace(time.Minute)
		tcx := newTestContext(t, &cfg)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:               "endpoint",
					Service:                "service",
					Operation:              "op",
					ScheduleToCloseTimeout: durationpb.New(time.Hour),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		require.Equal(t, time.Minute, tcx.history.Events[0].GetNexusOperationScheduledEventAttributes().ScheduleToCloseTimeout.AsDuration())
	})

	timeoutCases := []struct {
		name               string
		workflowRunTimeout *durationpb.Duration
		commandTimeout     *durationpb.Duration
		expectedTimeout    *durationpb.Duration
	}{
		{
			name:               "operation timeout defaults to workflow run timeout",
			workflowRunTimeout: durationpb.New(time.Minute),
			commandTimeout:     nil,
			expectedTimeout:    durationpb.New(time.Minute),
		},
		{
			name:               "operation timeout trimmed to workflow run timeout",
			workflowRunTimeout: durationpb.New(time.Minute),
			commandTimeout:     durationpb.New(time.Hour),
			expectedTimeout:    durationpb.New(time.Minute),
		},
		{
			name:               "operation timeout left as is if less than workflow run timeout",
			workflowRunTimeout: durationpb.New(time.Minute),
			commandTimeout:     durationpb.New(time.Second),
			expectedTimeout:    durationpb.New(time.Second),
		},
		{
			name:               "operation timeout left as is if no workflow run timeout",
			workflowRunTimeout: nil,
			commandTimeout:     durationpb.New(time.Second),
			expectedTimeout:    durationpb.New(time.Second),
		},
	}
	for _, tc := range timeoutCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Skip("requires TransitionScheduled implementation")
			tcx := newTestContext(t, defaultConfig)

			tcx.execInfo.WorkflowRunTimeout = tc.workflowRunTimeout
			err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
				Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
					ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
						Endpoint:               "endpoint",
						Service:                "service",
						Operation:              "op",
						ScheduleToCloseTimeout: tc.commandTimeout,
					},
				},
			}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
			require.NoError(t, err)
			require.Len(t, tcx.history.Events, 1)
			require.Equal(t, tc.expectedTimeout.AsDuration(), tcx.history.Events[0].GetNexusOperationScheduledEventAttributes().ScheduleToCloseTimeout.AsDuration())
		})
	}

	t.Run("invalid schedule-to-start timeout", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:               "endpoint",
					Service:                "service",
					Operation:              "op",
					ScheduleToStartTimeout: durationpb.New(-1 * time.Second),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("invalid start-to-close timeout", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:            "endpoint",
					Service:             "service",
					Operation:           "op",
					StartToCloseTimeout: durationpb.New(-1 * time.Second),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("schedule-to-start timeout trimmed to schedule-to-close timeout", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:               "endpoint",
					Service:                "service",
					Operation:              "op",
					ScheduleToCloseTimeout: durationpb.New(30 * time.Minute),
					ScheduleToStartTimeout: durationpb.New(time.Hour),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		eAttrs := tcx.history.Events[0].GetNexusOperationScheduledEventAttributes()
		require.Equal(t, 30*time.Minute, eAttrs.ScheduleToStartTimeout.AsDuration())
		require.Equal(t, 30*time.Minute, eAttrs.ScheduleToCloseTimeout.AsDuration())
	})

	t.Run("start-to-close timeout trimmed to schedule-to-close timeout", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:               "endpoint",
					Service:                "service",
					Operation:              "op",
					ScheduleToCloseTimeout: durationpb.New(30 * time.Minute),
					StartToCloseTimeout:    durationpb.New(time.Hour),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		eAttrs := tcx.history.Events[0].GetNexusOperationScheduledEventAttributes()
		require.Equal(t, 30*time.Minute, eAttrs.StartToCloseTimeout.AsDuration())
		require.Equal(t, 30*time.Minute, eAttrs.ScheduleToCloseTimeout.AsDuration())
	})

	t.Run("both secondary timeouts trimmed to schedule-to-close timeout", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:               "endpoint",
					Service:                "service",
					Operation:              "op",
					ScheduleToCloseTimeout: durationpb.New(30 * time.Minute),
					ScheduleToStartTimeout: durationpb.New(time.Hour),
					StartToCloseTimeout:    durationpb.New(2 * time.Hour),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		eAttrs := tcx.history.Events[0].GetNexusOperationScheduledEventAttributes()
		require.Equal(t, 30*time.Minute, eAttrs.ScheduleToStartTimeout.AsDuration())
		require.Equal(t, 30*time.Minute, eAttrs.StartToCloseTimeout.AsDuration())
		require.Equal(t, 30*time.Minute, eAttrs.ScheduleToCloseTimeout.AsDuration())
	})

	t.Run("secondary timeouts not trimmed when less than schedule-to-close timeout", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:               "endpoint",
					Service:                "service",
					Operation:              "op",
					ScheduleToCloseTimeout: durationpb.New(time.Hour),
					ScheduleToStartTimeout: durationpb.New(20 * time.Minute),
					StartToCloseTimeout:    durationpb.New(30 * time.Minute),
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		eAttrs := tcx.history.Events[0].GetNexusOperationScheduledEventAttributes()
		require.Equal(t, 20*time.Minute, eAttrs.ScheduleToStartTimeout.AsDuration())
		require.Equal(t, 30*time.Minute, eAttrs.StartToCloseTimeout.AsDuration())
		require.Equal(t, time.Hour, eAttrs.ScheduleToCloseTimeout.AsDuration())
	})

	t.Run("sets event attributes with UserMetadata and creates an operation component", func(t *testing.T) {
		t.Skip("requires TransitionScheduled implementation")
		tcx := newTestContext(t, defaultConfig)
		cAttrs := &commandpb.ScheduleNexusOperationCommandAttributes{
			Endpoint:  "endpoint",
			Service:   "service",
			Operation: "op",
			Input:     &commonpb.Payload{},
			NexusHeader: map[string]string{
				"key": "value",
			},
			ScheduleToCloseTimeout: durationpb.New(time.Hour),
		}
		userMetadata := &sdkpb.UserMetadata{
			Summary: &commonpb.Payload{
				Metadata: map[string][]byte{"test_key": []byte(`test_val`)},
				Data:     []byte(`Test summary Data`),
			},
			Details: &commonpb.Payload{
				Metadata: map[string][]byte{"test_key": []byte(`test_val`)},
				Data:     []byte(`Test Details Data`),
			},
		}
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: cAttrs,
			},
			UserMetadata: userMetadata,
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)

		event := tcx.history.Events[0]
		eAttrs := event.GetNexusOperationScheduledEventAttributes()
		require.Equal(t, cAttrs.Service, eAttrs.Service)
		require.Equal(t, cAttrs.Operation, eAttrs.Operation)
		require.Equal(t, cAttrs.Input, eAttrs.Input)
		require.Equal(t, cAttrs.ScheduleToCloseTimeout, eAttrs.ScheduleToCloseTimeout)
		require.Equal(t, cAttrs.NexusHeader, eAttrs.NexusHeader)
		require.Equal(t, int64(1), eAttrs.WorkflowTaskCompletedEventId)

		opField, ok := tcx.wf.Operations[event.EventId]
		require.True(t, ok)
		op := opField.Get(tcx.chasmCtx)
		require.Equal(t, nexusoperationpb.OPERATION_STATUS_SCHEDULED, op.Status)

		opParentData := &workflowpb.NexusOperationParentData{}
		require.NoError(t, op.ParentData.UnmarshalTo(opParentData))
		require.EqualExportedValues(t, &workflowpb.NexusOperationParentData{
			ScheduledEventId:    event.EventId,
			ScheduledEventToken: []byte("test token"),
		}, opParentData)
		require.EqualExportedValues(t, userMetadata, event.UserMetadata)
	})

	t.Run("__temporal_system endpoint does not accept headers", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:    commonnexus.SystemEndpoint,
					Service:     "service",
					Operation:   "op",
					NexusHeader: map[string]string{"key": "value"},
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("__temporal_system endpoint is validated", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  commonnexus.SystemEndpoint,
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Contains(t, failWFTErr.Message, "not found")
		require.Empty(t, tcx.history.Events)
	})

	t.Run("__temporal_system endpoint rejects internal-only operations", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		sp := chasm.NewNexusServiceProcessor("service")
		sp.MustRegisterOperation("op", chasm.NewRegisterableNexusOperationProcessor(
			internalOnlyTestProcessor{}, chasm.WithInternalCallersOnly()))
		tcx.nexusProcessor.MustRegisterServiceProcessor(sp)

		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  commonnexus.SystemEndpoint,
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Contains(t, failWFTErr.Message, "can't be called from a workflow")
		require.Empty(t, tcx.history.Events)
	})
}

// internalOnlyTestProcessor accepts any input. Registered with chasm.WithInternalCallersOnly, it is never reached
// from a workflow command.
type internalOnlyTestProcessor struct{}

func (internalOnlyTestProcessor) ProcessInput(chasm.NexusOperationProcessorContext, string) (*chasm.NexusOperationProcessorResult, error) {
	return &chasm.NexusOperationProcessorResult{}, nil
}

func TestHandleCancelCommand(t *testing.T) {
	t.Run("empty attributes", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.cancelHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.False(t, failWFTErr.TerminateWorkflow)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("operation not in chasm tree defers to hsm", func(t *testing.T) {
		// The operation is not in the CHASM tree (it lives in HSM, or does not exist) and no terminal event is
		// buffered for it. The handler must defer to the HSM command handler via ErrCommandTargetNotFound rather than
		// failing the workflow task, so cancelation follows the tree that owns the operation.
		tcx := newTestContext(t, defaultConfig)
		err := tcx.cancelHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
				RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
					ScheduledEventId: 5,
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.ErrorIs(t, err, ErrCommandTargetNotFound)
		require.Empty(t, tcx.history.Events)
	})

	t.Run("operation already completed", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)

		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		event := tcx.history.Events[0]

		// TODO: Complete the operation using CHASM equivalent of CompletedEventDefinition.
		tcx.wf.removeNexusOperation(event.EventId)

		// The operation is no longer in the CHASM tree, so the handler defers to the HSM command handler
		// via ErrCommandTargetNotFound.
		err = tcx.cancelHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
				RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
					ScheduledEventId: event.EventId,
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.ErrorIs(t, err, ErrCommandTargetNotFound)
		require.Len(t, tcx.history.Events, 1) // Only scheduled event should be recorded.
	})

	t.Run("operation already completed - completion buffered", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		tcx.setHasAnyBufferedEvent(true) // simulate buffered terminal event

		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		event := tcx.history.Events[0]

		// TODO: Complete the operation using CHASM equivalent of CompletedEventDefinition.
		tcx.wf.removeNexusOperation(event.EventId)

		// Try to cancel - should succeed because there's a buffered completion.
		err = tcx.cancelHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
				RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
					ScheduledEventId: event.EventId,
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 2) // Both scheduled and cancel requested events should be recorded.
		crAttrs := tcx.history.Events[1].GetNexusOperationCancelRequestedEventAttributes()
		require.Equal(t, event.EventId, crAttrs.ScheduledEventId)
	})

	t.Run("sets event attributes with UserMetadata and spawns cancelation child", func(t *testing.T) {
		tcx := newTestContext(t, defaultConfig)
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)

		// TODO: Replace with CHASM equivalent of ScheduledEventDefinition.Apply().
		event := tcx.history.Events[0]
		op := tcx.wf.Operations[event.EventId].Get(tcx.chasmCtx)
		op.SetStateMachineState(nexusoperationpb.OPERATION_STATUS_SCHEDULED)

		userMetadata := &sdkpb.UserMetadata{
			Summary: &commonpb.Payload{
				Metadata: map[string][]byte{"test_key": []byte(`test_val`)},
				Data:     []byte(`Test summary Data`),
			},
			Details: &commonpb.Payload{
				Metadata: map[string][]byte{"test_key": []byte(`test_val`)},
				Data:     []byte(`Test Details Data`),
			},
		}
		require.Len(t, tcx.history.Events, 1)

		err = tcx.cancelHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
				RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
					ScheduledEventId: event.EventId,
				},
			},
			UserMetadata: userMetadata,
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)

		opField, operationFound := tcx.wf.Operations[event.EventId]
		require.True(t, operationFound)

		require.Len(t, tcx.history.Events, 2)
		crAttrs := tcx.history.Events[1].GetNexusOperationCancelRequestedEventAttributes()
		require.Equal(t, event.EventId, crAttrs.ScheduledEventId)
		require.Equal(t, int64(1), crAttrs.WorkflowTaskCompletedEventId)
		savedUserMetadata := tcx.history.Events[1].GetUserMetadata()
		require.EqualExportedValues(t, userMetadata, savedUserMetadata)

		// Verify cancelation child component exists and has correct parent info.
		op = opField.Get(tcx.chasmCtx)
		cancellation, hasCancellation := op.Cancellation.TryGet(tcx.chasmCtx)
		require.True(t, hasCancellation)
		cancelParentData := &workflowpb.NexusCancellationParentData{}
		require.NoError(t, cancellation.ParentData.UnmarshalTo(cancelParentData))
		require.EqualExportedValues(t, &workflowpb.NexusCancellationParentData{
			RequestedEventId: tcx.history.Events[1].EventId,
		}, cancelParentData)
	})
}

func TestOperationNodeDeletionOnTerminalEvents(t *testing.T) {
	t.Skip("requires CHASM operation lifecycle implementation")

	scheduleOperation := func(t *testing.T, tcx testContext) (scheduledEvent *historypb.HistoryEvent, nodeID int64) {
		err := tcx.scheduleHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 100}, &commandpb.Command{
			Attributes: &commandpb.Command_ScheduleNexusOperationCommandAttributes{
				ScheduleNexusOperationCommandAttributes: &commandpb.ScheduleNexusOperationCommandAttributes{
					Endpoint:  "endpoint",
					Service:   "service",
					Operation: "op",
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 1})
		require.NoError(t, err)
		require.Len(t, tcx.history.Events, 1)
		scheduledEvent = tcx.history.Events[0]

		nodeID = scheduledEvent.EventId
		_, ok := tcx.wf.Operations[nodeID]
		require.True(t, ok)
		return
	}

	applyTerminalEventAndAssertDeletion := func(
		t *testing.T,
		tcx testContext,
		scheduledEventID int64,
		eventType enumspb.EventType,
		eventAttr any,
	) {
		nodeID := scheduledEventID

		event := &historypb.HistoryEvent{
			Version:   1,
			EventId:   scheduledEventID + 1,
			EventType: eventType,
			EventTime: timestamppb.Now(),
		}

		switch eventType { //nolint:exhaustive
		case enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED:
			event.Attributes = &historypb.HistoryEvent_NexusOperationCompletedEventAttributes{
				NexusOperationCompletedEventAttributes: eventAttr.(*historypb.NexusOperationCompletedEventAttributes),
			}
		case enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED:
			event.Attributes = &historypb.HistoryEvent_NexusOperationFailedEventAttributes{
				NexusOperationFailedEventAttributes: eventAttr.(*historypb.NexusOperationFailedEventAttributes),
			}
		case enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCELED:
			event.Attributes = &historypb.HistoryEvent_NexusOperationCanceledEventAttributes{
				NexusOperationCanceledEventAttributes: eventAttr.(*historypb.NexusOperationCanceledEventAttributes),
			}
		case enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT:
			event.Attributes = &historypb.HistoryEvent_NexusOperationTimedOutEventAttributes{
				NexusOperationTimedOutEventAttributes: eventAttr.(*historypb.NexusOperationTimedOutEventAttributes),
			}
		default:
			panic(fmt.Sprintf("unexpected event type in test: %v", eventType))
		}

		// TODO: Apply the terminal event using CHASM equivalent of HSM EventDefinition.
		_ = event

		_, ok := tcx.wf.Operations[nodeID]
		require.False(t, ok, "operation should be deleted after terminal event")

		err := tcx.cancelHandler(tcx.chasmCtx, tcx.wf, commandValidator{maxPayloadSize: 1}, &commandpb.Command{
			Attributes: &commandpb.Command_RequestCancelNexusOperationCommandAttributes{
				RequestCancelNexusOperationCommandAttributes: &commandpb.RequestCancelNexusOperationCommandAttributes{
					ScheduledEventId: scheduledEventID,
				},
			},
		}, CommandHandlerOptions{WorkflowTaskCompletedEventID: 2})
		var failWFTErr FailWorkflowTaskError
		require.ErrorAs(t, err, &failWFTErr)
		require.Equal(t, enumspb.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES, failWFTErr.Cause)
		require.Len(t, tcx.history.Events, 1, "no new events after attempting to cancel a terminated operation")
	}

	cases := []struct {
		name      string
		eventType enumspb.EventType
		eventAttr any
	}{
		{
			name:      "completed event deletes node",
			eventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
			eventAttr: &historypb.NexusOperationCompletedEventAttributes{},
		},
		{
			name:      "failed event deletes node",
			eventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_FAILED,
			eventAttr: &historypb.NexusOperationFailedEventAttributes{},
		},
		{
			name:      "canceled event deletes node",
			eventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
			eventAttr: &historypb.NexusOperationCanceledEventAttributes{},
		},
		{
			name:      "timed out event deletes node",
			eventType: enumspb.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
			eventAttr: &historypb.NexusOperationTimedOutEventAttributes{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tcx := newTestContext(t, defaultConfig)
			scheduledEvent, _ := scheduleOperation(t, tcx)

			switch a := tc.eventAttr.(type) {
			case *historypb.NexusOperationCompletedEventAttributes:
				a.ScheduledEventId = scheduledEvent.EventId
			case *historypb.NexusOperationFailedEventAttributes:
				a.ScheduledEventId = scheduledEvent.EventId
			case *historypb.NexusOperationCanceledEventAttributes:
				a.ScheduledEventId = scheduledEvent.EventId
			case *historypb.NexusOperationTimedOutEventAttributes:
				a.ScheduledEventId = scheduledEvent.EventId
			default:
				t.Fatalf("unexpected event attribute type: %T", tc.eventAttr)
			}

			applyTerminalEventAndAssertDeletion(t, tcx, scheduledEvent.EventId, tc.eventType, tc.eventAttr)
		})
	}
}
