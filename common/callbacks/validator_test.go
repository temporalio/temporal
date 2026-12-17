package callbacks

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"

	nexussdk "github.com/nexus-rpc/sdk-go/nexus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally/v4"
	tallyprometheus "github.com/uber-go/tally/v4/prometheus"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/links"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/nexus"
	"go.uber.org/mock/gomock"
)

func newNexusCallback() *commonpb.Callback {
	return &commonpb.Callback{
		Variant: &commonpb.Callback_Nexus_{
			Nexus: &commonpb.Callback_Nexus{
				Url: "https://nexus.ex.xxxxx.cluster.tmprl.cloud:7243/Namespaces/ex.xxxxx/nexus/callback",
				Header: map[string]string{
					"Nexus-Operation-State": "succeeded",
					"Content-Type":          "application/json",
				},
			},
		},
	}
}

func newNexusHandlerCallback() *commonpb.Callback {
	return &commonpb.Callback{
		Variant: &commonpb.Callback_NexusHandler_{
			NexusHandler: &commonpb.Callback_NexusHandler{
				TaskQueueName: "wc-queue",
				Service:       "CompletionService",
				Operation:     "DeliverAsWebhook",
				SourceContext: &commonpb.Payload{Data: []byte("data")},
			},
		},
	}
}

func newValidatorConfig() ValidatorConfig {
	allowAllAddresses := AddressMatchRules{
		Rules: []AddressMatchRule{
			{Regexp: regexp.MustCompile(`.*`), AllowInsecure: true},
		},
	}
	return ValidatorConfig{
		MaxCallbacksPerExecution:         func(string) int { return 10 },
		TotalCallbacksMaxSize:            func(string) int { return 2 * 1024 * 1024 },
		MaxIDLengthLimit:                 func() int { return 10 },
		URLMaxLength:                     func(string) int { return 1000 },
		HeaderMaxSize:                    func(string) int { return 4096 },
		EndpointRules:                    func(string) AddressMatchRules { return allowAllAddresses },
		RejectNexusSystemHeaders:         func(string) bool { return false },
		MaxServiceNameLength:             func(string) int { return 40 },
		MaxOperationNameLength:           func(string) int { return 40 },
		NexusHandlerSourceContextMaxSize: func(string) int { return 1000 },
	}
}

func mustNewValidator(t *testing.T, cfg ValidatorConfig) Validator {
	t.Helper()
	v, err := NewValidator(cfg, nil, metrics.NoopMetricsHandler, log.NewNoopLogger())
	require.NoError(t, err)
	return v
}

func TestValidatorConfigValidate(t *testing.T) {
	cfg := newValidatorConfig()
	cfg.URLMaxLength = nil
	cfg.EndpointRules = nil

	_, err := NewValidator(cfg, nil, metrics.NoopMetricsHandler, log.NewNoopLogger())
	require.EqualError(t, err, "missing required fields: [URLMaxLength EndpointRules]")
}

// Every field of ValidatorConfig is required, and Validate names each missing one explicitly. A
// field added to the struct but not to Validate stays nil and panics at request time instead of
// failing at startup. Optional or non-nilable fields would need a different check.
func TestValidatorConfigValidateNamesEveryField(t *testing.T) {
	var fields []string
	for field := range reflect.TypeFor[ValidatorConfig]().Fields() {
		fields = append(fields, field.Name)
	}

	_, err := NewValidator(ValidatorConfig{}, nil, metrics.NoopMetricsHandler, log.NewNoopLogger())
	require.EqualError(t, err, fmt.Sprintf("missing required fields: %v", fields))
}

func TestValidateCallbacks(t *testing.T) {
	ctx := context.Background()

	opts := ValidatorOptions{
		EnabledKinds: []Kind{KindNexus, KindNexusHandler},
	}
	v := mustNewValidator(t, newValidatorConfig())

	t.Run("EmptyCallbacksNoError", func(t *testing.T) {
		err := v.Validate(ctx, "ns", nil, opts)
		require.NoError(t, err)
	})

	t.Run("ValidNexusCallback", func(t *testing.T) {
		cbs := []*commonpb.Callback{
			newNexusCallback(),
		}

		err := v.Validate(ctx, "ns", cbs, opts)
		require.NoError(t, err)
	})

	t.Run("ValidNexusHandlerCallback", func(t *testing.T) {
		cbs := []*commonpb.Callback{
			newNexusHandlerCallback(),
		}
		require.NoError(t, v.Validate(ctx, "ns", cbs, opts))
	})

	t.Run("InternalCallbacksFail", func(t *testing.T) {
		cbs := []*commonpb.Callback{
			{
				Variant: &commonpb.Callback_Internal_{
					Internal: &commonpb.Callback_Internal{},
				},
			},
		}

		err := v.Validate(ctx, "ns", cbs, opts)
		require.Error(t, err)
		require.ErrorContains(t, err, "unknown callback variant")
	})

	t.Run("TooManyCallbacks", func(t *testing.T) {
		cbs := []*commonpb.Callback{
			newNexusCallback(),
			newNexusCallback(),
		}

		cfg := newValidatorConfig()
		cfg.MaxCallbacksPerExecution = func(string) int { return 1 }
		v := mustNewValidator(t, cfg)

		err := v.Validate(ctx, "ns", cbs, opts)
		var invalidArgErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgErr)
		require.ErrorContains(t, err, "cannot attach more than 1 callbacks")
	})

	t.Run("URLTooLong", func(t *testing.T) {
		nexusCb := newNexusCallback()
		nexusCb.GetNexus().Url = "http://localhost/" + string(make([]byte, 51))
		cbs := []*commonpb.Callback{
			newNexusCallback(),
			nexusCb,
		}

		cfg := newValidatorConfig()
		cfg.URLMaxLength = func(string) int { return 50 }
		v := mustNewValidator(t, cfg)

		err := v.Validate(ctx, "ns", cbs, opts)
		var invalidArgErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgErr)
		require.ErrorContains(t, err, "invalid url: url length longer than max length allowed of 50")
	})

	t.Run("HeaderTooLarge", func(t *testing.T) {
		nexusCb := newNexusCallback()
		nexusCb.GetNexus().Header = map[string]string{"X-Large": string(make([]byte, 5000))}
		cbs := []*commonpb.Callback{
			nexusCb,
		}

		err := v.Validate(ctx, "ns", cbs, opts)
		var invalidArgErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgErr)
		require.ErrorContains(t, err, "invalid header: header size longer than max allowed size of 4096")
	})

	t.Run("HeaderKeysNormalizedToLowercase", func(t *testing.T) {
		nexusCb := newNexusCallback()
		nexusCb.GetNexus().Header = map[string]string{
			"Content-Type": "application/json",
			"X-Custom":     "value",
		}
		cbs := []*commonpb.Callback{
			nexusCb,
		}

		err := v.Validate(ctx, "ns", cbs, opts)
		require.NoError(t, err)

		// Mutation is in-place.
		nexus := nexusCb.GetNexus()
		require.Equal(t, "application/json", nexus.Header["content-type"])
		require.Equal(t, "value", nexus.Header["x-custom"])
		_, hasMixed := nexus.Header["Content-Type"]
		require.False(t, hasMixed)
	})

	t.Run("URLNotInAllowlist", func(t *testing.T) {
		cbs := []*commonpb.Callback{
			newNexusCallback(),
		}

		cfg := newValidatorConfig()
		cfg.EndpointRules = func(string) AddressMatchRules {
			// No rules in the allow list.
			return AddressMatchRules{}
		}
		v := mustNewValidator(t, cfg)

		err := v.Validate(ctx, "ns", cbs, opts)
		var invalidArgErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgErr)
		require.ErrorContains(t, err, "does not match any configured callback address")
	})

	t.Run("UnsupportedVariant", func(t *testing.T) {
		cbs := []*commonpb.Callback{
			{
				Variant: nil,
			},
		}

		err := v.Validate(ctx, "ns", cbs, opts)
		var unimplementedErr *serviceerror.Unimplemented
		require.ErrorAs(t, err, &unimplementedErr)
		require.Contains(t, err.Error(), "unknown callback variant")
	})
}

func TestNexusCallbackHeaderPolicy(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name         string
		url          string
		headers      map[string]string
		reject       bool
		wantRejected bool
		wantErr      string
		wantMetric   bool
		wantURLType  string
	}{
		{name: "observe HTTP headers", headers: map[string]string{"X-Token": "secret"}, wantMetric: true, wantURLType: "http"},
		{name: "observe system headers", url: nexus.SystemCallbackURL, headers: map[string]string{"X-Token": "secret"}, wantMetric: true, wantURLType: "system"},
		{name: "allow headerless callback", reject: true},
		{name: "allow standard system token", url: nexus.SystemCallbackURL, headers: map[string]string{nexus.CallbackTokenHeader: "token"}, reject: true},
		{name: "allow workflow SDK headers", url: nexus.SystemCallbackURL, headers: map[string]string{nexus.CallbackTokenHeader: "token", nexussdk.HeaderOperationToken: "operation-token", "nexus-operation-id": "operation-id"}, reject: true},
		{name: "allow activity SDK headers", url: nexus.SystemCallbackURL, headers: map[string]string{nexus.CallbackTokenHeader: "token", nexussdk.HeaderOperationToken: "operation-token"}, reject: true},
		{name: "allow standard token on external callback", url: "https://example.com/callback", headers: map[string]string{nexus.CallbackTokenHeader: "token"}, reject: true},
		{name: "allow SDK headers on external callback", url: "https://example.com/callback", headers: map[string]string{nexus.CallbackTokenHeader: "token", nexussdk.HeaderOperationToken: "operation-token"}, reject: true},
		{name: "reject extra system header", url: nexus.SystemCallbackURL, headers: map[string]string{nexus.CallbackTokenHeader: "token", "X-Auth": "secret"}, reject: true, wantRejected: true, wantErr: "nexus callback headers are not allowed", wantMetric: true, wantURLType: "system"},
		{name: "allow extra HTTP header", url: "https://example.com/callback", headers: map[string]string{nexus.CallbackTokenHeader: "token", "X-Auth": "secret"}, reject: true, wantMetric: true, wantURLType: "http"},
		{name: "exclude internal callback", url: chasm.NexusCompletionHandlerURL, headers: map[string]string{nexus.CallbackTokenHeader: "invalid"}, reject: true, wantErr: "invalid internal callback component reference"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			defer metricsHandler.StopCapture(capture)
			cfg := newValidatorConfig()
			cfg.RejectNexusSystemHeaders = func(string) bool { return tc.reject }
			cb := newNexusCallback()
			if tc.url != "" {
				cb.GetNexus().Url = tc.url
			}
			cb.GetNexus().Header = tc.headers
			v, err := NewValidator(cfg, nil, metricsHandler, log.NewNoopLogger())
			require.NoError(t, err)
			err = v.Validate(context.Background(), "ns", []*commonpb.Callback{cb}, ValidatorOptions{EnabledKinds: []Kind{KindNexus}})
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
			recordings := capture.Snapshot()[NexusHeaderUsageCounter.Name()]
			if !tc.wantMetric {
				require.Empty(t, recordings)
				return
			}
			require.Len(t, recordings, 1)
			require.Equal(t, int64(1), recordings[0].Value)
			require.NotContains(t, recordings[0].Tags, "namespace")
			require.Equal(t, fmt.Sprint(tc.wantRejected), recordings[0].Tags["rejected"])
			require.Equal(t, tc.wantURLType, recordings[0].Tags["callback_url_type"])
		})
	}
}

func TestValidateNexusHandlerCallback(t *testing.T) {
	ctx := context.Background()

	cfg := newValidatorConfig()
	v := mustNewValidator(t, cfg)
	opts := ValidatorOptions{
		EnabledKinds: []Kind{KindNexus, KindNexusHandler},
	}

	for _, tc := range []struct {
		name   string
		mutate func(*commonpb.Callback_NexusHandler)
		errMsg string
	}{
		{
			name:   "task_queue is not set",
			mutate: func(nh *commonpb.Callback_NexusHandler) { nh.TaskQueueName = "" },
			errMsg: "taskQueue is not set",
		},
		{
			name:   "task_queue length exceeds limit",
			mutate: func(nh *commonpb.Callback_NexusHandler) { nh.TaskQueueName = strings.Repeat("x", 11) },
			errMsg: "taskQueue length exceeds limit",
		},
		{
			name:   "task_queue uses reserved prefix",
			mutate: func(nh *commonpb.Callback_NexusHandler) { nh.TaskQueueName = "/_sys/tq" },
			errMsg: "task queue name cannot start with reserved prefix /_sys/",
		},
		{
			name:   "service is required",
			mutate: func(nh *commonpb.Callback_NexusHandler) { nh.Service = "" },
			errMsg: "service is required",
		},
		{
			name:   "service length",
			mutate: func(nh *commonpb.Callback_NexusHandler) { nh.Service = strings.Repeat("x", 41) },
			errMsg: "service exceeds length limit",
		},
		{
			name:   "operation is required",
			mutate: func(nh *commonpb.Callback_NexusHandler) { nh.Operation = "" },
			errMsg: "operation is required",
		},
		{
			name:   "operation length",
			mutate: func(nh *commonpb.Callback_NexusHandler) { nh.Operation = strings.Repeat("x", 41) },
			errMsg: "operation exceeds length limit",
		},
		{
			name: "source_context size",
			mutate: func(nh *commonpb.Callback_NexusHandler) {
				nh.SourceContext = &commonpb.Payload{Data: []byte(strings.Repeat("x", 1001))}
			},
			errMsg: "source_context exceeds size limit",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cb := newNexusHandlerCallback()
			tc.mutate(cb.GetNexusHandler())

			cbs := []*commonpb.Callback{
				cb,
			}

			err := v.Validate(ctx, "ns", cbs, opts)
			var invalidArgErr *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgErr)
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

func TestValidateEnabledKinds(t *testing.T) {
	ctx := context.Background()
	v := mustNewValidator(t, newValidatorConfig())
	nexusCb := newNexusCallback()
	nexusHandlerCb := newNexusHandlerCallback()

	allowAllKindsOpts := ValidatorOptions{
		EnabledKinds: []Kind{KindNexus, KindNexusHandler},
	}
	nexusOnlyOpts := ValidatorOptions{
		EnabledKinds: []Kind{KindNexus},
	}

	t.Run("NoCallbacks", func(t *testing.T) {
		require.NoError(t, v.Validate(ctx, "ns", nil, nexusOnlyOpts))
	})

	t.Run("AllSupported", func(t *testing.T) {
		require.NoError(t, v.Validate(ctx, "ns",
			[]*commonpb.Callback{nexusCb, nexusHandlerCb},
			allowAllKindsOpts,
		))
	})

	t.Run("NoKindsEnabled", func(t *testing.T) {
		// The zero value supports no client-supplied kinds at all.
		err := v.Validate(ctx, "ns", []*commonpb.Callback{nexusCb}, ValidatorOptions{})
		var invalidArgErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgErr)
		require.ErrorContains(t, err, "nexus callbacks are not enabled for this execution type")
	})

	t.Run("DisabledKind", func(t *testing.T) {
		err := v.Validate(ctx, "ns",
			[]*commonpb.Callback{nexusCb, nexusHandlerCb},
			ValidatorOptions{EnabledKinds: []Kind{KindNexus}},
		)
		var invalidArgErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgErr)
		require.ErrorContains(t, err, "nexusHandler callbacks are not enabled for this execution type")
	})

	t.Run("CheckEnabledBeforeValidation", func(t *testing.T) {
		invalidNexusHandlerCb := newNexusHandlerCallback()
		invalidNexusHandlerCb.GetNexusHandler().TaskQueueName = ""
		err := v.Validate(ctx, "ns", []*commonpb.Callback{invalidNexusHandlerCb}, nexusOnlyOpts)

		var invalidArgErr *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalidArgErr)
		require.ErrorContains(t, err, "nexusHandler callbacks are not enabled for this execution type")
	})
}

func TestValidateInternalCallbacks(t *testing.T) {
	const namespaceName = "source-ns"
	const namespaceID = namespace.ID("source-ns-id")
	opts := ValidatorOptions{EnabledKinds: []Kind{KindNexus}}
	for _, envelope := range []bool{false, true} {
		for _, archetypeID := range []chasm.ArchetypeID{chasm.SchedulerArchetypeID, 1234, 0} {
			for _, tc := range []struct {
				name    string
				ref     *persistencespb.ChasmComponentRef
				raw     []byte
				wantErr string
			}{
				{name: "same namespace", ref: &persistencespb.ChasmComponentRef{NamespaceId: namespaceID.String(), BusinessId: "business-id"}},
				{name: "cross namespace", ref: &persistencespb.ChasmComponentRef{NamespaceId: "other-ns-id", BusinessId: "business-id"}, wantErr: "internal callback must target the same namespace"},
				{name: "namespace name instead of ID", ref: &persistencespb.ChasmComponentRef{NamespaceId: namespaceName, BusinessId: "business-id"}, wantErr: "internal callback must target the same namespace"},
				{name: "missing namespace", ref: &persistencespb.ChasmComponentRef{BusinessId: "business-id"}, wantErr: "requires namespace and business IDs"},
				{name: "missing business ID", ref: &persistencespb.ChasmComponentRef{NamespaceId: namespaceID.String()}, wantErr: "requires namespace and business IDs"},
				{name: "missing required fields", ref: &persistencespb.ChasmComponentRef{RunId: "run-id"}, wantErr: "requires namespace and business IDs"},
				{name: "malformed reference", raw: []byte{0xff, 0xff, 0xff}, wantErr: "invalid internal callback component reference"},
			} {
				t.Run(fmt.Sprintf("%s/envelope=%t/archetype=%d", tc.name, envelope, archetypeID), func(t *testing.T) {
					registry := namespace.NewMockRegistry(gomock.NewController(t))
					if tc.ref != nil && tc.ref.NamespaceId != "" && tc.ref.BusinessId != "" {
						registry.EXPECT().GetNamespaceID(namespace.Name(namespaceName)).Return(namespaceID, nil)
					}
					cfg := newValidatorConfig()
					cfg.RejectNexusSystemHeaders = func(string) bool { return true }
					v, err := NewValidator(cfg, registry, metrics.NoopMetricsHandler, log.NewNoopLogger())
					require.NoError(t, err)
					raw := tc.raw
					if tc.ref != nil {
						tc.ref.ArchetypeId = archetypeID
						raw, err = tc.ref.Marshal()
						require.NoError(t, err)
					}
					cb, err := chasm.GenerateNexusCallback(raw, "request-id", envelope)
					require.NoError(t, err)
					token := cb.GetNexus().Header[strings.ToLower(nexus.CallbackTokenHeader)]
					cb.GetNexus().Header = map[string]string{strings.ToUpper(nexus.CallbackTokenHeader): token}
					err = v.Validate(context.Background(), namespaceName, []*commonpb.Callback{cb}, opts)
					if tc.wantErr == "" {
						require.NoError(t, err)
						require.Equal(t, token, cb.GetNexus().Header[strings.ToLower(nexus.CallbackTokenHeader)])
					} else {
						var invalidArg *serviceerror.InvalidArgument
						require.ErrorAs(t, err, &invalidArg)
						require.ErrorContains(t, err, tc.wantErr)
					}
				})
			}
		}
	}

	for _, tc := range []struct {
		name    string
		headers map[string]string
		wantErr string
	}{
		{name: "missing token", wantErr: "missing internal callback token"},
		{name: "empty token", headers: map[string]string{nexus.CallbackTokenHeader: ""}, wantErr: "missing internal callback token"},
		{name: "malformed token", headers: map[string]string{nexus.CallbackTokenHeader: "%%%"}, wantErr: "invalid internal callback token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := mustNewValidator(t, newValidatorConfig())
			cb := newNexusCallback()
			cb.GetNexus().Url = chasm.NexusCompletionHandlerURL
			cb.GetNexus().Header = tc.headers
			err := v.Validate(context.Background(), namespaceName, []*commonpb.Callback{cb}, opts)
			var invalidArg *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArg)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}

	t.Run("namespace lookup failure", func(t *testing.T) {
		registry := namespace.NewMockRegistry(gomock.NewController(t))
		wantErr := serviceerror.NewNamespaceNotFound(namespaceName)
		registry.EXPECT().GetNamespaceID(namespace.Name(namespaceName)).Return(namespace.EmptyID, wantErr)
		v, err := NewValidator(newValidatorConfig(), registry, metrics.NoopMetricsHandler, log.NewNoopLogger())
		require.NoError(t, err)
		raw, err := (&persistencespb.ChasmComponentRef{NamespaceId: namespaceID.String(), BusinessId: "business-id"}).Marshal()
		require.NoError(t, err)
		cb, err := chasm.GenerateNexusCallback(raw, "request-id", true)
		require.NoError(t, err)
		require.ErrorIs(t, v.Validate(context.Background(), namespaceName, []*commonpb.Callback{cb}, opts), wantErr)
	})

	t.Run("system callback", func(t *testing.T) {
		v := mustNewValidator(t, newValidatorConfig())
		cb := newNexusCallback()
		cb.GetNexus().Url = nexus.SystemCallbackURL
		require.NoError(t, v.Validate(context.Background(), namespaceName, []*commonpb.Callback{cb}, opts))
	})
}

func TestValidateAdditions(t *testing.T) {
	// A single nexus callback, used as the unit for the size cases below.
	cbSize := newNexusCallback().Size()

	testCases := []struct {
		name     string
		maxCount int
		maxSize  int
		existing CurrentCallbacksInfo
		adding   int
		wantErr  string
	}{
		// Tests for the max number of callbacks.
		{
			name:     "under count",
			maxCount: 10,
			existing: CurrentCallbacksInfo{Count: 3},
			adding:   2,
		},
		{
			name:     "exactly at count",
			maxCount: 5,
			existing: CurrentCallbacksInfo{Count: 3},
			adding:   2,
		},
		{
			name:     "over count",
			maxCount: 4,
			existing: CurrentCallbacksInfo{Count: 3},
			adding:   2,
			wantErr:  "cannot attach more than 4 callbacks to an execution (3 callbacks already attached)",
		},
		{
			name:     "already over count, adding none",
			maxCount: 2,
			existing: CurrentCallbacksInfo{Count: 5},
			adding:   0,
			wantErr:  "cannot attach more than 2 callbacks to an execution (5 callbacks already attached)",
		},

		// Tests for the aggregate size of all attached callbacks.
		{
			name:     "under size",
			maxCount: 10,
			maxSize:  cbSize * 10,
			existing: CurrentCallbacksInfo{Count: 1, TotalSize: cbSize},
			adding:   2,
		},
		{
			name:     "exactly at size",
			maxCount: 10,
			maxSize:  cbSize * 3,
			existing: CurrentCallbacksInfo{Count: 1, TotalSize: cbSize},
			adding:   2,
		},
		{
			name:     "over size",
			maxCount: 10,
			maxSize:  3 * cbSize,
			existing: CurrentCallbacksInfo{Count: 2, TotalSize: 2 * cbSize},
			adding:   2,
			wantErr: fmt.Sprintf(
				"cannot attach more than %d bytes of callbacks to an execution "+
					"(%d bytes already attached, %d more requested)",
				3*cbSize, 2*cbSize, 2*cbSize),
		},
		{
			// Count is checked before size, so a request breaching both reports the count.
			name:     "count takes precedence over size",
			maxCount: 1,
			maxSize:  1,
			existing: CurrentCallbacksInfo{Count: 1, TotalSize: 100},
			adding:   1,
			wantErr:  "cannot attach more than 1 callbacks to an execution (1 callbacks already attached)",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newValidatorConfig()
			cfg.MaxCallbacksPerExecution = func(string) int { return tc.maxCount }
			cfg.TotalCallbacksMaxSize = func(string) int {
				return cmp.Or(tc.maxSize, 1024) // Default to 1KiB if not specified
			}
			v := mustNewValidator(t, cfg)

			newCBs := make([]*commonpb.Callback, tc.adding)
			for i := range newCBs {
				newCBs[i] = newNexusCallback()
			}

			err := v.ValidateAdditions("ns", newCBs, tc.existing)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			// FailedPrecondition, not InvalidArgument: the request may be well-formed and
			// fail only because of what the execution already holds.
			var failedPreconditionErr *serviceerror.FailedPrecondition
			require.ErrorAs(t, err, &failedPreconditionErr)
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

func TestCallbackAttachmentLimitMetrics(t *testing.T) {
	t.Parallel()
	const (
		urlLimit           = 1000
		headerLimit        = 4096
		serviceNameLimit   = 40
		operationNameLimit = 40
		sourceContextLimit = 1000
	)
	validateCallback := func(t *testing.T, validator Validator, cb *commonpb.Callback, kind Kind, message string) {
		t.Helper()
		err := validator.Validate(t.Context(), "test-namespace", []*commonpb.Callback{cb}, ValidatorOptions{
			EnabledKinds: []Kind{kind},
		})
		require.ErrorContains(t, err, message)
	}
	validateTaskQueue := func(t *testing.T, validator Validator, taskQueue, message string) {
		t.Helper()
		cb := newNexusHandlerCallback()
		cb.GetNexusHandler().TaskQueueName = taskQueue
		validateCallback(t, validator, cb, KindNexusHandler, message)
	}
	for _, tc := range []struct {
		name  string
		check func(t *testing.T, validator Validator)
		limit string
	}{
		{"request count", func(t *testing.T, validator Validator) {
			require.Error(t, validator.Validate(t.Context(), "test-namespace", []*commonpb.Callback{{}, {}}, ValidatorOptions{}))
		}, "max_callbacks_per_execution"},
		{"execution count", func(t *testing.T, validator Validator) {
			require.Error(t, validator.ValidateAdditions("test-namespace", []*commonpb.Callback{newNexusCallback()}, CurrentCallbacksInfo{Count: 1}))
		}, "max_callbacks_per_execution"},
		{"execution size", func(t *testing.T, validator Validator) {
			require.Error(t, validator.ValidateAdditions("test-namespace", []*commonpb.Callback{newNexusCallback()}, CurrentCallbacksInfo{}))
		}, "total_callbacks_max_size"},
		{"callback URL length", func(t *testing.T, validator Validator) {
			cb := newNexusCallback()
			const prefix = "https://localhost/"
			cb.GetNexus().Url = prefix + strings.Repeat("a", urlLimit+1-len(prefix))
			validateCallback(t, validator, cb, KindNexus, "url length longer than max length")
		}, "callback_url_max_length"},
		{"callback header size", func(t *testing.T, validator Validator) {
			cb := newNexusCallback()
			cb.GetNexus().Header = map[string]string{"x-test": strings.Repeat("a", headerLimit)}
			validateCallback(t, validator, cb, KindNexus, "header size longer than max allowed size")
		}, "callback_header_max_size"},
		{"Nexus service name length", func(t *testing.T, validator Validator) {
			cb := newNexusHandlerCallback()
			cb.GetNexusHandler().Service = strings.Repeat("a", serviceNameLimit+1)
			validateCallback(t, validator, cb, KindNexusHandler, "service exceeds length limit")
		}, "nexus_service_name_length"},
		{"Nexus operation name length", func(t *testing.T, validator Validator) {
			cb := newNexusHandlerCallback()
			cb.GetNexusHandler().Operation = strings.Repeat("a", operationNameLimit+1)
			validateCallback(t, validator, cb, KindNexusHandler, "operation exceeds length limit")
		}, "nexus_operation_name_length"},
		{"callback source context size", func(t *testing.T, validator Validator) {
			cb := newNexusHandlerCallback()
			cb.GetNexusHandler().SourceContext = &commonpb.Payload{Data: make([]byte, sourceContextLimit)}
			validateCallback(t, validator, cb, KindNexusHandler, "source_context exceeds size limit")
		}, "callback_source_context_size"},
		{"task queue length", func(t *testing.T, validator Validator) {
			validateTaskQueue(t, validator, "/_sys/long-name", "taskQueue length exceeds limit")
		}, "max_id_length"},
		{"reserved task queue name", func(t *testing.T, validator Validator) {
			validateTaskQueue(t, validator, "/_sys/1", "task queue name cannot start with reserved prefix")
		}, ""},
		{"malformed input", func(t *testing.T, validator Validator) {
			require.Error(t, validator.Validate(t.Context(), "test-namespace", []*commonpb.Callback{{}}, ValidatorOptions{}))
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			cfg := newValidatorConfig()
			cfg.MaxCallbacksPerExecution = func(string) int { return 1 }
			cfg.TotalCallbacksMaxSize = func(string) int { return 1 }
			cfg.URLMaxLength = func(string) int { return urlLimit }
			cfg.HeaderMaxSize = func(string) int { return headerLimit }
			cfg.MaxServiceNameLength = func(string) int { return serviceNameLimit }
			cfg.MaxOperationNameLength = func(string) int { return operationNameLimit }
			cfg.NexusHandlerSourceContextMaxSize = func(string) int { return sourceContextLimit }
			validator, err := NewValidator(cfg, nil, handler, log.NewNoopLogger())
			require.NoError(t, err)
			tc.check(t, validator)

			recordings := capture.SnapshotMetric(metrics.AttachLimitExceeded.Name())
			if tc.limit == "" {
				require.Empty(t, recordings)
				return
			}
			require.Len(t, recordings, 1)
			require.Equal(t, int64(1), recordings[0].Value)
			require.Equal(t, map[string]string{"namespace": "test-namespace", "limit": tc.limit}, recordings[0].Tags)
		})
	}
}

func TestAttachmentLimitMetricsSharePrometheusLabels(t *testing.T) {
	t.Parallel()

	registry := prometheus.NewRegistry()
	var registerErrors []error
	reporter := tallyprometheus.NewReporter(tallyprometheus.Options{
		Registerer: registry,
		Gatherer:   registry,
		OnRegisterError: func(err error) {
			registerErrors = append(registerErrors, err)
		},
	})
	scope, closer := tally.NewRootScope(tally.ScopeOptions{CachedReporter: reporter}, 0)
	t.Cleanup(func() { require.NoError(t, closer.Close()) })
	handler := metrics.NewTallyMetricsHandler(metrics.ClientConfig{}, scope)

	const ns = "test-namespace"
	callbackConfig := newValidatorConfig()
	callbackConfig.MaxCallbacksPerExecution = func(string) int { return 1 }
	callbackValidator, err := NewValidator(callbackConfig, nil, handler, log.NewNoopLogger())
	require.NoError(t, err)
	err = callbackValidator.ValidateAdditions(ns, []*commonpb.Callback{newNexusCallback()}, CurrentCallbacksInfo{Count: 1})
	var failedPrecondition *serviceerror.FailedPrecondition
	require.ErrorAs(t, err, &failedPrecondition)

	linkValidator, err := links.NewValidator(links.ValidatorConfig{
		MaxLinksPerRequest:   func(string) int { return 1 },
		LinkMaxSize:          func(string) int { return 4096 },
		MaxLinksPerExecution: func(string) int { return 1 },
		TotalLinksMaxSize:    func(string) int { return 4096 },
	}, handler)
	require.NoError(t, err)
	err = linkValidator.ValidateAdditions(ns, []*commonpb.Link{{}}, links.Usage{Count: 1})
	require.ErrorAs(t, err, &failedPrecondition)

	require.NoError(t, closer.Close())
	const expected = `# HELP attach_limit_exceeded attach_limit_exceeded counter
# TYPE attach_limit_exceeded counter
attach_limit_exceeded{limit="max_callbacks_per_execution",namespace="test-namespace"} 1
attach_limit_exceeded{limit="max_links_per_component",namespace="test-namespace"} 1
`
	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(expected), metrics.AttachLimitExceeded.Name()),
		"registration errors: %v", registerErrors)
	require.Empty(t, registerErrors)
}
