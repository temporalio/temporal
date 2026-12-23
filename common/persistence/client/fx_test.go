package client_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/mock"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/mock/gomock"
)

// customFactory returns the same data store factory for every custom datastore config.
type customFactory struct {
	factory persistence.DataStoreFactory
}

func (f customFactory) NewFactory(
	config.CustomDatastoreConfig,
	resolver.ServiceResolver,
	string,
	log.Logger,
	metrics.Handler,
	serialization.Serializer,
) persistence.DataStoreFactory {
	return f.factory
}

func TestDataStoreFactoryProvider_CustomDatastore(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		faultInjection *config.FaultInjection
		registry       *failpoint.Registry
		wrapped        bool
	}{
		{
			name: "No fault injection",
		},
		{
			name:     "Failpoints alone leave the custom store unwrapped",
			registry: failpoint.NewRegistry(),
		},
		{
			name:           "Fault injection config wraps the custom store",
			faultInjection: &config.FaultInjection{},
			registry:       failpoint.NewRegistry(),
			wrapped:        true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			base := mock.NewMockDataStoreFactory(gomock.NewController(t))
			got := client.DataStoreFactoryProvider(
				"cluster",
				nil,
				&config.Persistence{
					DefaultStore: "default",
					DataStores: map[string]config.DataStore{
						"default": {
							CustomDataStoreConfig: &config.CustomDatastoreConfig{Name: "custom"},
							FaultInjection:        tc.faultInjection,
						},
					},
				},
				customFactory{factory: base},
				log.NewNoopLogger(),
				metrics.NoopMetricsHandler,
				noop.NewTracerProvider(),
				serialization.NewSerializer(),
				tc.registry,
			)
			if tc.wrapped {
				require.NotSame(t, base, got)
			} else {
				require.Same(t, base, got)
			}
		})
	}
}
