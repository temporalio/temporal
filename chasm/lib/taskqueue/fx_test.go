package taskqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"google.golang.org/grpc"
)

func TestFrontendModuleRegistersComponentWithoutServices(t *testing.T) {
	t.Parallel()
	registry := chasm.NewRegistry(log.NewNoopLogger())
	app := fxtest.New(t, fx.Supply(registry), FrontendModule)
	app.RequireStart()
	t.Cleanup(app.RequireStop)

	for _, component := range []string{"taskQueue.taskQueue", "taskQueue.userData"} {
		_, ok := registry.ComponentIDByFqn(component)
		require.True(t, ok, "component %s not registered", component)
	}

	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	registry.RegisterServices(server)
	require.Empty(t, server.GetServiceInfo())
}
