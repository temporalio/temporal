package nexus

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/grpc/metadata"
)

func TestContextWithSchedulerPrincipal(t *testing.T) {
	t.Parallel()

	scheduler := &commonpb.Principal{Type: "users", Name: "scheduler", AuthContext: []byte("scheduler-id")}
	tests := []struct {
		name         string
		endpointName string
		principal    *commonpb.Principal
		expected     *commonpb.Principal
	}{
		{name: "replaces the principal in ctx", endpointName: "endpoint", principal: scheduler, expected: scheduler},
		{name: "no recorded principal clears the principal in ctx", endpointName: "endpoint"},
		{name: "system endpoint gets no principal", endpointName: SystemEndpoint, principal: scheduler},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(headers.ClientNameHeaderName, "sdk"))
			ctx = headers.SetPrincipal(ctx, &commonpb.Principal{Type: "users", Name: "task-caller", AuthContext: []byte("task-id")})
			ctx = headers.Propagate(ctx)
			ctx = ContextWithSchedulerPrincipal(ctx, tt.endpointName, tt.principal)
			protorequire.ProtoEqual(t, tt.expected, headers.GetPrincipal(ctx))

			outgoing, ok := metadata.FromOutgoingContext(headers.Propagate(ctx))
			require.True(t, ok)
			require.Equal(t, []string{"sdk"}, outgoing.Get(headers.ClientNameHeaderName))
			protorequire.ProtoEqual(t, tt.expected, headers.GetPrincipal(metadata.NewIncomingContext(t.Context(), outgoing)))
		})
	}
}
