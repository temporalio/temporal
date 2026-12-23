package syncreplication

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/headers"
	"google.golang.org/grpc/metadata"
)

func TestNotEnabledErrorIsDefinitiveUnavailable(t *testing.T) {
	err := NewNotEnabledError("start")
	require.True(t, IsNotEnabledError(err))
	require.True(t, IsUnavailableError(err), "fail-closed rejections are ReplicationUnavailable (definitive)")
	require.False(t, IsUnconfirmedError(err))
	require.False(t, IsNotEnabledError(NewUnavailableError("passive replica is degraded")))
}

func TestHeaderFromJSONDecodes(t *testing.T) {
	opts, ok, err := FromHeader(HeaderFromJSON([]byte(`{"mode":"sync","onUnavailable":"async","timeoutMs":1500}`)))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "async", opts.OnUnavailable)
	require.EqualValues(t, 1500, opts.TimeoutMs)
	_, _, err = FromHeader(HeaderFromJSON([]byte(`{"mode":"bogus"}`)))
	require.Error(t, err)
}

// The request header must be propagated frontend -> history (and across DC redirection).
func TestRequestHeaderPropagated(t *testing.T) {
	require.Equal(t, RequestHeaderName, headers.ReplicationHeaderName)
	in := metadata.NewIncomingContext(context.Background(), metadata.Pairs(RequestHeaderName, `{"mode":"sync"}`))
	out, _ := metadata.FromOutgoingContext(headers.Propagate(in))
	require.Equal(t, []string{`{"mode":"sync"}`}, out.Get(RequestHeaderName))
}
