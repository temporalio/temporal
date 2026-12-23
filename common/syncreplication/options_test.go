package syncreplication

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common"
)

func header(p *commonpb.Payload) *commonpb.Header {
	return &commonpb.Header{Fields: map[string]*commonpb.Payload{HeaderKey: p}}
}

func TestFromHeader(t *testing.T) {
	t.Parallel()

	_, ok, err := FromHeader(nil)
	require.NoError(t, err)
	require.False(t, ok, "no header: not sync")

	opts, ok, err := FromHeader(header(NewHeaderPayload(Options{OnUnavailable: "async", TimeoutMs: 1500})))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_ASYNC, opts.OnUnavailableEnum())
	require.Equal(t, 1500*time.Millisecond, opts.Timeout(time.Second))

	opts, ok, err = FromHeader(header(NewHeaderPayload(Options{OnUnavailable: "fail", FailDispatchAfterMs: 2500})))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 2500*time.Millisecond, opts.FailDispatchAfter())
	_, _, err = FromHeader(header(&commonpb.Payload{Data: []byte(`{"mode":"sync","failDispatchAfterMs":-1}`)}))
	require.ErrorIs(t, err, ErrInvalidOptions)

	opts, ok, err = FromHeader(header(NewHeaderPayload(Options{Mode: "sync"})))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, enumsspb.SYNC_REPLICATION_ON_UNAVAILABLE_FAIL, opts.OnUnavailableEnum(), "FAIL is the default")
	require.Equal(t, time.Second, opts.Timeout(time.Second), "default timeout")
	require.Zero(t, opts.FailDispatchAfter(), "default: hold")

	_, ok, err = FromHeader(header(NewHeaderPayload(Options{Mode: "async"})))
	require.NoError(t, err)
	require.False(t, ok, "mode async is not sync")

	for _, bad := range []string{`{"mode":"sometimes"}`, `{"mode":"sync","onUnavailable":"maybe"}`, `{"mode":"sync","timeoutMs":-1}`, `not json`} {
		_, _, err = FromHeader(header(&commonpb.Payload{Data: []byte(bad)}))
		require.ErrorIs(t, err, ErrInvalidOptions, bad)
	}
}

func TestErrorPredicates(t *testing.T) {
	t.Parallel()
	unavailable := NewUnavailableError("passive degraded")
	unconfirmed := NewUnconfirmedError("timeout")
	require.True(t, IsUnavailableError(unavailable))
	require.False(t, IsUnavailableError(unconfirmed))
	require.True(t, IsUnconfirmedError(unconfirmed))
	require.False(t, IsUnconfirmedError(serviceerror.NewUnavailable("other")))

	// F1: never retried inside the server, while other Unavailable errors still are.
	require.False(t, common.IsServiceHandlerRetryableError(unconfirmed))
	require.False(t, common.IsServiceClientTransientError(unconfirmed))
	require.False(t, common.IsServiceTransientError(unconfirmed))
	require.True(t, common.IsServiceHandlerRetryableError(serviceerror.NewUnavailable("other")))
}

func TestStatusHeaderValue(t *testing.T) {
	t.Parallel()
	require.Equal(t, StatusConfirmed, StatusHeaderValue(enumsspb.SYNC_REPLICATION_STATUS_CONFIRMED))
	require.Equal(t, StatusAsyncFallback, StatusHeaderValue(enumsspb.SYNC_REPLICATION_STATUS_ASYNC_FALLBACK))
	require.Empty(t, StatusHeaderValue(enumsspb.SYNC_REPLICATION_STATUS_UNSPECIFIED))
}
