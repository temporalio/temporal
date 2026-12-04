package common

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestClientCacheRefreshesAfterConnectionShutdown(t *testing.T) {
	cache := NewClientCache(nil, func(key string) (any, *grpc.ClientConn, error) {
		conn, err := grpc.NewClient(key, grpc.WithTransportCredentials(insecure.NewCredentials()))
		return conn, conn, err
	}, log.NewNoopLogger())
	t.Cleanup(cache.EvictAll)

	const key = "client-cache-test:1234"
	client, err := cache.GetClientForClientKey(key)
	require.NoError(t, err)
	conn, ok := client.(*grpc.ClientConn)
	require.True(t, ok)
	require.NoError(t, conn.Close())

	replacement, err := cache.GetClientForClientKey(key)
	require.NoError(t, err)
	require.NotSame(t, client, replacement)

	cached, err := cache.GetClientForClientKey(key)
	require.NoError(t, err)
	require.Same(t, replacement, cached)
}
