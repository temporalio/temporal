package rpc

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func newTestFactory(poolSize int) *RPCFactory {
	f := NewFactory(nil, primitives.FrontendService, log.NewNoopLogger(),
		metrics.NoopMetricsHandler, nil, "localhost:7233", "", 0, nil, nil, nil, nil, nil, nil)
	f.RemoteFrontendConnPoolSize = poolSize
	return f
}

func newIdleConns(t *testing.T, n int) []*grpc.ClientConn {
	conns := make([]*grpc.ClientConn, n)
	for i := range conns {
		conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		conns[i] = conn
	}
	return conns
}

func TestConnPool_PicksRoundRobin(t *testing.T) {
	t.Parallel()

	conns := newIdleConns(t, 3)
	pool := newConnPool(conns)
	t.Cleanup(func() { _ = pool.Close() })

	for round := range 4 {
		for i, want := range conns {
			require.Same(t, want, pool.pick(), "round %d, pick %d", round, i)
		}
	}
}

func TestConnPool_ConcurrentPicksSpreadEvenly(t *testing.T) {
	t.Parallel()

	const size, perConn = 4, 250
	pool := newConnPool(newIdleConns(t, size))
	t.Cleanup(func() { _ = pool.Close() })

	var mu sync.Mutex
	counts := make(map[*grpc.ClientConn]int)
	var wg sync.WaitGroup
	for range size * perConn {
		wg.Go(func() {
			conn := pool.pick()
			mu.Lock()
			counts[conn]++
			mu.Unlock()
		})
	}
	wg.Wait()

	require.Len(t, counts, size)
	for _, n := range counts {
		require.Equal(t, perConn, n)
	}
}

func TestConnPool_CloseClosesEveryConn(t *testing.T) {
	t.Parallel()

	conns := newIdleConns(t, 3)
	require.NoError(t, newConnPool(conns).Close())
	for _, conn := range conns {
		require.Equal(t, connectivity.Shutdown, conn.GetState())
	}
}

func TestCreateRemoteFrontendGRPCConnectionPool_DisabledReturnsSharedConnection(t *testing.T) {
	t.Parallel()

	for _, size := range []int{0, 1} {
		f := newTestFactory(size)
		t.Cleanup(f.Close)

		got := f.CreateRemoteFrontendGRPCConnectionPool("remote-a:7233")
		require.Same(t, f.CreateRemoteFrontendGRPCConnection("remote-a:7233"), got, "size %d", size)
	}
}

func TestCreateRemoteFrontendGRPCConnectionPool_CachedPerAddress(t *testing.T) {
	t.Parallel()

	f := newTestFactory(3)
	t.Cleanup(f.Close)

	firstA := f.CreateRemoteFrontendGRPCConnectionPool("remote-a:7233")
	require.Same(t, firstA, f.CreateRemoteFrontendGRPCConnectionPool("remote-a:7233"))
	require.NotSame(t, firstA, f.CreateRemoteFrontendGRPCConnectionPool("remote-b:7233"))

	pool, ok := firstA.(*connPool)
	require.True(t, ok)
	require.Len(t, pool.conns, 3)
	require.NotSame(t, f.CreateRemoteFrontendGRPCConnection("remote-a:7233"), pool.conns[0],
		"the pool must not share the admin/operator connection")
}

func TestCreateRemoteFrontendGRPCConnectionPool_ConcurrentSameAddressConverges(t *testing.T) {
	t.Parallel()

	f := newTestFactory(2)
	t.Cleanup(f.Close)

	const goroutines = 20
	pools := make([]grpc.ClientConnInterface, goroutines)
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Go(func() { pools[i] = f.CreateRemoteFrontendGRPCConnectionPool("remote-concurrent:7233") })
	}
	wg.Wait()

	for i := 1; i < goroutines; i++ {
		require.Same(t, pools[0], pools[i])
	}
}

func TestCreateRemoteFrontendGRPCConnectionPool_FactoryCloseClosesPool(t *testing.T) {
	t.Parallel()

	f := newTestFactory(2)
	pool, ok := f.CreateRemoteFrontendGRPCConnectionPool(hostA).(*connPool)
	require.True(t, ok)

	f.Close()
	for _, conn := range pool.conns {
		require.Equal(t, connectivity.Shutdown, conn.GetState())
	}

	afterClose, ok := f.CreateRemoteFrontendGRPCConnectionPool(hostB).(*connPool)
	require.True(t, ok)
	for _, conn := range afterClose.conns {
		require.Equal(t, connectivity.Shutdown, conn.GetState())
	}
}

// countingListener counts accepted TCP connections.
type countingListener struct {
	net.Listener
	accepted atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
	}
	return conn, err
}

// The point of the pool: calls to one address are spread over one TCP connection per pool member,
// where a single ClientConn would put them all on one.
func TestCreateRemoteFrontendGRPCConnectionPool_OpensOneTCPConnectionPerMember(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		poolSize  int
		wantConns int32
	}{
		{poolSize: 1, wantConns: 1},
		{poolSize: 4, wantConns: 4},
	} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		counting := &countingListener{Listener: lis}
		server := grpc.NewServer()
		healthpb.RegisterHealthServer(server, health.NewServer())
		go func() { _ = server.Serve(counting) }()
		t.Cleanup(server.Stop)

		f := newTestFactory(tc.poolSize)
		t.Cleanup(f.Close)
		client := healthpb.NewHealthClient(f.CreateRemoteFrontendGRPCConnectionPool(lis.Addr().String()))

		for range 4 * tc.poolSize {
			_, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{})
			require.NoError(t, err)
		}
		require.Equal(t, tc.wantConns, counting.accepted.Load(), "pool size %d", tc.poolSize)
	}
}
