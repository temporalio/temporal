package rpc

import (
	"context"
	"errors"
	"sync/atomic"

	"google.golang.org/grpc"
)

// connPool spreads calls round-robin over several ClientConns to the same target.
//
// A grpc.ClientConn multiplexes every call onto one HTTP/2 connection per resolved address and never
// opens a second one, however many streams are in flight. When the target is a load balancer with a
// few IPs in front of many proxies, a busy caller therefore funnels all of its traffic onto a handful
// of TCP connections. Each pool member dials its own connections, so a pool of N gives N connections
// per resolved address.
type connPool struct {
	conns []*grpc.ClientConn
	next  atomic.Uint64
}

var _ grpc.ClientConnInterface = (*connPool)(nil)

func newConnPool(conns []*grpc.ClientConn) *connPool {
	return &connPool{conns: conns}
}

func (p *connPool) pick() *grpc.ClientConn {
	return p.conns[(p.next.Add(1)-1)%uint64(len(p.conns))]
}

func (p *connPool) Invoke(ctx context.Context, method string, args any, reply any, opts ...grpc.CallOption) error {
	return p.pick().Invoke(ctx, method, args, reply, opts...)
}

func (p *connPool) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return p.pick().NewStream(ctx, desc, method, opts...)
}

func (p *connPool) Close() error {
	var errs []error
	for _, conn := range p.conns {
		if err := conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
