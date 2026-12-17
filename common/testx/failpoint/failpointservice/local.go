package failpointservice

import (
	"context"
	"net"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// NewLocalClient serves the remote control of registry in this process and returns a client of it. A test
// that controls the failpoints of its own process this way runs the code that a test of another process
// runs, so one test works whether the node it controls is in this process or in another.
//
// The returned function closes the client and the service, which releases what the client installed.
func NewLocalClient(registry *failpoint.Registry, opts ...Option) (*failpointclient.Client, func(), error) {
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	closeService := Register(server, registry, opts...)
	go func() { _ = server.Serve(listener) }()
	client, err := failpointclient.New("passthrough:///failpoint",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	if err != nil {
		server.Stop()
		closeService()
		return nil, nil, err
	}
	return client, func() {
		_ = client.Close()
		closeService()
		server.Stop()
	}, nil
}
