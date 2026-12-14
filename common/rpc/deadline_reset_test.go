package rpc

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Not parallel: changes process-wide grpc-go state.
//
//parallelize:ignore
func TestServerDeadlineResetDelay(t *testing.T) {
	t.Run("handler status is sent when the handler returns at the deadline", func(t *testing.T) {
		setServerDeadlineResetDelay(time.Second)
		t.Cleanup(func() { setServerDeadlineResetDelay(0) })
		addr := startDeadlineTestServer(t, func(ctx context.Context) error {
			<-ctx.Done()
			return status.Error(codes.DeadlineExceeded, "handler deadline")
		})

		grpcStatus, err := callWithGRPCTimeout(t, addr)
		require.NoError(t, err)
		require.Equal(t, "4", grpcStatus)
	})
	t.Run("stream is reset when the handler is still running after the delay", func(t *testing.T) {
		setServerDeadlineResetDelay(50 * time.Millisecond)
		t.Cleanup(func() { setServerDeadlineResetDelay(0) })
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		addr := startDeadlineTestServer(t, func(context.Context) error {
			<-release
			return nil
		})

		_, err := callWithGRPCTimeout(t, addr)
		require.ErrorContains(t, err, "CANCEL")
	})
}

// Not parallel: changes process-wide grpc-go state.
//
//parallelize:ignore
func TestSubscribeServerDeadlineResetDelay(t *testing.T) {
	testCases := []struct {
		name    string
		initial time.Duration
		// beforeReturn simulates updates racing with subscribe.
		beforeReturn []time.Duration
		updates      []time.Duration
		want         time.Duration
	}{
		{
			name:    "initial value is applied",
			initial: time.Second,
			want:    time.Second,
		},
		{
			name:    "updates are applied",
			initial: time.Second,
			updates: []time.Duration{2 * time.Second, 3 * time.Second},
			want:    3 * time.Second,
		},
		{
			name:         "update delivered before subscribe returns wins over the initial value",
			initial:      time.Second,
			beforeReturn: []time.Duration{0},
			want:         0,
		},
		{
			name:    "negative value disables the delay",
			initial: -time.Second,
			want:    0,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() { setServerDeadlineResetDelay(0) })
			var callback func(time.Duration)
			SubscribeServerDeadlineResetDelay(func(cb func(time.Duration)) (time.Duration, func()) {
				callback = cb
				for _, delay := range tc.beforeReturn {
					cb(delay)
				}
				return tc.initial, func() {}
			})
			for _, delay := range tc.updates {
				callback(delay)
			}
			require.Equal(t, tc.want, time.Duration(serverDeadlineResetDelay.Load()))
		})
	}
}

func startDeadlineTestServer(t *testing.T, handler func(context.Context) error) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		return handler(stream.Context())
	}))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

// callWithGRPCTimeout uses raw HTTP/2 because a gRPC client reports a late reset as DeadlineExceeded.
func callWithGRPCTimeout(t *testing.T, addr string) (string, error) {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	client := &http.Client{Transport: &http.Transport{Protocols: &protocols}}
	t.Cleanup(client.CloseIdleConnections)

	emptyMessage := make([]byte, 5)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/test/Call", bytes.NewReader(emptyMessage))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("Te", "trailers")
	req.Header.Set("Grpc-Timeout", "20m")

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	return resp.Header.Get("Grpc-Status"), nil
}
