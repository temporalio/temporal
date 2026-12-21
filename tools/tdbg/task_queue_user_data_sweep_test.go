package tdbg

import (
	"context"
	"flag"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Exercise the retry policy under virtual time, without opening a connection.
func TestSweepRPC(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		code     codes.Code
		attempts int
	}{
		{"deadline", codes.DeadlineExceeded, 4},
		{"throttled", codes.ResourceExhausted, 4},
		{"unavailable", codes.Unavailable, 4},
		{"invalid request", codes.InvalidArgument, 1},
		{"permission denied", codes.PermissionDenied, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := cli.NewContext(cli.NewApp(), flag.NewFlagSet("sweep", flag.ContinueOnError), nil)
				c.Context = t.Context()
				attempts := 0
				_, err := sweepRPC(c, func(ctx context.Context, _ *struct{}, _ ...grpc.CallOption) (*struct{}, error) {
					attempts++
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					require.Equal(t, defaultContextTimeout, time.Until(deadline))
					if tc.code == codes.DeadlineExceeded {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return nil, status.Error(tc.code, "injected")
				}, &struct{}{})
				require.Error(t, err)
				require.Equal(t, tc.attempts, attempts)
			})
		})
	}
}
