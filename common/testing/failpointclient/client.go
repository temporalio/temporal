// Package failpointclient controls failpoints on a deployed test server.
package failpointclient

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Client controls the process behind a Frontend, Internal Frontend, History, or Matching gRPC endpoint.
type Client struct {
	conn *grpc.ClientConn
	rpc  failpointservice.FailpointServiceClient
}

// New creates a client with the supplied gRPC transport and authentication options.
func New(address string, opts ...grpc.DialOption) (*Client, error) {
	conn, err := grpc.NewClient(address, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, rpc: failpointservice.NewFailpointServiceClient(conn)}, nil
}

// Close closes the client's connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// ErrorName selects an error from the server's declared-error catalog when passed to Return.
type ErrorName string

func (e ErrorName) Error() string { return string(e) }

// RuleSet is the data form of testing.failpointRules.
type RuleSet = failpoint.RuleSetSpec

type settings struct {
	scope      map[string]string
	recurrence enumsspb.FailpointRecurrence
}

type Option func(*settings)

// WithScope selects the exact scope for the operation. An empty scope means any execution.
func WithScope(scope map[string]string) Option {
	snapshot := maps.Clone(scope)
	return func(s *settings) { s.scope = snapshot }
}

// Once makes an injection fire on the first matching execution.
func Once() Option {
	return func(s *settings) { s.recurrence = enumsspb.FAILPOINT_RECURRENCE_ONCE }
}

func target(key string, opts []Option) (*failpointservice.Target, enumsspb.FailpointRecurrence) {
	s := settings{recurrence: enumsspb.FAILPOINT_RECURRENCE_ALWAYS}
	for _, opt := range opts {
		opt(&s)
	}
	return &failpointservice.Target{Key: key, Scope: s.scope}, s.recurrence
}

// Return injects an error by message or, with ErrorName, by declared name.
func (c *Client) Return(ctx context.Context, key string, err error, opts ...Option) error {
	if err == nil {
		return status.Error(codes.InvalidArgument, "an error or declared error name is required")
	}
	t, recurrence := target(key, opts)
	request := &failpointservice.InjectReturnRequest{Target: t, Recurrence: recurrence}
	if name, ok := err.(ErrorName); ok {
		request.ErrorName = wrapperspb.String(string(name))
	} else {
		request.ErrorMessage = wrapperspb.String(err.Error())
	}
	_, rpcErr := c.rpc.InjectReturn(ctx, request)
	return rpcErr
}

// Block holds executions until released or their context ends.
func (c *Client) Block(ctx context.Context, key string, opts ...Option) error {
	t, recurrence := target(key, opts)
	_, err := c.rpc.InjectBlock(ctx, &failpointservice.InjectBlockRequest{Target: t, Recurrence: recurrence})
	return err
}

// WaitForBlock waits for an execution to reach the block registered at the exact scope.
func (c *Client) WaitForBlock(ctx context.Context, key string, opts ...Option) error {
	t, _ := target(key, opts)
	_, err := c.rpc.AwaitBlock(ctx, &failpointservice.AwaitBlockRequest{Target: t})
	return err
}

// Panic makes the fault key panic with an error containing message.
func (c *Client) Panic(ctx context.Context, key, message string, opts ...Option) error {
	t, recurrence := target(key, opts)
	_, err := c.rpc.InjectPanic(ctx, &failpointservice.InjectPanicRequest{Target: t, Recurrence: recurrence, Message: message})
	return err
}

// Pause delays executions until the duration elapses, the registration is released, or their context ends.
func (c *Client) Pause(ctx context.Context, key string, duration time.Duration, opts ...Option) error {
	t, recurrence := target(key, opts)
	_, err := c.rpc.InjectPause(ctx, &failpointservice.InjectPauseRequest{Target: t, Recurrence: recurrence, Duration: durationpb.New(duration)})
	return err
}

// EnableSwitch makes matching executions take the alternate branch.
func (c *Client) EnableSwitch(ctx context.Context, key string, opts ...Option) error {
	t, recurrence := target(key, opts)
	_, err := c.rpc.EnableSwitch(ctx, &failpointservice.EnableSwitchRequest{Target: t, Recurrence: recurrence})
	return err
}

// Disable removes the remote registration for the key and exact scope.
func (c *Client) Disable(ctx context.Context, key string, opts ...Option) error {
	t, _ := target(key, opts)
	_, err := c.rpc.DisableFailpoint(ctx, &failpointservice.DisableFailpointRequest{Target: t})
	return err
}

// DisableAll removes all remote registrations and releases the executions they hold.
func (c *Client) DisableAll(ctx context.Context) error {
	_, err := c.rpc.DisableAllFailpoints(ctx, &failpointservice.DisableAllFailpointsRequest{})
	return err
}

// List returns the declared keys and current registration state.
func (c *Client) List(ctx context.Context) ([]*failpointservice.FailpointInfo, error) {
	request := &failpointservice.ListFailpointsRequest{}
	var keys []*failpointservice.FailpointInfo
	for {
		response, err := c.rpc.ListFailpoints(ctx, request)
		if err != nil {
			return nil, err
		}
		keys = append(keys, response.GetFailpoints()...)
		request.PageToken = response.GetNextPageToken()
		if request.GetPageToken() == "" {
			return keys, nil
		}
	}
}

// ApplyRules replaces the entire rule set when dynamic config has no rules. A zero RuleSet clears it.
func (c *Client) ApplyRules(ctx context.Context, set RuleSet) error {
	data, err := json.Marshal(set)
	if err != nil {
		return fmt.Errorf("encoding failpoint rules: %w", err)
	}
	_, err = c.rpc.ApplyRules(ctx, &failpointservice.ApplyRulesRequest{RulesJson: string(data)})
	return err
}
