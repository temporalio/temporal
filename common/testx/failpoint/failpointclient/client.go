// Package failpointclient controls failpoints in a test process over gRPC.
package failpointclient

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	"go.temporal.io/testx/failpoint/failpointservice"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/failpoint/internal/options"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Client controls the test process behind a gRPC endpoint.
type Client struct {
	conn *grpc.ClientConn
	rpc  failpointservicev1.FailpointServiceClient
}

// New creates a client with the supplied gRPC transport and authentication options.
func New(address string, opts ...grpc.DialOption) (*Client, error) {
	conn, err := grpc.NewClient(address, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, rpc: failpointservicev1.NewFailpointServiceClient(conn)}, nil
}

// Close closes the client's connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// ErrorName selects an error from the process's declared-error catalog when passed to Return or UnblockOne.
type ErrorName = failpointcontrol.ErrorName

// RuleSet is the data form of a failpoint rule set.
type RuleSet = failpointcontrol.RuleSetSpec

// Option configures a by-name operation.
type Option = failpointcontrol.Option

var (
	WithScope     = failpointcontrol.WithScope
	Once          = failpointcontrol.Once
	WithRequestID = failpointcontrol.WithRequestID
)

var _ failpointcontrol.Control = (*Client)(nil)

func target(key string, opts []Option) (t *failpointservicev1.Target, recurrence failpointservicev1.FailpointRecurrence, requestID string) {
	s := options.Resolve(opts...)
	recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS
	if s.Once {
		recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE
	}
	if s.RequestID == "" {
		s.RequestID = uuid.NewString()
	}
	return &failpointservicev1.Target{Key: key, Scope: s.Scope}, recurrence, s.RequestID
}

// Return injects an error by message or, with ErrorName, by declared name.
func (c *Client) Return(ctx context.Context, key string, err error, opts ...Option) error {
	t, recurrence, requestID := target(key, opts)
	name, message := wireError(err)
	_, rpcErr := c.rpc.InjectReturn(ctx, &failpointservicev1.InjectReturnRequest{
		Target: t, Recurrence: recurrence, RequestId: requestID, ErrorName: name, ErrorMessage: message,
	})
	return failpointservice.ControlError(rpcErr)
}

// Block holds executions until released or their context ends.
func (c *Client) Block(ctx context.Context, key string, opts ...Option) error {
	t, recurrence, requestID := target(key, opts)
	_, err := c.rpc.InjectBlock(ctx, &failpointservicev1.InjectBlockRequest{Target: t, Recurrence: recurrence, RequestId: requestID})
	return failpointservice.ControlError(err)
}

// WaitBlocked waits for an execution to reach the block registered at the exact scope.
func (c *Client) WaitBlocked(ctx context.Context, key string, opts ...Option) error {
	t, _, _ := target(key, opts)
	_, err := c.rpc.AwaitBlock(ctx, &failpointservicev1.AwaitBlockRequest{Target: t})
	return failpointservice.ControlError(err)
}

// UnblockOne releases exactly one execution from the block at the exact key and scope.
func (c *Client) UnblockOne(ctx context.Context, key string, err error, opts ...Option) error {
	t, _, requestID := target(key, opts)
	name, message := wireError(err)
	_, rpcErr := c.rpc.UnblockFailpoint(ctx, &failpointservicev1.UnblockFailpointRequest{
		Target: t, RequestId: requestID, ErrorName: name, ErrorMessage: message,
	})
	return failpointservice.ControlError(rpcErr)
}

func wireError(err error) (name, message *wrapperspb.StringValue) {
	if name, ok := err.(ErrorName); ok {
		return wrapperspb.String(string(name)), nil
	}
	if err != nil {
		return nil, wrapperspb.String(err.Error())
	}
	return nil, nil
}

// Panic makes the fault key panic with an error containing message.
func (c *Client) Panic(ctx context.Context, key, message string, opts ...Option) error {
	t, recurrence, requestID := target(key, opts)
	_, err := c.rpc.InjectPanic(ctx, &failpointservicev1.InjectPanicRequest{Target: t, Recurrence: recurrence, Message: message, RequestId: requestID})
	return failpointservice.ControlError(err)
}

// Pause delays executions until the duration elapses, the registration is released, or their context ends.
func (c *Client) Pause(ctx context.Context, key string, duration time.Duration, opts ...Option) error {
	t, recurrence, requestID := target(key, opts)
	_, err := c.rpc.InjectPause(ctx, &failpointservicev1.InjectPauseRequest{Target: t, Recurrence: recurrence, Duration: durationpb.New(duration), RequestId: requestID})
	return failpointservice.ControlError(err)
}

// EnableSwitch makes matching executions take the alternate branch.
func (c *Client) EnableSwitch(ctx context.Context, key string, opts ...Option) error {
	t, recurrence, requestID := target(key, opts)
	_, err := c.rpc.EnableSwitch(ctx, &failpointservicev1.EnableSwitchRequest{Target: t, Recurrence: recurrence, RequestId: requestID})
	return failpointservice.ControlError(err)
}

// Remove removes the remote registration for the key and exact scope.
func (c *Client) Remove(ctx context.Context, key string, opts ...Option) error {
	t, _, _ := target(key, opts)
	_, err := c.rpc.DisableFailpoint(ctx, &failpointservicev1.DisableFailpointRequest{Target: t})
	return failpointservice.ControlError(err)
}

// RemoveAll removes all remote registrations and releases the executions they hold.
func (c *Client) RemoveAll(ctx context.Context) error {
	_, err := c.rpc.DisableAllFailpoints(ctx, &failpointservicev1.DisableAllFailpointsRequest{})
	return failpointservice.ControlError(err)
}

// List returns the declared keys and current registration state.
func (c *Client) List(ctx context.Context) ([]failpointcontrol.KeyState, error) {
	request := &failpointservicev1.ListFailpointsRequest{}
	var keys []failpointcontrol.KeyState
	for {
		response, err := c.rpc.ListFailpoints(ctx, request)
		if err != nil {
			return nil, failpointservice.ControlError(err)
		}
		for _, info := range response.GetFailpoints() {
			keys = append(keys, keyState(info))
		}
		request.PageToken = response.GetNextPageToken()
		if request.GetPageToken() == "" {
			return keys, nil
		}
	}
}

// ApplyRules replaces the entire rule set when no configured rules are in force. A zero RuleSet clears it.
func (c *Client) ApplyRules(ctx context.Context, set RuleSet) error {
	data, err := json.Marshal(set)
	if err != nil {
		return fmt.Errorf("%w: encoding failpoint rules: %v", failpointcontrol.ErrInvalidArgument, err)
	}
	_, err = c.rpc.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{RulesJson: string(data)})
	return failpointservice.ControlError(err)
}

var actions = map[failpointservicev1.FailpointAction]failpointcontrol.Action{
	failpointservicev1.FailpointAction_FAILPOINT_ACTION_UNSPECIFIED: failpointcontrol.ActionNone,
	failpointservicev1.FailpointAction_FAILPOINT_ACTION_ON:          failpointcontrol.ActionSwitchOn,
	failpointservicev1.FailpointAction_FAILPOINT_ACTION_RETURN:      failpointcontrol.ActionReturn,
	failpointservicev1.FailpointAction_FAILPOINT_ACTION_BLOCK:       failpointcontrol.ActionBlock,
	failpointservicev1.FailpointAction_FAILPOINT_ACTION_PANIC:       failpointcontrol.ActionPanic,
	failpointservicev1.FailpointAction_FAILPOINT_ACTION_PAUSE:       failpointcontrol.ActionPause,
	failpointservicev1.FailpointAction_FAILPOINT_ACTION_CALL:        failpointcontrol.ActionCall,
}

var recurrences = map[failpointservicev1.FailpointRecurrence]failpointcontrol.Recurrence{
	failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE:   failpointcontrol.RecurrenceOnce,
	failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS: failpointcontrol.RecurrenceAlways,
	failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_TIMES:  failpointcontrol.RecurrenceTimes,
}

func keyState(info *failpointservicev1.FailpointInfo) failpointcontrol.KeyState {
	key := failpointcontrol.KeyState{Key: info.GetKey(), Description: info.GetDescription()}
	switch info.GetKind() {
	case failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_FAULT:
		key.Kind = failpoint.KeyKindFault
	case failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_SWITCH:
		key.Kind = failpoint.KeyKindSwitch
	default:
	}
	if info.GetKeyClass() == failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_EXACT_ONLY {
		key.Class = failpoint.KeyClassExactOnly
	}
	for _, reg := range info.GetRegistrations() {
		key.Registrations = append(key.Registrations, failpointcontrol.RegistrationState{
			Scope: reg.GetScope(), Enabled: reg.GetEnabled(), Action: actions[reg.GetAction()],
			Recurrence: recurrences[reg.GetRecurrence()], RemainingFires: reg.GetRemainingFires(),
		})
	}
	return key
}
