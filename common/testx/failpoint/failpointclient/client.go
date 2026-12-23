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
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/failpoint/internal/options"
	controlstatus "go.temporal.io/testx/failpoint/internal/status"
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

var _ failpointcontrol.Control = (*Client)(nil)

func operationOptions(ctx context.Context, operation string, allowed options.Kind, opts []failpointcontrol.Option) (options.Settings, error) {
	if err := ctx.Err(); err != nil {
		return options.Settings{}, err
	}
	settings := options.Resolve(opts...)
	if err := settings.Validate(operation, allowed); err != nil {
		return settings, invalidArgument{err}
	}
	if allowed&options.RequestID != 0 && settings.RequestID == "" {
		settings.RequestID = uuid.NewString()
	}
	return settings, nil
}

type invalidArgument struct{ error }

func (invalidArgument) Unwrap() error { return failpointcontrol.ErrInvalidArgument }

func target(key string, s options.Settings) *failpointservicev1.Target {
	return &failpointservicev1.Target{Key: key, Scope: s.Scope}
}

func recurrence(s options.Settings) failpointservicev1.FailpointRecurrence {
	if s.Once {
		return failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE
	}
	return failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS
}

// Return injects an error by message or, with ErrorName, by declared name.
func (c *Client) Return(ctx context.Context, key string, err error, opts ...failpointcontrol.Option) error {
	settings, optionErr := operationOptions(ctx, "Return", options.Injection, opts)
	if optionErr != nil {
		return optionErr
	}
	request := &failpointservicev1.InjectReturnRequest{
		Target:     target(key, settings),
		Recurrence: recurrence(settings),
		RequestId:  settings.RequestID,
	}
	if name, ok := err.(failpointcontrol.ErrorName); ok {
		request.Error = &failpointservicev1.InjectReturnRequest_ErrorName{ErrorName: string(name)}
	} else if err != nil {
		request.Error = &failpointservicev1.InjectReturnRequest_ErrorMessage{ErrorMessage: err.Error()}
	}
	_, rpcErr := c.rpc.InjectReturn(ctx, request)
	return controlstatus.Decode(rpcErr)
}

// Block holds executions until released or their context ends.
func (c *Client) Block(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "Block", options.Injection, opts)
	if err != nil {
		return err
	}
	_, err = c.rpc.InjectBlock(ctx, &failpointservicev1.InjectBlockRequest{Target: target(key, settings), Recurrence: recurrence(settings), RequestId: settings.RequestID})
	return controlstatus.Decode(err)
}

// WaitBlocked waits for an execution to reach the block registered at the exact scope.
func (c *Client) WaitBlocked(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "WaitBlocked", options.Scope, opts)
	if err != nil {
		return err
	}
	_, err = c.rpc.AwaitBlock(ctx, &failpointservicev1.AwaitBlockRequest{Target: target(key, settings)})
	return controlstatus.Decode(err)
}

// UnblockOne releases exactly one execution from the block at the exact key and scope.
func (c *Client) UnblockOne(ctx context.Context, key string, err error, opts ...failpointcontrol.Option) error {
	settings, optionErr := operationOptions(ctx, "UnblockOne", options.ScopedMutation, opts)
	if optionErr != nil {
		return optionErr
	}
	name, message := wireError(err)
	_, rpcErr := c.rpc.UnblockFailpoint(ctx, &failpointservicev1.UnblockFailpointRequest{
		Target: target(key, settings), RequestId: settings.RequestID, ErrorName: name, ErrorMessage: message,
	})
	return controlstatus.Decode(rpcErr)
}

func wireError(err error) (name, message *wrapperspb.StringValue) {
	if name, ok := err.(failpointcontrol.ErrorName); ok {
		return wrapperspb.String(string(name)), nil
	}
	if err != nil {
		return nil, wrapperspb.String(err.Error())
	}
	return nil, nil
}

// Panic makes the fault key panic with an error containing message.
func (c *Client) Panic(ctx context.Context, key, message string, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "Panic", options.Injection, opts)
	if err != nil {
		return err
	}
	_, err = c.rpc.InjectPanic(ctx, &failpointservicev1.InjectPanicRequest{Target: target(key, settings), Recurrence: recurrence(settings), Message: message, RequestId: settings.RequestID})
	return controlstatus.Decode(err)
}

// Pause delays executions until the duration elapses, the registration is released, or their context ends.
func (c *Client) Pause(ctx context.Context, key string, duration time.Duration, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "Pause", options.Injection, opts)
	if err != nil {
		return err
	}
	_, err = c.rpc.InjectPause(ctx, &failpointservicev1.InjectPauseRequest{Target: target(key, settings), Recurrence: recurrence(settings), Duration: durationpb.New(duration), RequestId: settings.RequestID})
	return controlstatus.Decode(err)
}

// EnableSwitch makes matching executions take the alternate branch.
func (c *Client) EnableSwitch(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "EnableSwitch", options.Injection, opts)
	if err != nil {
		return err
	}
	_, err = c.rpc.EnableSwitch(ctx, &failpointservicev1.EnableSwitchRequest{Target: target(key, settings), Recurrence: recurrence(settings), RequestId: settings.RequestID})
	return controlstatus.Decode(err)
}

// Remove removes the control-owned registration for the key and exact scope.
func (c *Client) Remove(ctx context.Context, key string, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "Remove", options.ScopedMutation, opts)
	if err != nil {
		return err
	}
	_, err = c.rpc.RemoveFailpoint(ctx, &failpointservicev1.RemoveFailpointRequest{Target: target(key, settings), RequestId: settings.RequestID})
	return controlstatus.Decode(err)
}

// RemoveAll removes all control-owned registrations and releases the executions they hold.
func (c *Client) RemoveAll(ctx context.Context, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "RemoveAll", options.RequestID, opts)
	if err != nil {
		return err
	}
	_, err = c.rpc.RemoveAllFailpoints(ctx, &failpointservicev1.RemoveAllFailpointsRequest{RequestId: settings.RequestID})
	return controlstatus.Decode(err)
}

// List returns the declared keys and current registration state.
func (c *Client) List(ctx context.Context, opts ...failpointcontrol.Option) ([]failpointcontrol.KeyState, error) {
	_, err := operationOptions(ctx, "List", 0, opts)
	if err != nil {
		return nil, err
	}
	request := &failpointservicev1.ListFailpointsRequest{}
	var keys []failpointcontrol.KeyState
	const maxPages = 10_000
	seen := make(map[string]struct{})
	for range maxPages {
		response, err := c.rpc.ListFailpoints(ctx, request)
		if err != nil {
			return nil, controlstatus.Decode(err)
		}
		for _, info := range response.GetFailpoints() {
			keys = append(keys, keyState(info))
		}
		request.PageToken = response.GetNextPageToken()
		token := request.GetPageToken()
		if token == "" {
			return keys, nil
		}
		if _, ok := seen[token]; ok {
			return nil, fmt.Errorf("%w: repeated failpoint list page token", failpointcontrol.ErrInvalidArgument)
		}
		seen[token] = struct{}{}
	}
	return nil, fmt.Errorf("%w: failpoint listing exceeds %d pages", failpointcontrol.ErrLimit, maxPages)
}

// ApplyRules replaces the entire rule set when no configured rules are in force. A zero RuleSet clears it.
func (c *Client) ApplyRules(ctx context.Context, set failpointcontrol.RuleSetSpec, opts ...failpointcontrol.Option) error {
	settings, err := operationOptions(ctx, "ApplyRules", options.RequestID, opts)
	if err != nil {
		return err
	}
	if err := set.ValidateExplicitNulls(); err != nil {
		return invalidArgument{err}
	}
	data, err := json.Marshal(set)
	if err != nil {
		return fmt.Errorf("%w: encoding failpoint rules: %v", failpointcontrol.ErrInvalidArgument, err)
	}
	_, err = c.rpc.ApplyRules(ctx, &failpointservicev1.ApplyRulesRequest{RulesJson: string(data), RequestId: settings.RequestID})
	return controlstatus.Decode(err)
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

var owners = map[failpointservicev1.FailpointRegistrationOwner]failpointcontrol.Owner{
	failpointservicev1.FailpointRegistrationOwner_FAILPOINT_REGISTRATION_OWNER_PROCESS: failpointcontrol.OwnerProcess,
	failpointservicev1.FailpointRegistrationOwner_FAILPOINT_REGISTRATION_OWNER_CONTROL: failpointcontrol.OwnerControl,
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
	switch info.GetKeyClass() {
	case failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_WILDCARD:
		key.Class = failpointcontrol.KeyClassWildcard
	case failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_EXACT_ONLY:
		key.Class = failpointcontrol.KeyClassExactOnly
	default:
	}
	for _, reg := range info.GetRegistrations() {
		key.Registrations = append(key.Registrations, failpointcontrol.RegistrationState{
			Scope: reg.GetScope(), Enabled: reg.GetEnabled(), Action: actions[reg.GetAction()],
			Spent: reg.GetSpent(), Owner: owners[reg.GetOwner()],
			Recurrence: recurrences[reg.GetRecurrence()], RemainingFires: reg.GetRemainingFires(),
		})
	}
	return key
}
