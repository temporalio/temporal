package failpointservice

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func (h *Service) injectionOptions(target *failpointservicev1.Target, recurrence failpointservicev1.FailpointRecurrence, kind failpoint.KeyKind) ([]failpointcontrol.Option, error) {
	scope := failpointcontrol.WithScope(target.GetScope())
	switch recurrence {
	case failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE:
		return []failpointcontrol.Option{scope, failpointcontrol.Once()}, nil
	case failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS:
		return []failpointcontrol.Option{scope}, nil
	default:
		err := status.Error(codes.InvalidArgument, "recurrence must be ONCE or ALWAYS")
		return nil, h.targetError(target, kind, err)
	}
}

// targetError gives key and scope validation precedence over wire validation.
func (h *Service) targetError(target *failpointservicev1.Target, kind failpoint.KeyKind, fallback error) error {
	if err := h.controller.ValidateTarget(target.GetKey(), target.GetScope(), kind); err != nil {
		return err
	}
	return fallback
}

func parseReturnError(name, message *wrapperspb.StringValue) (injected, err error) {
	if len(name.GetValue()) > maxMessageBytes || len(message.GetValue()) > maxMessageBytes {
		return nil, status.Errorf(codes.InvalidArgument, "an error name or message exceeds %d bytes", maxMessageBytes)
	}
	switch {
	case (name == nil) == (message == nil):
		return nil, status.Error(codes.InvalidArgument, "set exactly one of error_name and error_message")
	case name != nil:
		return failpointcontrol.ErrorName(name.GetValue()), nil
	default:
		return errors.New(message.GetValue()), nil
	}
}

func parseDuration(value *durationpb.Duration) (time.Duration, error) {
	if err := value.CheckValid(); err != nil {
		return 0, status.Error(codes.InvalidArgument, err.Error())
	}
	duration := value.AsDuration()
	roundTrip := durationpb.New(duration)
	if duration <= 0 || roundTrip.GetSeconds() != value.GetSeconds() || roundTrip.GetNanos() != value.GetNanos() {
		return 0, status.Error(codes.InvalidArgument, "pause duration must be positive and fit in a time.Duration")
	}
	return duration, nil
}

func parseRules(data string) (failpointcontrol.RuleSetSpec, error) {
	if data == "" {
		return failpointcontrol.RuleSetSpec{}, nil
	}
	if len(data) > maxRulesBytes {
		return failpointcontrol.RuleSetSpec{}, status.Errorf(codes.InvalidArgument, "rules exceed %d bytes", maxRulesBytes)
	}
	value := jsontext.Value(data)
	if value.Kind() != '{' {
		return failpointcontrol.RuleSetSpec{}, status.Error(codes.InvalidArgument, "failpoint rules must be a JSON object")
	}
	spec, err := failpoint.DecodeRules(value)
	if err != nil {
		return failpointcontrol.RuleSetSpec{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return spec, nil
}

var wireActions = map[failpointcontrol.Action]failpointservicev1.FailpointAction{
	failpointcontrol.ActionOn:     failpointservicev1.FailpointAction_FAILPOINT_ACTION_ON,
	failpointcontrol.ActionReturn: failpointservicev1.FailpointAction_FAILPOINT_ACTION_RETURN,
	failpointcontrol.ActionBlock:  failpointservicev1.FailpointAction_FAILPOINT_ACTION_BLOCK,
	failpointcontrol.ActionPanic:  failpointservicev1.FailpointAction_FAILPOINT_ACTION_PANIC,
	failpointcontrol.ActionPause:  failpointservicev1.FailpointAction_FAILPOINT_ACTION_PAUSE,
	failpointcontrol.ActionCall:   failpointservicev1.FailpointAction_FAILPOINT_ACTION_CALL,
}

var wireRecurrences = map[failpointcontrol.Recurrence]failpointservicev1.FailpointRecurrence{
	failpointcontrol.RecurrenceOnce:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
	failpointcontrol.RecurrenceAlways: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	failpointcontrol.RecurrenceTimes:  failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_TIMES,
}

func describeKey(key failpointcontrol.KeyState) *failpointservicev1.FailpointInfo {
	info := &failpointservicev1.FailpointInfo{
		Key: key.Key, Description: key.Description, Kind: failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_FAULT, KeyClass: failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_CHAOS,
	}
	if key.Kind == failpoint.KeyKindSwitch {
		info.Kind = failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_SWITCH
	}
	if key.Class == failpoint.KeyClassExactOnly {
		info.KeyClass = failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_EXACT_ONLY
	}
	for _, state := range key.Registrations {
		info.Registrations = append(info.Registrations, &failpointservicev1.Registration{
			Scope: state.Scope, Enabled: state.Enabled, Action: wireActions[state.Action],
			Recurrence: wireRecurrences[state.Recurrence], RemainingFires: state.RemainingFires,
		})
	}
	return info
}

// controlStatus maps a controller error to a status. An existing status and the end of
// the context stay as they are.
func controlStatus(err error) error {
	switch {
	case errors.Is(err, failpointcontrol.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, failpointcontrol.ErrLimit):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, failpoint.ErrRulesOwned), errors.Is(err, failpointcontrol.ErrProcessOwned), errors.Is(err, failpoint.ErrNotBlocked):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, failpoint.ErrRulesClosed), errors.Is(err, failpointcontrol.ErrClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, failpoint.ErrInvalidRules), errors.Is(err, failpointcontrol.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	if st, ok := status.FromError(err); ok {
		return st.Err()
	}
	return status.Error(codes.Internal, err.Error())
}
