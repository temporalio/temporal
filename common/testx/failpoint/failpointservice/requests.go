package failpointservice

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointcontrol"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"go.temporal.io/testx/failpoint/internal/options"
	controlstatus "go.temporal.io/testx/failpoint/internal/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func (h *Service) injectionOptions(target *failpointservicev1.Target, kind failpoint.KeyKind, recurrence failpointservicev1.FailpointRecurrence, requestID string) ([]options.Option, error) {
	opts := []options.Option{failpointcontrol.WithScope(target.GetScope()), failpointcontrol.WithRequestID(requestID)}
	switch recurrence {
	case failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE:
		return append(opts, failpointcontrol.Once()), nil
	case failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS:
		return opts, nil
	default:
		return nil, h.injectionError(target, kind, controlstatus.InvalidArgument("recurrence must be ONCE or ALWAYS"))
	}
}

// injectionError gives target validation precedence over wire field errors.
func (h *Service) injectionError(target *failpointservicev1.Target, kind failpoint.KeyKind, wireErr error) error {
	if err := h.controller.ValidateTarget(target.GetKey(), target.GetScope(), kind); err != nil {
		return controlstatus.Encode(err)
	}
	return wireErr
}

func parseReturnError(request *failpointservicev1.InjectReturnRequest) (injectedErr, invalidArgumentErr error) {
	name, message := request.GetErrorName(), request.GetErrorMessage()
	if len(name) > maxMessageBytes || len(message) > maxMessageBytes {
		return nil, controlstatus.InvalidArgument(fmt.Sprintf("an error name or message exceeds %d bytes", maxMessageBytes))
	}
	switch request.GetError().(type) {
	case *failpointservicev1.InjectReturnRequest_ErrorName:
		return failpointcontrol.ErrorName(name), nil
	case *failpointservicev1.InjectReturnRequest_ErrorMessage:
		return errors.New(message), nil
	default:
		return nil, controlstatus.InvalidArgument("set exactly one of error_name and error_message")
	}
}

func parseUnblockError(name, message *wrapperspb.StringValue) (injected, err error) {
	if len(name.GetValue()) > maxMessageBytes || len(message.GetValue()) > maxMessageBytes {
		return nil, controlstatus.InvalidArgument(fmt.Sprintf("an error name or message exceeds %d bytes", maxMessageBytes))
	}
	switch {
	case name != nil && message != nil:
		return nil, controlstatus.InvalidArgument("set at most one of error_name and error_message")
	case name != nil:
		return failpointcontrol.ErrorName(name.GetValue()), nil
	case message != nil:
		return errors.New(message.GetValue()), nil
	default:
		return nil, nil
	}
}

func parseDuration(value *durationpb.Duration) (time.Duration, error) {
	if err := value.CheckValid(); err != nil {
		return 0, controlstatus.InvalidArgument(err.Error())
	}
	duration := value.AsDuration()
	roundTrip := durationpb.New(duration)
	if roundTrip.GetSeconds() != value.GetSeconds() || roundTrip.GetNanos() != value.GetNanos() {
		return 0, controlstatus.InvalidArgument("pause duration must fit in a time.Duration")
	}
	return duration, nil
}

func parseRules(data string) (failpointcontrol.RuleSetSpec, error) {
	if data == "" {
		return failpointcontrol.RuleSetSpec{}, nil
	}
	if len(data) > maxRulesBytes {
		return failpointcontrol.RuleSetSpec{}, controlstatus.InvalidArgument(fmt.Sprintf("rules exceed %d bytes", maxRulesBytes))
	}
	value := jsontext.Value(data)
	if value.Kind() != '{' {
		return failpointcontrol.RuleSetSpec{}, controlstatus.InvalidArgument("failpoint rules must be a JSON object")
	}
	spec, err := failpoint.DecodeRules(value)
	if err != nil {
		return failpointcontrol.RuleSetSpec{}, controlstatus.InvalidArgument(err.Error())
	}
	return spec, nil
}

var wireActions = map[failpointcontrol.Action]failpointservicev1.FailpointAction{
	failpointcontrol.ActionNone:     failpointservicev1.FailpointAction_FAILPOINT_ACTION_UNSPECIFIED,
	failpointcontrol.ActionSwitchOn: failpointservicev1.FailpointAction_FAILPOINT_ACTION_ON,
	failpointcontrol.ActionReturn:   failpointservicev1.FailpointAction_FAILPOINT_ACTION_RETURN,
	failpointcontrol.ActionBlock:    failpointservicev1.FailpointAction_FAILPOINT_ACTION_BLOCK,
	failpointcontrol.ActionPanic:    failpointservicev1.FailpointAction_FAILPOINT_ACTION_PANIC,
	failpointcontrol.ActionPause:    failpointservicev1.FailpointAction_FAILPOINT_ACTION_PAUSE,
	failpointcontrol.ActionCall:     failpointservicev1.FailpointAction_FAILPOINT_ACTION_CALL,
}

var wireRecurrences = map[failpointcontrol.Recurrence]failpointservicev1.FailpointRecurrence{
	failpointcontrol.RecurrenceOnce:   failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE,
	failpointcontrol.RecurrenceAlways: failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS,
	failpointcontrol.RecurrenceTimes:  failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_TIMES,
}

var wireOwners = map[failpointcontrol.Owner]failpointservicev1.FailpointRegistrationOwner{
	failpointcontrol.OwnerProcess: failpointservicev1.FailpointRegistrationOwner_FAILPOINT_REGISTRATION_OWNER_PROCESS,
	failpointcontrol.OwnerControl: failpointservicev1.FailpointRegistrationOwner_FAILPOINT_REGISTRATION_OWNER_CONTROL,
}

func describeKey(key failpointcontrol.KeyState) *failpointservicev1.FailpointInfo {
	info := &failpointservicev1.FailpointInfo{
		Key: key.Key, Description: key.Description, Kind: failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_FAULT, KeyClass: failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_WILDCARD,
	}
	if key.Kind == failpoint.KeyKindSwitch {
		info.Kind = failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_SWITCH
	}
	if key.Class == failpointcontrol.KeyClassExactOnly {
		info.KeyClass = failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_EXACT_ONLY
	}
	for _, state := range key.Registrations {
		info.Registrations = append(info.Registrations, &failpointservicev1.Registration{
			Scope: state.Scope, Enabled: state.Enabled, Action: wireActions[state.Action],
			Spent: state.Spent, Owner: wireOwners[state.Owner],
			Recurrence: wireRecurrences[state.Recurrence], RemainingFires: state.RemainingFires,
		})
	}
	return info
}
