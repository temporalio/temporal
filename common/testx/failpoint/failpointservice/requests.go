package failpointservice

import (
	"encoding/json/jsontext"
	"errors"
	"math"
	"strings"
	"time"

	"go.temporal.io/testx/failpoint"
	failpointservicev1 "go.temporal.io/testx/failpoint/failpointservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const maxScopeBytes = 1024

type target struct {
	key     failpoint.KeyInfo
	matcher failpoint.Matcher
}

func parseTarget(dimensions map[string]failpoint.Dimension, request *failpointservicev1.Target, kind failpoint.KeyKind) (target, error) {
	name := request.GetKey()
	if name == "" {
		return target{}, status.Error(codes.InvalidArgument, "a failpoint key is required")
	}
	key, ok := failpoint.LookupKey(name)
	if !ok {
		keys := failpoint.Keys()
		names := make([]string, 0, len(keys))
		for _, known := range keys {
			names = append(names, known.Name)
		}
		return target{}, status.Errorf(codes.NotFound, "unknown failpoint %q; known keys: %s", name, strings.Join(names, ", "))
	}
	if kind != 0 && key.Kind != kind {
		return target{}, status.Errorf(codes.InvalidArgument, "operation requires a %s key; %q is a %s key", kind, name, key.Kind)
	}
	scope := request.GetScope()
	size := 0
	for dimension, value := range scope {
		size += len(dimension) + len(value)
		if size > maxScopeBytes {
			return target{}, status.Errorf(codes.InvalidArgument, "scope exceeds %d bytes", maxScopeBytes)
		}
	}
	matcher, err := failpoint.MatchScope(scope, dimensions)
	if err != nil {
		return target{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return target{key: key, matcher: matcher}, nil
}

func parseInjection(dimensions map[string]failpoint.Dimension, request *failpointservicev1.Target, recurrence failpointservicev1.FailpointRecurrence, kind failpoint.KeyKind) (target, failpoint.Recurrence, error) {
	target, err := parseTarget(dimensions, request, kind)
	if err != nil {
		return target, 0, err
	}
	switch recurrence {
	case failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE:
		return target, failpoint.Once, nil
	case failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS:
		return target, 0, nil
	default:
		return target, 0, status.Error(codes.InvalidArgument, "recurrence must be ONCE or ALWAYS")
	}
}

func parseReturnError(name, message *wrapperspb.StringValue) (injected, err error) {
	if len(name.GetValue()) > maxMessageBytes || len(message.GetValue()) > maxMessageBytes {
		return nil, status.Errorf(codes.InvalidArgument, "an error name or message exceeds %d bytes", maxMessageBytes)
	}
	switch {
	case (name == nil) == (message == nil):
		return nil, status.Error(codes.InvalidArgument, "set exactly one of error_name and error_message")
	case name != nil:
		injected, err := failpoint.ResolveError(name.GetValue())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return injected, nil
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

func parseRules(dimensions map[string]failpoint.Dimension, data string) (failpoint.RuleSet, error) {
	if data == "" {
		return failpoint.RuleSet{}, nil
	}
	if len(data) > maxRulesBytes {
		return failpoint.RuleSet{}, status.Errorf(codes.InvalidArgument, "rules exceed %d bytes", maxRulesBytes)
	}
	value := jsontext.Value(data)
	if value.Kind() != '{' {
		return failpoint.RuleSet{}, status.Error(codes.InvalidArgument, "failpoint rules must be a JSON object")
	}
	spec, err := failpoint.DecodeRules(value)
	if err != nil {
		return failpoint.RuleSet{}, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(spec.Rules) > maxRules {
		return failpoint.RuleSet{}, status.Errorf(codes.InvalidArgument, "a rule set has at most %d rules", maxRules)
	}
	set, err := spec.Resolve(dimensions, 0)
	if err != nil {
		return failpoint.RuleSet{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return set, nil
}

var wireActions = map[failpoint.Action]failpointservicev1.FailpointAction{
	failpoint.ActionReturn: failpointservicev1.FailpointAction_FAILPOINT_ACTION_RETURN,
	failpoint.ActionBlock:  failpointservicev1.FailpointAction_FAILPOINT_ACTION_BLOCK,
	failpoint.ActionPanic:  failpointservicev1.FailpointAction_FAILPOINT_ACTION_PANIC,
	failpoint.ActionPause:  failpointservicev1.FailpointAction_FAILPOINT_ACTION_PAUSE,
	failpoint.ActionCall:   failpointservicev1.FailpointAction_FAILPOINT_ACTION_CALL,
}

func describeKey(key failpoint.KeyRegistrations) *failpointservicev1.FailpointInfo {
	info := &failpointservicev1.FailpointInfo{
		Key: key.Name, Description: key.Description, Kind: failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_FAULT, KeyClass: failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_CHAOS,
	}
	if key.Kind == failpoint.KeyKindSwitch {
		info.Kind = failpointservicev1.FailpointKeyKind_FAILPOINT_KEY_KIND_SWITCH
	}
	if key.Class == failpoint.KeyClassExactOnly {
		info.KeyClass = failpointservicev1.FailpointKeyClass_FAILPOINT_KEY_CLASS_EXACT_ONLY
	}
	for _, state := range key.Registrations {
		reg := &failpointservicev1.Registration{Scope: state.Scope, Enabled: state.Action != failpoint.ActionNone, Action: wireActions[state.Action]}
		// A switch that returns true is on.
		if key.Kind == failpoint.KeyKindSwitch && state.Action == failpoint.ActionReturn {
			reg.Action = failpointservicev1.FailpointAction_FAILPOINT_ACTION_ON
		}
		reg.RemainingFires = int32(min(state.RemainingFires, math.MaxInt32)) //nolint:gosec // clamped
		switch {
		case state.Once || state.RemainingFires == 1:
			reg.Recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ONCE
		case state.RemainingFires > 1:
			reg.Recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_TIMES
		case reg.GetEnabled():
			reg.Recurrence = failpointservicev1.FailpointRecurrence_FAILPOINT_RECURRENCE_ALWAYS
		default:
		}
		info.Registrations = append(info.Registrations, reg)
	}
	return info
}
