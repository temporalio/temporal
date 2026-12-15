//go:build test_dep

package failpointservice

import (
	"encoding/json/jsontext"
	"errors"
	"strings"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/failpointservice/v1"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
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

func parseTarget(request *failpointservice.Target, kind failpoint.KeyKind) (target, error) {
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
	matcher, err := failpoint.MatchScope(scope, failpointscope.RuleDimensions)
	if err != nil {
		return target{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return target{key: key, matcher: matcher}, nil
}

func parseInjection(request *failpointservice.Target, recurrence enumsspb.FailpointRecurrence, kind failpoint.KeyKind) (target, failpoint.Recurrence, error) {
	target, err := parseTarget(request, kind)
	if err != nil {
		return target, 0, err
	}
	switch recurrence {
	case enumsspb.FAILPOINT_RECURRENCE_ONCE:
		return target, failpoint.Once, nil
	case enumsspb.FAILPOINT_RECURRENCE_ALWAYS:
		return target, 0, nil
	default:
		return target, 0, status.Error(codes.InvalidArgument, "recurrence must be ONCE or ALWAYS")
	}
}

func parseReturnError(name, message *wrapperspb.StringValue) (injected, err error) {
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

func parseRules(data string) (failpoint.RuleSet, error) {
	if data == "" {
		return failpoint.RuleSet{}, nil
	}
	value := jsontext.Value(data)
	if value.Kind() != '{' {
		return failpoint.RuleSet{}, status.Error(codes.InvalidArgument, "failpoint rules must be a JSON object")
	}
	spec, err := failpoint.DecodeRules(value)
	if err != nil {
		return failpoint.RuleSet{}, status.Error(codes.InvalidArgument, err.Error())
	}
	set, err := spec.Resolve(failpointscope.RuleDimensions, 0)
	if err != nil {
		return failpoint.RuleSet{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return set, nil
}

var wireActions = map[failpoint.Action]enumsspb.FailpointAction{
	failpoint.ActionReturn: enumsspb.FAILPOINT_ACTION_RETURN,
	failpoint.ActionBlock:  enumsspb.FAILPOINT_ACTION_BLOCK,
	failpoint.ActionPanic:  enumsspb.FAILPOINT_ACTION_PANIC,
	failpoint.ActionPause:  enumsspb.FAILPOINT_ACTION_PAUSE,
	failpoint.ActionCall:   enumsspb.FAILPOINT_ACTION_CALL,
}

func describeKey(key failpoint.KeyRegistrations) *failpointservice.FailpointInfo {
	info := &failpointservice.FailpointInfo{
		Key: key.Name, Description: key.Description, Kind: enumsspb.FAILPOINT_KEY_KIND_FAULT, KeyClass: enumsspb.FAILPOINT_KEY_CLASS_CHAOS,
	}
	if key.Kind == failpoint.KeyKindSwitch {
		info.Kind = enumsspb.FAILPOINT_KEY_KIND_SWITCH
	}
	if key.Class == failpoint.KeyClassExactOnly {
		info.KeyClass = enumsspb.FAILPOINT_KEY_CLASS_EXACT_ONLY
	}
	for _, state := range key.Registrations {
		reg := &failpointservice.Registration{Scope: state.Scope, Enabled: state.Action != failpoint.ActionNone, Action: wireActions[state.Action]}
		// A switch that returns true is on.
		if key.Kind == failpoint.KeyKindSwitch && state.Action == failpoint.ActionReturn {
			reg.Action = enumsspb.FAILPOINT_ACTION_ON
		}
		if state.Once {
			reg.Recurrence = enumsspb.FAILPOINT_RECURRENCE_ONCE
		} else if reg.GetEnabled() {
			reg.Recurrence = enumsspb.FAILPOINT_RECURRENCE_ALWAYS
		}
		info.Registrations = append(info.Registrations, reg)
	}
	return info
}
