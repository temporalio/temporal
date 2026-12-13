package queues

import (
	"fmt"
	"sync/atomic"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/testhooks"
)

// DLQErrorRuleMatcher shares a snapshot of the configured rules across a history host's queues.
type DLQErrorRuleMatcher struct {
	rules atomic.Pointer[[]dlqErrorRule]
}

type dlqErrorRule struct {
	name         string
	matchesError func(string) bool
	namespaces   map[namespace.Name]struct{}
	taskTypes    map[enumsspb.TaskType]struct{}
	minAttempts  int64
	minDelay     time.Duration
	expiryTime   time.Time
}

// Subscribe loads the initial rules and subscribes to updates until canceled.
func (m *DLQErrorRuleMatcher) Subscribe(dc *dynamicconfig.Collection, logger log.Logger, testHooks testhooks.TestHooks) func() {
	initialized := make(chan struct{})
	initial, cancel := dynamicconfig.HistoryTaskDLQErrorRules.Subscribe(dc)(func(rules []dynamicconfig.TaskDLQErrorRule) {
		// A config update can arrive before Subscribe's initial value has been published.
		<-initialized
		m.update(rules, logger)
		testhooks.Call(testHooks, testhooks.HistoryDLQErrorRulesPublished, testhooks.GlobalScope)
	})
	m.update(initial, logger)
	close(initialized)
	return cancel
}

func (m *DLQErrorRuleMatcher) update(rules []dynamicconfig.TaskDLQErrorRule, logger log.Logger) {
	key := dynamicconfig.HistoryTaskDLQErrorRules.Key().String()
	if err := dynamicconfig.ValidateTaskDLQErrorRules(rules); err != nil {
		m.rules.Store(nil)
		logger.Warn("Ignoring invalid DLQ error rules", tag.Key(key), tag.Error(err))
		return
	}
	if len(rules) == 0 {
		m.rules.Store(nil)
		return
	}

	snapshot := make([]dlqErrorRule, len(rules))
	for i, rule := range rules {
		namespaces := make(map[namespace.Name]struct{}, len(rule.Namespaces))
		for _, name := range rule.Namespaces {
			namespaces[namespace.Name(name)] = struct{}{}
		}
		taskTypes := make(map[enumsspb.TaskType]struct{}, len(rule.TaskTypes))
		for _, taskType := range rule.TaskTypes {
			taskTypes[taskType] = struct{}{}
		}
		snapshot[i] = dlqErrorRule{
			name:         fmt.Sprintf("%s[%d]", key, i),
			matchesError: rule.MatchesError,
			namespaces:   namespaces,
			taskTypes:    taskTypes,
			minAttempts:  int64(rule.MinAttempts),
			minDelay:     rule.MinDelay,
			expiryTime:   rule.ExpiryTime,
		}
	}
	m.rules.Store(&snapshot)
}

func (m *DLQErrorRuleMatcher) findMatch(errMsg string, satisfies func(dlqErrorRule) bool) (string, bool) {
	if m == nil {
		return "", false
	}
	rules := m.rules.Load()
	if rules == nil {
		return "", false
	}
	for _, rule := range *rules {
		if rule.matchesError(errMsg) && satisfies(rule) {
			return rule.name, true
		}
	}
	return "", false
}
