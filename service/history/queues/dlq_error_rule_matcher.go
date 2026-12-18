package queues

import (
	"context"
	"fmt"
	"regexp"
	"sync/atomic"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/testx/failpoint"
	testonlyfailpoint "go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var HistoryDLQErrorRulesPublished = testonlyfailpoint.NewValueKey[func()]("history.dlq.error_rules_published", "Notify tests when updated history DLQ error rules are published.")

const invalidDLQErrorRulesMsg = "Ignoring invalid DLQ error rules"

// DLQErrorRuleMatcher shares a snapshot of the configured rules across a history host's queues.
type DLQErrorRuleMatcher struct {
	rules atomic.Pointer[[]dlqErrorRule]
}

type dlqErrorRule struct {
	name               string
	errorPatternRegexp *regexp.Regexp
	namespaces         map[namespace.Name]struct{}
	taskTypes          map[enumsspb.TaskType]struct{}
	minAttempts        int64
	minDelay           time.Duration
	expiryTime         time.Time
}

// Subscribe loads the initial rules and subscribes to updates until canceled.
func (m *DLQErrorRuleMatcher) Subscribe(dc *dynamicconfig.Collection, logger log.Logger, failpointRegistry *failpoint.Registry) func() {
	initialized := make(chan struct{})
	initial, cancel := dynamicconfig.HistoryTaskDLQErrorRules.Subscribe(dc)(func(rules []dynamicconfig.TaskDLQErrorRule) {
		// A config update can arrive before Subscribe's initial value has been published.
		<-initialized
		m.update(rules, logger)
		testonlyfailpoint.Call(context.Background(), HistoryDLQErrorRulesPublished, failpointRegistry)
	})
	m.update(initial, logger)
	close(initialized)
	return cancel
}

func (m *DLQErrorRuleMatcher) update(rules []dynamicconfig.TaskDLQErrorRule, logger log.Logger) {
	key := dynamicconfig.HistoryTaskDLQErrorRules.Key().String()
	if err := dynamicconfig.ValidateTaskDLQErrorRules(rules); err != nil {
		m.rules.Store(nil)
		logger.Warn(invalidDLQErrorRulesMsg, tag.Key(key), tag.Error(err))
		return
	}
	if len(rules) == 0 {
		m.rules.Store(nil)
		return
	}

	snapshot := make([]dlqErrorRule, len(rules))
	for i, rule := range rules {
		errorPatternRegexp := rule.ErrorPatternRegexp()
		if errorPatternRegexp == nil {
			m.rules.Store(nil)
			logger.Warn(invalidDLQErrorRulesMsg, tag.Key(key), tag.Error(fmt.Errorf("rule %d: ErrorPattern is not compiled", i)))
			return
		}
		namespaces := make(map[namespace.Name]struct{}, len(rule.Namespaces))
		for _, name := range rule.Namespaces {
			namespaces[namespace.Name(name)] = struct{}{}
		}
		taskTypes := make(map[enumsspb.TaskType]struct{}, len(rule.TaskTypes))
		for _, taskType := range rule.TaskTypes {
			taskTypes[taskType] = struct{}{}
		}
		snapshot[i] = dlqErrorRule{
			name:               fmt.Sprintf("%s[%d]", key, i),
			errorPatternRegexp: errorPatternRegexp,
			namespaces:         namespaces,
			taskTypes:          taskTypes,
			minAttempts:        int64(rule.MinAttempts),
			minDelay:           rule.MinDelay,
			expiryTime:         rule.ExpiryTime,
		}
	}
	m.rules.Store(&snapshot)
}

func (m *DLQErrorRuleMatcher) findMatch(e *executableImpl, err error) (string, bool) {
	if m == nil {
		return "", false
	}
	rules := m.rules.Load()
	if rules == nil {
		return "", false
	}
	errMsg := err.Error()
	for i := range *rules {
		rule := &(*rules)[i]
		if rule.errorPatternRegexp == nil {
			return "", false
		}
		if rule.errorPatternRegexp.MatchString(errMsg) && rule.appliesTo(e) {
			return rule.name, true
		}
	}
	return "", false
}

func (r *dlqErrorRule) appliesTo(e *executableImpl) bool {
	if !r.expiryTime.IsZero() && !e.timeSource.Now().Before(r.expiryTime) {
		return false
	}
	if len(r.taskTypes) > 0 {
		if _, ok := r.taskTypes[e.GetType()]; !ok {
			return false
		}
	}
	if e.attempt.Load() < r.minAttempts {
		return false
	}
	if r.minDelay > 0 && e.timeSource.Now().Sub(e.GetVisibilityTime()) < r.minDelay {
		return false
	}
	if len(r.namespaces) > 0 {
		nsName, err := e.namespaceRegistry.GetNamespaceName(namespace.ID(e.GetNamespaceID()))
		if _, ok := r.namespaces[nsName]; err != nil || !ok {
			return false
		}
	}
	return true
}
