package queues

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.uber.org/mock/gomock"
)

func TestDLQErrorRuleMatcherConfigUpdates(t *testing.T) {
	t.Parallel()
	client := dynamicconfig.NewMemoryClient()
	collection := dynamicconfig.NewCollection(client, log.NewNoopLogger())
	collection.Start()
	t.Cleanup(collection.Stop)

	setting := dynamicconfig.HistoryTaskDLQErrorRules
	firstRule := setting.Key().String() + "[0]"
	expiry := time.Date(2027, time.January, 15, 20, 0, 0, 0, time.UTC)
	initial := client.OverrideSetting(setting, []dynamicconfig.TaskDLQErrorRule{
		{ErrorPattern: "busy", ExpiryTime: expiry},
		{ErrorPattern: "^busy$", ExpiryTime: expiry},
	})
	t.Cleanup(initial)

	logger := log.NewMockLogger(gomock.NewController(t))
	logger.EXPECT().Warn(invalidDLQErrorRulesMsg, gomock.Any(), gomock.Any())
	matcher := &DLQErrorRuleMatcher{}
	t.Cleanup(matcher.Subscribe(collection, logger, failpointtest.NewRegistry(t)))
	timeSource := clock.NewEventTimeSource()
	timeSource.Update(expiry.Add(-time.Hour))
	executable := &executableImpl{timeSource: timeSource}
	taskMatches := func(message, want string) bool {
		name, ok := matcher.findMatch(executable, errors.New(message))
		return ok && name == want
	}
	name, matched := matcher.findMatch(executable, errors.New("busy"))
	require.True(t, matched)
	require.Equal(t, firstRule, name)

	removeUpdated := client.OverrideSetting(setting, []dynamicconfig.TaskDLQErrorRule{
		{ErrorPattern: "unavailable", ExpiryTime: expiry},
	})
	t.Cleanup(removeUpdated)
	await.RequireTrue(t, func() bool { return taskMatches("unavailable", firstRule) })
	_, matched = matcher.findMatch(executable, errors.New("busy"))
	require.False(t, matched)

	removeInvalid := client.OverrideSetting(setting, []dynamicconfig.TaskDLQErrorRule{
		{ErrorPattern: "unavailable", ExpiryTime: expiry},
		{ErrorPattern: "(", ExpiryTime: expiry},
	})
	t.Cleanup(removeInvalid)
	await.RequireTrue(t, func() bool {
		_, matched := matcher.findMatch(executable, errors.New("unavailable"))
		return !matched
	})
	removeInvalid()
	await.RequireTrue(t, func() bool { return taskMatches("unavailable", firstRule) })

	removeEmpty := client.OverrideSetting(setting, []dynamicconfig.TaskDLQErrorRule{})
	t.Cleanup(removeEmpty)
	await.RequireTrue(t, func() bool {
		_, matched := matcher.findMatch(executable, errors.New("unavailable"))
		return !matched
	})
}
