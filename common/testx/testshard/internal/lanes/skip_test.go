package lanes_test

import (
	"slices"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/testshard/internal/lanes"
)

type skipSuite struct {
	parallelsuite.Suite[*skipSuite]
}

func TestSkip(t *testing.T) {
	parallelsuite.Run(t, &skipSuite{})
}

func (s *skipSuite) TestSkipMessageRoundTrip() {
	message := lanes.SkipMessage("TestSuite/TestMethod", 2, 10, 3)
	s.Equal("Skipping TestSuite/TestMethod in test shard 2/10 (it runs in 3)", message)

	var matches [][2]string
	for test, shards := range lanes.ParseSkip(message) {
		matches = append(matches, [2]string{test, shards})
	}
	s.Equal([][2]string{{"TestSuite/TestMethod", "10"}}, matches)
	s.Equal([]lanes.Skip{{Test: "TestSuite/TestMethod", Index: 2, Total: 10, Owner: 3}}, slices.Collect(lanes.ParseSkips(message)))
}

func (s *skipSuite) TestParseSkipFindsAllMessagesInLogText() {
	const message = "test.go:10: Skipping TestOne in test shard 2/03 (it runs in 1)\n" +
		"test.go:11: requires a database\n" +
		"test.go:12: Skipping TestTwo in test shard 2/99999999999999999999 (it runs in 1)"

	var matches [][2]string
	for test, shards := range lanes.ParseSkip(message) {
		matches = append(matches, [2]string{test, shards})
	}
	s.Equal([][2]string{{"TestOne", "03"}, {"TestTwo", "99999999999999999999"}}, matches)
	s.Equal([]lanes.Skip{
		{Test: "TestOne", Index: 2, Total: 3, Owner: 1},
		{Test: "TestTwo", Index: 2, Total: 0, Owner: 1},
	}, slices.Collect(lanes.ParseSkips(message)))
}
