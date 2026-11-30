package github

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type runsSuite struct {
	parallelsuite.Suite[*runsSuite]
}

func TestRuns(t *testing.T) {
	parallelsuite.Run(t, &runsSuite{})
}

func (s *runsSuite) TestRunShortSHA() {
	tests := []struct {
		name     string
		sha      string
		expected string
	}{
		{
			name:     "normal SHA",
			sha:      "abc1234567890defghijk",
			expected: "abc1234",
		},
		{
			name:     "short SHA",
			sha:      "abc123",
			expected: "abc123",
		},
		{
			name:     "exactly 7 chars",
			sha:      "abc1234",
			expected: "abc1234",
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func(s *runsSuite) {
			run := Run{HeadSHA: tt.sha}
			s.Equal(tt.expected, run.ShortSHA())
		})
	}
}
