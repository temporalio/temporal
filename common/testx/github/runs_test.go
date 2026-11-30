package github

func (s *githubSuite) TestRunShortSHA() {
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
		s.Run(tt.name, func(s *githubSuite) {
			run := Run{HeadSHA: tt.sha}
			s.Equal(tt.expected, run.ShortSHA())
		})
	}
}
