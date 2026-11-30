package softassert_test

import (
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"go.temporal.io/testx/softassert"
)

type softassertSuite struct {
	parallelsuite.Suite[*softassertSuite]
}

func TestSoftassert(t *testing.T) {
	parallelsuite.Run(t, &softassertSuite{})
}

type detail string

func (detail) Key() string {
	return "detail"
}

func (d detail) Value() any {
	return string(d)
}

type recordingLogger struct {
	message string
	tags    []softassert.Tag
	calls   int
}

func (l *recordingLogger) Error(message string, tags ...softassert.Tag) {
	l.message = message
	l.tags = tags
	l.calls++
}

func (s *softassertSuite) TestThat() {
	for _, tc := range []struct {
		name        string
		condition   bool
		wantCalls   int
		wantMessage string
		wantTags    []softassert.Tag
	}{
		{
			name:      "pass",
			condition: true,
		},
		{
			name:        "fail",
			condition:   false,
			wantCalls:   1,
			wantMessage: "failed assertion: invariant",
			wantTags:    []softassert.Tag{softassert.FailedAssertion, detail("value")},
		},
	} {
		s.Run(tc.name, func(s *softassertSuite) {
			logger := &recordingLogger{}
			s.Equal(tc.condition, softassert.That(logger, tc.condition, "invariant", detail("value")))
			s.Equal(tc.wantCalls, logger.calls)
			s.Equal(tc.wantMessage, logger.message)
			s.Equal(tc.wantTags, logger.tags)
		})
	}
}

func (s *softassertSuite) TestFail() {
	logger := &recordingLogger{}
	softassert.Fail(logger, "unreachable", detail("value"))
	s.Equal(1, logger.calls)
	s.Equal("failed assertion: unreachable", logger.message)
	s.Equal([]softassert.Tag{softassert.FailedAssertion, detail("value")}, logger.tags)
}
