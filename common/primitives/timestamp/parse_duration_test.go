package timestamp

import (
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type ParseDurationSuite struct {
	suite.Suite
}

func TestParseDurationSuite(t *testing.T) {
	suite.Run(t, new(ParseDurationSuite))
}

func (s *ParseDurationSuite) TestParseDuration() {
	for _, c := range []struct {
		input    string
		expected time.Duration // -1 means error
	}{
		{"1h", time.Hour},
		{"3m30s", 3*time.Minute + 30*time.Second},
		{"1d", 24 * time.Hour},
		{"3d", 3 * 24 * time.Hour},
		{"5d6h15m", 5*24*time.Hour + 6*time.Hour + 15*time.Minute},
		{"5.25d15m", 5*24*time.Hour + 6*time.Hour + 15*time.Minute},
		{".5d", 12 * time.Hour},
		{"-10d12.25h", -(10*24*time.Hour + 12*time.Hour + 15*time.Minute)},
		{"3m2h1d", 3*time.Minute + 2*time.Hour + 1*24*time.Hour},
		{"8m7h6d5d4h3m", 8*time.Minute + 7*time.Hour + 6*24*time.Hour + 5*24*time.Hour + 4*time.Hour + 3*time.Minute},
		{"0.0000001d", 8640 * time.Microsecond},
		{"0.00000001d", 864 * time.Microsecond},
		{"1.0000001d", 24*time.Hour + 8640*time.Microsecond},
		{"0.7d", 16*time.Hour + 48*time.Minute},
		{"0.3d", 7*time.Hour + 12*time.Minute},
		{"32.014d", 768*time.Hour + 20*time.Minute + 9600*time.Millisecond},
		{"7", -1},         // error
		{"", -1},          // error
		{"10000000h", -1}, // error out of bounds
		{"1000000d", -1},  // error out of bounds
		{"1.2.3d", -1},    // error malformed number
		{"1..5d", -1},     // error malformed number
		{"2h1.2.3d", -1},  // error malformed number
	} {
		got, err := ParseDuration(c.input)
		if c.expected == -1 {
			s.Error(err)
		} else {
			s.Equal(c.expected, got)
		}
	}
}

func (s *ParseDurationSuite) TestParseDurationDefaultDays() {
	for _, c := range []struct {
		input    string
		expected time.Duration // -1 means error
	}{
		{"3m30s", 3*time.Minute + 30*time.Second},
		{"7", 7 * 24 * time.Hour},
		{"7.5", 7*24*time.Hour + 12*time.Hour},
		{".75", 18 * time.Hour},
		{"2.75", 2*24*time.Hour + 18*time.Hour},
		{"", -1}, // error
	} {
		got, err := ParseDurationDefaultDays(c.input)
		if c.expected == -1 {
			s.Error(err)
		} else {
			s.Equal(c.expected, got)
		}
	}
}

func (s *ParseDurationSuite) TestParseDurationDefaultSeconds() {
	for _, c := range []struct {
		input    string
		expected time.Duration // -1 means error
	}{
		{"3m30s", 3*time.Minute + 30*time.Second},
		{"7", 7 * time.Second},
		{"", -1}, // error
	} {
		got, err := ParseDurationDefaultSeconds(c.input)
		if c.expected == -1 {
			s.Error(err)
		} else {
			s.Equal(c.expected, got)
		}
	}
}

func (s *ParseDurationSuite) TestParseHHMMSSDuration() {
	for _, c := range []struct {
		input    string
		expected time.Duration // -1 means error
	}{
		{"1:00:00", 1 * time.Hour},
		{"123:05:10", 123*time.Hour + 5*time.Minute + 10*time.Second},
		{"00:05:10", 5*time.Minute + 10*time.Second},
		{"-12:05:10", -1},
		{"12:61:10", -1},
		{"12:05:61", -1},
		{"", -1},
	} {
		got, err := ParseHHMMSSDuration(c.input)
		if c.expected == -1 {
			s.Error(err)
		} else {
			s.Equal(c.expected, got)
		}
	}
}
