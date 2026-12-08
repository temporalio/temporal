package junit

import (
	"encoding/xml"
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type junitSuite struct {
	parallelsuite.Suite[*junitSuite]
}

func TestJUnit(t *testing.T) {
	parallelsuite.Run(t, &junitSuite{})
}

func (s *junitSuite) TestRead() {
	tests := []struct {
		name    string
		content string
		want    Testsuites
	}{
		{
			name: "testsuites root",
			content: `<testsuites tests="1">
    <testsuite name="suite" tests="1" failures="0" errors="0" id="0" time="">
        <testcase name="TestOne" classname="example.com/tests"></testcase>
    </testsuite>
</testsuites>`,
			want: Testsuites{
				XMLName: xml.Name{Local: "testsuites"},
				Tests:   1,
				Suites: []Testsuite{{
					Name:  "suite",
					Tests: 1,
					Testcases: []Testcase{{
						Name:      "TestOne",
						Classname: "example.com/tests",
					}},
				}},
			},
		},
		{
			name: "testsuite root with aggregate attributes",
			content: `<testsuite name="suite" tests="10" failures="3" errors="2" skipped="4" disabled="1" id="0" time="5.5">
	<testcase name="TestOne" classname="example.com/tests">
		<skipped></skipped>
	</testcase>
</testsuite>`,
			want: Testsuites{
				Tests:    10,
				Errors:   2,
				Failures: 3,
				Skipped:  4,
				Disabled: 1,
				Time:     "5.5",
				Suites: []Testsuite{{
					Name:     "suite",
					Tests:    10,
					Failures: 3,
					Errors:   2,
					Disabled: 1,
					Skipped:  4,
					Time:     "5.5",
					Testcases: []Testcase{{
						Name:      "TestOne",
						Classname: "example.com/tests",
						Skipped:   &Result{},
					}},
				}},
			},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func(s *junitSuite) {
			path := filepath.Join(s.T().TempDir(), "junit.xml")
			s.NoError(os.WriteFile(path, []byte(tt.content), 0o644))

			report, err := Read(path)
			s.NoError(err)
			s.Equal(tt.want, *report)
		})
	}
}

func (s *junitSuite) TestReadErrors() {
	s.Run("missing file", func(s *junitSuite) {
		_, err := Read(filepath.Join(s.T().TempDir(), "missing.xml"))
		s.ErrorContains(err, "failed to open JUnit report file")
		s.NotErrorIs(err, errRead)
	})

	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{
			name:    "unexpected root",
			content: `<foo></foo>`,
			wantErr: `unexpected root element "foo"`,
		},
		{
			name:    "malformed XML",
			content: `<testsuite>`,
			wantErr: "failed to read JUnit report file",
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func(s *junitSuite) {
			path := filepath.Join(s.T().TempDir(), "junit.xml")
			s.NoError(os.WriteFile(path, []byte(tt.content), 0o644))

			_, err := Read(path)
			s.ErrorContains(err, tt.wantErr)
			s.ErrorIs(err, errRead)
		})
	}
}

func (s *junitSuite) TestWrite() {
	path := filepath.Join(s.T().TempDir(), "junit.xml")
	report := &Testsuites{
		Tests: 1,
		Suites: []Testsuite{{
			Name:     "suite",
			Tests:    1,
			Failures: 0,
			Errors:   0,
			ID:       0,
			Time:     "",
			Testcases: []Testcase{{
				Name:      "TestOne",
				Classname: "example.com/tests",
			}},
		}},
	}

	s.NoError(Write(path, report))
	content, err := os.ReadFile(path)
	s.NoError(err)
	s.Equal(`<testsuites tests="1">
    <testsuite name="suite" tests="1" failures="0" errors="0" id="0" time="">
        <testcase name="TestOne" classname="example.com/tests"></testcase>
    </testsuite>
</testsuites>`, string(content))
}

func (s *junitSuite) TestReadTestcases() {
	path := filepath.Join(s.T().TempDir(), "junit.xml")
	s.NoError(os.WriteFile(path, []byte(`<testsuites>
	<testsuite name="suite-1"><testcase name="TestOne"></testcase></testsuite>
	<testsuite name="suite-2"><testcase name="TestTwo"></testcase></testsuite>
</testsuites>`), 0o600))

	cases, err := ReadTestcases(path)
	s.NoError(err)
	s.Equal([]Testcase{{Name: "TestOne"}, {Name: "TestTwo"}}, cases)
}

func (s *junitSuite) TestSplitAttempt() {
	tests := []struct {
		name    string
		input   string
		base    string
		attempt string
	}{
		{name: "first attempt", input: "TestOne", base: "TestOne"},
		{name: "retry", input: "TestOne/Subtest (retry 2)", base: "TestOne/Subtest", attempt: "2"},
		{name: "final retry", input: "example.com/tests (retry 3) (final)", base: "example.com/tests", attempt: "3"},
		{name: "final marker only", input: "TestOne (final)", base: "TestOne"},
	}
	for _, tt := range tests {
		s.Run(tt.name, func(s *junitSuite) {
			base, attempt := SplitAttempt(tt.input)
			s.Equal([2]string{tt.base, tt.attempt}, [2]string{base, attempt})
		})
	}
}
