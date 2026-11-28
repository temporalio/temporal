package rejections

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type suite struct{ *require.Assertions }

func (*suite) Run(string, func(*suite)) {}

func weak(s *suite, t *testing.T) {
	err := Check()
	s.Error(err) // want "Error only checks that a rejection occurred"

	problems := Validate()
	s.NotEmpty(problems)
	s.Len(problems, 1)

	s.NotNil(Check())         // want "NotNil only checks that a rejection occurred"
	require.Error(t, Check()) // want "Error only checks that a rejection occurred"

	s.Run("child", func(s *suite) {
		inner := Check()
		s.Error(inner) // want "Error only checks that a rejection occurred"
	})
}

func table(s *suite, reject bool) {
	err := Check()
	if reject {
		s.Error(err) // want "Error only checks that a rejection occurred"
	} else {
		s.NoError(err)
	}
}

func identified(s *suite) {
	err := Check()
	s.Error(err)
	s.ErrorIs(err, ErrBad)

	problems := Validate()
	s.NotEmpty(problems)
	s.Equal([]Problem{{Message: "bad"}}, problems)

	var again error
	again = Check()
	s.Error(again)
	s.Equal(ErrBad, again)
}

func unrelated(s *suite) {
	s.NotEmpty(Count())
	s.NotNil(s)
}
