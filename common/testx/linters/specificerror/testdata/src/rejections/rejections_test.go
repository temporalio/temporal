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

func reused(t *testing.T, another error) {
	err := Check()
	require.Error(t, err) // want "Error only checks that a rejection occurred"
	err = another
	require.Error(t, err)
	new(require.Assertions).ErrorIs(err, another)
}

func separatePaths(s *suite, another error, choose bool) {
	err := Check()
	if choose {
		err = another
		s.Error(err) // want "Error only checks that a rejection occurred"
		return
	}
	s.Error(err)
	s.ErrorIs(err, ErrBad)
}

func joined(s *suite, another error, choose bool) {
	err := Check()
	if choose {
		err = another
	}
	s.Error(err)
	s.ErrorIs(err, another)
}

func received(s *suite, errs <-chan error) {
	err := Check()
	s.Error(err) // want "Error only checks that a rejection occurred"
	select {
	case err = <-errs:
		s.ErrorIs(err, ErrBad)
	default:
	}
}

func ranged(s *suite, errs []error) {
	err := Check()
	s.Error(err) // want "Error only checks that a rejection occurred"
	for _, err = range errs {
		s.ErrorIs(err, ErrBad)
	}
}

func formatted(t *testing.T, reject bool) {
	require.Errorf(t, Check(), "expected a rejection") // want "Errorf only checks that a rejection occurred"

	err := Check()
	if reject {
		require.Error(t, err) // want "Error only checks that a rejection occurred"
	} else {
		require.NoErrorf(t, err, "expected success")
	}
}

func fields(s *suite, another error) {
	result := struct{ Err, Other error }{Check(), another}
	s.Error(result.Err) // want "Error only checks that a rejection occurred"
	s.ErrorIs(result.Other, another)
	result.Err = another
	s.Error(result.Err)
	s.ErrorIs(result.Err, another)
}

func promotedField(s *suite) {
	type details struct{ Err error }
	result := struct{ details }{details{Check()}}
	s.Error(result.Err)
	s.ErrorIs(result.details.Err, ErrBad)
}

func methodExpression(r *require.Assertions) {
	(*require.Assertions).Error(r, Check()) // want "Error only checks that a rejection occurred"

	err := Check()
	(*require.Assertions).Error(r, err)
	r.ErrorIs(err, ErrBad)
}
