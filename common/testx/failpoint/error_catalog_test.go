package failpoint_test

import (
	"errors"
	"math"
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type catalogSuite struct {
	parallelsuite.Suite[*catalogSuite]
}

func TestCatalogSuite(t *testing.T) {
	parallelsuite.Run(t, &catalogSuite{})
}

// The declaration is at package level, as production code does it. A declaration inside a test
// would panic as a duplicate when the test runs twice.
var (
	errCatalog         = errors.New("declared")
	errCatalogDeclared = failpoint.DeclareError("errcatalog.declared", errCatalog)
)

func (s *catalogSuite) TestDeclareError() {
	s.Run("returns the error that it declared", func(s *catalogSuite) {
		s.Same(errCatalog, errCatalogDeclared)
	})
	for _, tc := range []struct {
		name  string
		given string
		err   error
		want  string
	}{
		{
			name: "empty name",
			err:  errors.New("e"),
			want: "failpoint: empty error name",
		},
		{
			name:  "wildcard in the name",
			given: "errcatalog.*",
			err:   errors.New("e"),
			want:  `failpoint: error name "errcatalog.*" contains "*"`,
		},
		{
			name:  "duplicate name",
			given: "errcatalog.declared",
			err:   errors.New("e"),
			want:  `failpoint: duplicate error "errcatalog.declared"`,
		},
		{
			name:  "uppercase in the name",
			given: "errcatalog.Upper",
			err:   errors.New("e"),
			want:  `failpoint: error name "errcatalog.Upper" must be lowercase and dot-separated (^[a-z0-9_]+(\.[a-z0-9_]+)*$)`,
		},
		{
			name:  "nil error",
			given: "errcatalog.nil",
			want:  `failpoint: error "errcatalog.nil" is a nil error`,
		},
		{
			name:  "typed-nil error",
			given: "errcatalog.typednil",
			err:   (*errorWithPayload)(nil),
			want:  `failpoint: error "errcatalog.typednil" is a typed-nil error of type *failpoint_test.errorWithPayload`,
		},
		{
			name:  "error that is not comparable",
			given: "errcatalog.incomparable",
			err:   errorWithPayload{payload: []int{1}},
			want:  `failpoint: error "errcatalog.incomparable" is not comparable`,
		},
		{
			name:  "error unequal to itself",
			given: "errcatalog.unequal",
			err:   floatError(math.NaN()),
			want:  `failpoint: error "errcatalog.unequal" is unequal to itself`,
		},
	} {
		s.Run(tc.name+" panics", func(s *catalogSuite) {
			s.PanicsWithValue(tc.want, func() {
				_ = failpoint.DeclareError(tc.given, tc.err) //nolint:failpointlint // The invalid declaration must run inside the panic assertion.
			})
		})
	}
}

var errNamed = failpoint.DeclareError("errcatalog.named", errors.New("named"))

func (s *catalogSuite) TestErrorName() {
	s.Equal("errcatalog.named", failpoint.ErrorName(errNamed))
	for _, err := range []error{
		errors.New("named"),
		nil,
		errorWithPayload{payload: []int{1}},
	} {
		s.Empty(failpoint.ErrorName(err))
	}
}
