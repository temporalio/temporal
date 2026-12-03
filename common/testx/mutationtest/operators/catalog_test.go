package operators

import (
	"go/ast"
	"go/types"
	"testing"

	"github.com/avito-tech/go-mutesting/mutator"
	"go.temporal.io/testx/parallelsuite"
)

type operatorsSuite struct {
	parallelsuite.Suite[*operatorsSuite]
}

func TestOperators(t *testing.T) {
	parallelsuite.Run(t, &operatorsSuite{})
}

func (s *operatorsSuite) TestResolveDefaultsPreservesCuratedOperators() {
	resolved, err := Resolve("", "")
	s.NoError(err)
	s.Equal([]string{
		"arithmetic/assign_invert",
		"arithmetic/assignment",
		"arithmetic/base",
		"arithmetic/bitwise",
		"branch/case",
		"branch/else",
		"branch/if",
		"conditional/negated",
		"expression/comparison",
		"loop/break",
		"loop/condition",
		"loop/range_break",
		"numbers/decrementer",
		"numbers/incrementer",
		"statement/remove",
	}, operatorNames(resolved))
}

func (s *operatorsSuite) TestResolveExpandsSelectors() {
	testCases := []struct {
		name    string
		include string
		exclude string
		want    []string
	}{
		{
			name:    "exact replaces defaults",
			include: "branch/if",
			want:    []string{"branch/if"},
		},
		{
			name:    "category replaces defaults",
			include: "branch",
			want:    []string{"branch/case", "branch/else", "branch/if"},
		},
		{
			name:    "default includes opt in",
			include: "default boolean/literal",
			want: []string{
				"arithmetic/assign_invert",
				"arithmetic/assignment",
				"arithmetic/base",
				"arithmetic/bitwise",
				"boolean/literal",
				"branch/case",
				"branch/else",
				"branch/if",
				"conditional/negated",
				"expression/comparison",
				"loop/break",
				"loop/condition",
				"loop/range_break",
				"numbers/decrementer",
				"numbers/incrementer",
				"statement/remove",
			},
		},
		{
			name:    "all is explicit catalog",
			include: "all",
			want: []string{
				"arithmetic/assign_invert",
				"arithmetic/assignment",
				"arithmetic/base",
				"arithmetic/bitwise",
				"boolean/literal",
				"branch/case",
				"branch/else",
				"branch/if",
				"conditional/negated",
				"expression/comparison",
				"loop/break",
				"loop/condition",
				"loop/range_break",
				"numbers/decrementer",
				"numbers/incrementer",
				"statement/remove",
			},
		},
		{
			name:    "exact exclusion wins",
			include: "branch",
			exclude: "branch/else",
			want:    []string{"branch/case", "branch/if"},
		},
		{
			name:    "category exclusion wins",
			include: "all",
			exclude: "arithmetic boolean conditional expression loop numbers statement",
			want:    []string{"branch/case", "branch/else", "branch/if"},
		},
		{
			name:    "overlap deduplicates canonically",
			include: "branch/if branch default branch/if",
			exclude: "arithmetic conditional expression loop numbers statement",
			want:    []string{"branch/case", "branch/else", "branch/if"},
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *operatorsSuite) {

			resolved, err := Resolve(tc.include, tc.exclude)
			s.NoError(err)
			s.Equal(tc.want, operatorNames(resolved))
		})
	}
}

func (s *operatorsSuite) TestResolveRejectsInvalidSelections() {
	testCases := []struct {
		name    string
		include string
		exclude string
		wantErr string
	}{
		{name: "unknown exact", include: "branch/missing", wantErr: `unknown mutation selector "branch/missing"`},
		{name: "unknown category", include: "missing", wantErr: `unknown mutation selector "missing"`},
		{name: "malformed", include: "branch/if/extra", wantErr: `invalid mutation selector "branch/if/extra"`},
		{name: "empty result", include: "branch", exclude: "branch", wantErr: "mutation selection is empty"},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *operatorsSuite) {

			_, err := Resolve(tc.include, tc.exclude)
			s.EqualError(err, tc.wantErr)
		})
	}
}

func (s *operatorsSuite) TestNewCatalogRejectsInvalidDefinitions() {
	noop := func(*types.Package, *types.Info, ast.Node) []mutator.Mutation { return nil }
	testCases := []struct {
		name        string
		definitions []definition
		wantErr     string
	}{
		{
			name: "duplicate",
			definitions: []definition{
				{name: "branch/if", implementation: implementationUpstream, mutate: noop},
				{name: "branch/if", implementation: implementationLocal, mutate: noop},
			},
			wantErr: `duplicate mutation operator "branch/if"`,
		},
		{
			name:        "invalid name",
			definitions: []definition{{name: "branch", implementation: implementationLocal, mutate: noop}},
			wantErr:     `invalid mutation operator name "branch"`,
		},
		{
			name:        "whitespace in name",
			definitions: []definition{{name: "branch/if else", implementation: implementationLocal, mutate: noop}},
			wantErr:     `invalid mutation operator name "branch/if else"`,
		},
		{
			name:        "reserved category",
			definitions: []definition{{name: "all/operator", implementation: implementationLocal, mutate: noop}},
			wantErr:     `reserved mutation operator category "all"`,
		},
		{
			name:        "nil mutator",
			definitions: []definition{{name: "branch/if", implementation: implementationUpstream}},
			wantErr:     `mutation operator "branch/if" has a nil mutator`,
		},
		{
			name:        "invalid implementation",
			definitions: []definition{{name: "branch/if", implementation: "", mutate: noop}},
			wantErr:     `mutation operator "branch/if" has invalid implementation ""`,
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func(s *operatorsSuite) {

			_, err := newCatalog(tc.definitions)
			s.EqualError(err, tc.wantErr)
		})
	}
}

func (s *operatorsSuite) TestListReturnsCanonicalDiscoveryMetadata() {
	descriptors, err := List()
	s.NoError(err)
	s.Len(descriptors, 16)
	s.Equal(Descriptor{
		Name:           "boolean/literal",
		Category:       "boolean",
		Default:        false,
		Implementation: "local",
	}, descriptors[4])
}

func operatorNames(resolved []Operator) []string {
	names := make([]string, 0, len(resolved))
	for _, operator := range resolved {
		names = append(names, operator.Name())
	}
	return names
}
