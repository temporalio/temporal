package parallelsuitelint

import (
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"sync"
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type awaitSignatureSuite struct {
	parallelsuite.Suite[*awaitSignatureSuite]
}

func TestAwaitSignature(t *testing.T) {
	parallelsuite.Run(t, &awaitSignatureSuite{})
}

// The source importer is slow and not safe for concurrent use, so tests share one behind a lock.
var (
	stdMu       sync.Mutex
	stdImporter = importer.ForCompiler(token.NewFileSet(), "source", nil)
)

// memoryImporter resolves the listed packages from memory and everything else from source.
type memoryImporter struct {
	pkgs map[string]*types.Package
}

func (m memoryImporter) Import(path string) (*types.Package, error) {
	if pkg, ok := m.pkgs[path]; ok {
		return pkg, nil
	}
	stdMu.Lock()
	defer stdMu.Unlock()
	return stdImporter.Import(path)
}

func (s *awaitSignatureSuite) check(imp types.Importer, path, source string) *types.Package {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path+".go", source, 0)
	s.NoError(err)
	pkg, err := (&types.Config{Importer: imp}).Check(path, fset, []*ast.File{file}, nil)
	s.NoError(err)
	return pkg
}

// wrapper type-checks a package whose T aliases an await package that declares no functions,
// as happens when export data omits declarations of a transitively imported package.
func (s *awaitSignatureSuite) wrapper(source string) *types.Package {
	await := s.check(memoryImporter{}, awaitPath, "package await\n\ntype T struct{}\n")
	return s.check(memoryImporter{pkgs: map[string]*types.Package{awaitPath: await}}, "wrapper", `package wrapper

import (
	"context"
	"sync"
	"testing"
	"time"

	"`+awaitPath+`"
)

type T = await.T

var (
	_ context.Context
	_ sync.WaitGroup
	_ testing.TB
	_ time.Duration
)

`+source)
}

func (s *awaitSignatureSuite) TestWrappersMatchWithoutDeclarations() {
	pkg := s.wrapper(`
func Require(context.Context, testing.TB, func(*T), time.Duration, time.Duration)                  {}
func Requiref(context.Context, testing.TB, func(*T), time.Duration, time.Duration, string, ...any) {}
func RequireTrue(testing.TB, func() bool, time.Duration, time.Duration)                            {}
func RequireTruef(testing.TB, func() bool, time.Duration, time.Duration, string, ...any)           {}
func Rcv[V any](testing.TB, <-chan V) V                                                            { var zero V; return zero }
func Snd[V any](testing.TB, chan<- V, V)                                                           {}
func WaitGroup(testing.TB, *sync.WaitGroup)                                                        {}
`)
	for _, name := range []string{"Require", "Requiref", "RequireTrue", "RequireTruef", "Rcv", "Snd", "WaitGroup"} {
		s.Run(name, func(s *awaitSignatureSuite) {
			fn, ok := pkg.Scope().Lookup(name).(*types.Func)
			s.True(ok)
			s.True(isAwaitFunction(fn))
		})
	}
}

func (s *awaitSignatureSuite) TestMismatchedWrappersAreRejected() {
	for _, tc := range []struct {
		name   string
		source string
	}{
		{"unknown function", `func Other(testing.TB, func() bool, time.Duration, time.Duration) {}`},
		{"missing variadic arguments", `func RequireTruef(testing.TB, func() bool, time.Duration, time.Duration, string) {}`},
		{"wrong attempt type", `func Require(context.Context, testing.TB, func(*struct{}), time.Duration, time.Duration) {}`},
		{"wrong test handle", `func RequireTrue(*testing.T, func() bool, time.Duration, time.Duration) {}`},
		{"wrong arity", `func Require(testing.TB, func(*T), time.Duration, time.Duration) {}`},
		{"constrained channel element", `func Rcv[V comparable](testing.TB, <-chan V) V { var zero V; return zero }`},
		{"receive from the wrong direction", `func Rcv[V any](testing.TB, chan<- V) V { var zero V; return zero }`},
		{"send with a result", `func Snd[V any](testing.TB, chan<- V, V) error { return nil }`},
		{"variadic channel function", `func Snd[V any](testing.TB, chan<- V, ...V) {}`},
		{"wait group passed by value", `func WaitGroup(testing.TB, sync.WaitGroup) {}`},
	} {
		s.Run(tc.name, func(s *awaitSignatureSuite) {
			pkg := s.wrapper(tc.source)
			for _, name := range pkg.Scope().Names() {
				fn, ok := pkg.Scope().Lookup(name).(*types.Func)
				if !ok {
					continue
				}
				s.False(isAwaitFunction(fn), "%s should not match", name)
			}
		})
	}
}
