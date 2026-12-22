package failpointlint

import (
	"go/types"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"golang.org/x/tools/go/analysis/analysistest"
	"golang.org/x/tools/go/packages"
)

type analyzerSuite struct {
	parallelsuite.Suite[*analyzerSuite]
}

func TestAnalyzer(t *testing.T) {
	parallelsuite.Run(t, &analyzerSuite{})
}

func (s *analyzerSuite) TestFixtures() {
	for _, pkg := range []string{
		"a",
		"executeguards",
		"testonlyargs",
		"wrapperregistries",
		// The core failpoint package only checks wrapper registries.
		"go.temporal.io/testx/failpoint",
		"go.temporal.io/testx/failpoint/inner",
	} {
		s.Run(pkg, func(s *analyzerSuite) {
			analysistest.Run(s.T(), analysistest.TestData(), New(), pkg)
		})
	}
}

func (s *analyzerSuite) TestGuardedCallNames() {
	pkgs, err := packages.Load(&packages.Config{Mode: packages.NeedTypes, Context: s.Context()}, testOnlyFailpointPath)
	s.NoError(err)
	s.Len(pkgs, 1)
	s.Empty(pkgs[0].Errors)
	pkg := pkgs[0].Types
	scope := pkg.Scope()
	methods := make(map[string]bool)
	for _, name := range scope.Names() {
		typeName, ok := scope.Lookup(name).(*types.TypeName)
		if !ok || !typeName.Exported() {
			continue
		}
		key, ok := types.Unalias(typeName.Type()).(*types.Named)
		if !ok || key.Obj().Pkg() != pkg {
			continue
		}
		// Named methods exclude compiler-generated forwarding methods for promoted core methods.
		for method := range key.Methods() {
			// Hook.Apply and Hook.ApplyWithMatcher register test-only failpoints for test setup.
			if key.Obj().Name() == "Hook" && (method.Name() == "Apply" || method.Name() == "ApplyWithMatcher") {
				continue
			}
			for param := range method.Signature().Params().Variables() {
				if isRegistryPointer(param.Type()) {
					methods[method.Name()] = true
				}
			}
		}
	}
	s.Equal(testOnlyMethods, methods)

	functions := make(map[string]bool)
	for _, name := range scope.Names() {
		fn, ok := scope.Lookup(name).(*types.Func)
		// WithRegistry attaches a registry to the context for a later execution.
		// The legacy Get is checked through the server's testhooks package. Set is for test setup.
		if !ok || !fn.Exported() || name == "WithRegistry" || name == "Get" || name == "Set" {
			continue
		}
		for param := range fn.Signature().Params().Variables() {
			if isRegistryPointer(param.Type()) {
				functions[name] = true
			}
		}
	}
	s.Equal(testOnlyFuncs, functions)
}
