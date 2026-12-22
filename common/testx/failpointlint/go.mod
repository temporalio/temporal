module go.temporal.io/testx/failpointlint

go 1.27.4

// Only for the tests of this module: one of them compares the analyzer's list of guarded methods with the
// facade in the testx next to it. A consumer of this module ignores a replace of a dependency, so it needs no
// version of testx that has the facade to be built, and this line must not be relied on to resolve testx.
replace go.temporal.io/testx => ..

require (
	github.com/golangci/plugin-module-register v0.1.2
	go.temporal.io/testx v0.0.0-20261126155456-9824fe457ba1
	golang.org/x/tools v0.52.0
)

require (
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	github.com/stretchr/testify v1.11.1 // indirect
	golang.org/x/mod v0.42.0 // indirect
	golang.org/x/sync v0.24.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)
