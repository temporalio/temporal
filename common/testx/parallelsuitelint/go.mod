module go.temporal.io/testx/parallelsuitelint

go 1.27.4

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

// Tests use the local testx; consumers of this module ignore this replace.
replace go.temporal.io/testx => ../
