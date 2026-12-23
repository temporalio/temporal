testx_repo_root := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/../..)

GOLANGCI_LINT_BASE_REV ?= main
ONELINT ?= mise exec go go:github.com/golangci/golangci-lint/v2/cmd/golangci-lint go:github.com/temporalio/onelint -- onelint

.PHONY: test lint fmt tidy

test:
	go test -race -shuffle on -tags test_dep ./...
	go test -race -shuffle on ./...

testx-lint = GOFLAGS="$(strip $(GOFLAGS) -mod=readonly)" $(ONELINT) check --timeout 10m --base "$(GOLANGCI_LINT_BASE_REV)" --target untagged

lint:
	$(testx-lint) --changed --only go-format
	$(testx-lint) --only golangci-lint
	go vet ./...
	go fix -diff ./...

fmt:
	go fix ./...
	$(ONELINT) fmt --timeout 10m --only go-format

tidy:
	go mod tidy
