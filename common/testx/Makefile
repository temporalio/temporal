testx_repo_root := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/../..)

GOLANGCI_LINT_CONFIG ?= $(testx_repo_root)/.github/.golangci.yml
GOLANGCI_LINT_BASE_REV ?= main
USE_ONELINT ?= true
ONELINT ?= mise exec go go:github.com/golangci/golangci-lint/v2/cmd/golangci-lint go:github.com/temporalio/onelint -- onelint

.PHONY: test lint fmt tidy

test:
	go test -race -shuffle on -tags test_dep ./...
	go test -race -shuffle on ./...

testx-lint = GOFLAGS="$(strip $(GOFLAGS) -mod=readonly)" $(ONELINT) check --timeout 10m --base "$(GOLANGCI_LINT_BASE_REV)" --target untagged

lint:
ifeq ($(USE_ONELINT),true)
	$(testx-lint) --changed --only go-format
	$(testx-lint) --only golangci-lint
else
	$(GOLANGCI_LINT) run --timeout 10m --new-from-rev=$(GOLANGCI_LINT_BASE_REV) --config=$(GOLANGCI_LINT_CONFIG) ./...
endif
	go vet ./...
	go fix -diff ./...

fmt:
	go fix ./...
ifeq ($(USE_ONELINT),true)
	$(ONELINT) fmt --timeout 10m --only go-format
else
	$(GOLANGCI_LINT) fmt --config=$(GOLANGCI_LINT_CONFIG) ./...
endif

tidy:
	go mod tidy

ifneq ($(USE_ONELINT),true)
ifndef GOLANGCI_LINT
GOLANGCI_LINT := $(testx_repo_root)/.bin/golangci-lint
GOLANGCI_LINT_VERSION ?= v2.14.0

.PHONY: testx-golangci-lint
lint fmt: testx-golangci-lint
testx-golangci-lint:
	@$(MAKE) --no-print-directory -C "$(testx_repo_root)" "$(GOLANGCI_LINT)" \
		'GOLANGCI_LINT_BOOTSTRAP=go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)'
endif
endif
