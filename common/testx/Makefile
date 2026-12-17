testx_repo_root := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/../..)

GOLANGCI_LINT_CONFIG ?= $(testx_repo_root)/.github/.golangci.yml
GOLANGCI_LINT_BASE_REV ?= main

.PHONY: test lint fmt tidy proto proto-lint

test:
	go test -race -shuffle on -tags test_dep ./...
	go test -race -shuffle on ./...

lint:
	$(GOLANGCI_LINT) run --timeout 10m --new-from-rev=$(GOLANGCI_LINT_BASE_REV) --config=$(GOLANGCI_LINT_CONFIG) ./...
	go vet ./...
	go fix -diff ./...

fmt:
	go fix ./...
	$(GOLANGCI_LINT) fmt --config=$(GOLANGCI_LINT_CONFIG) ./...

tidy:
	go mod tidy

# Resolve the pinned tool $(2) from mise.toml in the repository root and return the binary $(1).
mise-tool = $(or \
	$(shell cd "$(testx_repo_root)" && mise config get --file mise.toml 'tools."$(2)"' >/dev/null && \
		mise exec go $(2) -c 'command -v $(1)'), \
	$(error Cannot resolve $(1); check mise.toml and run mise install))

BUF = $(call mise-tool,buf,go:github.com/bufbuild/buf/cmd/buf)

# The bin directory of the pinned mise tool $(1). A plugin that the PATH finds elsewhere would change the
# generated code, so proto puts these directories first.
mise-bin = $(or $(shell cd "$(testx_repo_root)" && mise where $(1) 2>/dev/null), $(error Cannot find $(1); run mise install))/bin
PROTOC_GEN_GO_BIN = $(call mise-bin,go:google.golang.org/protobuf/cmd/protoc-gen-go)
PROTOC_GEN_GO_GRPC_BIN = $(call mise-bin,go:google.golang.org/grpc/cmd/protoc-gen-go-grpc)

# proto regenerates the Go code of the protos in proto/ with buf. The code lands next to the package that
# uses it, as buf.gen.yaml says.
proto:
	PATH="$(PROTOC_GEN_GO_BIN):$(PROTOC_GEN_GO_GRPC_BIN):$$PATH" $(BUF) generate proto

# proto-lint checks the protos with buf. It is not part of lint, which needs no mise.
proto-lint:
	$(BUF) lint proto
	$(BUF) format -d --exit-code proto

ifndef GOLANGCI_LINT
GOLANGCI_LINT := $(testx_repo_root)/.bin/golangci-lint
GOLANGCI_LINT_VERSION ?= v2.14.0

.PHONY: testx-golangci-lint
lint fmt: testx-golangci-lint
testx-golangci-lint:
	@$(MAKE) --no-print-directory -C "$(testx_repo_root)" "$(GOLANGCI_LINT)" \
		'GOLANGCI_LINT_BOOTSTRAP=go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)'
endif
