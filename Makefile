BINARY_NAME=ha-mqtt
VERSION=$(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: help build test test-coverage clean fmt lint lint-fix install-tools check-all deps version

.DEFAULT_GOAL := help

build: ## Compile all packages
	go build ./...

test: ## Run tests with the race detector
	go test -race -v ./...

test-coverage: ## Run tests with coverage
	go test -v -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

clean: ## Clean build artifacts
	rm -f coverage.out coverage.html

fmt: ## Format code
	golangci-lint fmt

lint: ## Lint code with strict rules
	golangci-lint run

lint-fix: ## Lint code and auto-fix issues
	golangci-lint run --fix

install-tools: ## Install development tools pinned by .config/mise.toml
	mise install

check-all: fmt lint test ## Run all quality checks

deps: ## Update dependencies
	go mod tidy
	go mod download

version: ## Show version
	@echo $(VERSION)

help: ## Show help
	@echo ''
	@echo 'Usage:'
	@echo '  make <target>'
	@echo ''
	@echo 'Targets:'
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / { printf "  %-15s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)
