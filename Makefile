.DEFAULT_GOAL := help
.PHONY: help fmt lint test

help: ## Show the targets
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "%-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## Format the code
	golangci-lint fmt

lint: ## Check formatting, errors, switches and package rules
	@golangci-lint run || { cat .golangci-help.txt; exit 1; }
	go test ./internal/arch

test: ## Run all tests with the race detector
	go test -race ./...
