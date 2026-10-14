.DEFAULT_GOAL := help
.PHONY: help fmt lint test sim

help: ## Show the targets
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "%-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## Format the code
	golangci-lint fmt

lint: ## Check formatting, errors, switches and package rules
	@golangci-lint run || { cat .golangci-help.txt; exit 1; }
	go test ./internal/arch

test: ## Run all tests with the race detector
	go test -race ./...

sim: ## Simulate 4000 clusters and check that every situation occurs often enough
	go run ./cmd/sim -runs 4000 -least 20
