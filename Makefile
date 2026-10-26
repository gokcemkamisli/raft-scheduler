.DEFAULT_GOAL := help
.PHONY: help fmt lint proto test sim model demo

help: ## Show the targets
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "%-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## Format the code
	golangci-lint fmt

lint: ## Check formatting, errors, switches and package rules
	@golangci-lint run || { cat .golangci-help.txt; exit 1; }
	go test ./internal/arch

proto: ## Generate the gRPC code
	buf format -w && buf lint && buf generate

test: ## Run all tests with the race detector
	go test -race ./...

sim: ## Simulate 4000 clusters and check that every situation occurs often enough
	go run ./cmd/sim -runs 4000 -least 20

demo: ## Run a cluster on local Kubernetes and break it; needs docker, kind and kubectl
	go run ./cmd/demo

JAVA ?= /opt/homebrew/opt/openjdk/bin/java
TLC = cd model && $(JAVA) -XX:+UseParallelGC -cp ../tools/tla2tools.jar tlc2.TLC -workers auto -metadir $$(mktemp -d)

model: ## Check the lease model, and that two properties fail as they should; then the simulator against it
	@$(TLC) Lease.tla | grep -E 'No error has been found|violated|Error:|distinct states found, 0'
	@$(TLC) -config NoFencing.cfg Lease.tla | grep 'CompletionHoldsTheLease is violated'
	@$(TLC) -config WriteWithoutLease.cfg Lease.tla | grep 'OnlyTheHolderWrites is violated'
	@go run ./cmd/sim -runs 210 -behavior model/TraceData.tla
	@$(TLC) Trace.tla | grep -E 'No error has been found|Deadlock|distinct states found, 0'
	@# The model must notice a single wrong decision.
	@awk '!done && sub(/accepted .-> FALSE/, "accepted |-> TRUE") { done = 1 } { print }' model/TraceData.tla > model/TraceData.tmp
	@mv model/TraceData.tmp model/TraceData.tla
	@$(TLC) Trace.tla | grep 'Deadlock reached'
