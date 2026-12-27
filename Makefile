.DEFAULT_GOAL := help
.PHONY: help fmt lint proto test bench sim demo

help: ## Show the targets
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "%-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## Format the code
	golangci-lint fmt

lint: ## Check formatting, errors, switches and package rules
	@golangci-lint run || { cat .golangci-help.txt; exit 1; }
	go test ./internal/arch

proto: ## Generate the gRPC code; needs buf
	GOBIN=$(CURDIR)/tools/bin go install google.golang.org/protobuf/cmd/protoc-gen-go
	GOBIN=$(CURDIR)/tools/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	buf format -w && buf lint && buf generate

test: ## Run all tests with the race detector
	go test -race ./...

bench: ## Measure latency under load and failover; takes 2 minutes on an idle machine
	go test ./cmd/schedd -run '^$$' -bench . -benchtime 1x

sim: ## Simulate 4000 clusters and check that every situation occurs often enough
	go run ./cmd/sim -runs 4000 -least 20

demo: ## Run a cluster on local Kubernetes and break it; needs docker, kind and kubectl
	go run ./cmd/demo
