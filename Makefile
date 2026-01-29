.PHONY: build build-all test lint clean proto docker-build docker-run k8s-apply k8s-delete run help

# Build variables
BINARY_NAME := cache-node
CLI_NAME := cache-cli
BUILD_DIR := bin
GO := go
GOFLAGS := -v
LDFLAGS := -s -w

# Docker variables
DOCKER_IMAGE := cache
DOCKER_TAG := latest

# Default target
.DEFAULT_GOAL := help

## help: Show this help message
help:
	@echo "Distributed Cache - Build Commands"
	@echo ""
	@echo "Usage: make [target]"
	@echo ""
	@sed -n 's/^##//p' $(MAKEFILE_LIST) | column -t -s ':' | sed -e 's/^/ /'

## build: Build the cache node binary
build:
	@mkdir -p $(BUILD_DIR)
	$(GO) build $(GOFLAGS) -ldflags "$(LDFLAGS)" -o $(BUILD_DIR)/$(BINARY_NAME) ./cmd/node

## build-all: Build all binaries (node and cli)
build-all: build
	$(GO) build $(GOFLAGS) -ldflags "$(LDFLAGS)" -o $(BUILD_DIR)/$(CLI_NAME) ./cmd/cli

## test: Run all tests
test:
	$(GO) test -race -cover ./...

## test-verbose: Run all tests with verbose output
test-verbose:
	$(GO) test -race -cover -v ./...

## test-coverage: Run tests and generate coverage report
test-coverage:
	$(GO) test -race -coverprofile=coverage.out ./...
	$(GO) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report generated: coverage.html"

## lint: Run linters
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not installed. Run: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest"; \
		exit 1; \
	fi

## fmt: Format code
fmt:
	$(GO) fmt ./...
	@if command -v goimports >/dev/null 2>&1; then \
		goimports -w .; \
	fi

## vet: Run go vet
vet:
	$(GO) vet ./...

## proto: Generate protobuf code
proto:
	@if command -v protoc >/dev/null 2>&1; then \
		protoc --go_out=. --go_opt=paths=source_relative \
			--go-grpc_out=. --go-grpc_opt=paths=source_relative \
			proto/cache/v1/*.proto; \
	else \
		echo "protoc not installed. Please install Protocol Buffers compiler."; \
		exit 1; \
	fi

## clean: Remove build artifacts
clean:
	rm -rf $(BUILD_DIR)
	rm -f coverage.out coverage.html

## run: Run the cache node
run: build
	./$(BUILD_DIR)/$(BINARY_NAME)

## run-dev: Run with development settings
run-dev: build
	LOG_LEVEL=debug LOG_FORMAT=text ./$(BUILD_DIR)/$(BINARY_NAME)

## docker-build: Build Docker image
docker-build:
	docker build -t $(DOCKER_IMAGE):$(DOCKER_TAG) -f deploy/docker/Dockerfile .

## docker-run: Run Docker container (single node)
docker-run:
	docker run -p 8080:8080 -p 9000:9000 -p 9090:9090 \
		-e LOG_LEVEL=debug \
		$(DOCKER_IMAGE):$(DOCKER_TAG)

## k8s-apply: Apply Kubernetes manifests
k8s-apply:
	kubectl apply -f deploy/kubernetes/configmap.yaml
	kubectl apply -f deploy/kubernetes/headless-service.yaml
	kubectl apply -f deploy/kubernetes/service.yaml
	kubectl apply -f deploy/kubernetes/statefulset.yaml

## k8s-delete: Delete Kubernetes resources
k8s-delete:
	kubectl delete -f deploy/kubernetes/statefulset.yaml
	kubectl delete -f deploy/kubernetes/service.yaml
	kubectl delete -f deploy/kubernetes/headless-service.yaml
	kubectl delete -f deploy/kubernetes/configmap.yaml

## deps: Download dependencies
deps:
	$(GO) mod download
	$(GO) mod tidy

## deps-update: Update dependencies
deps-update:
	$(GO) get -u ./...
	$(GO) mod tidy

## bench: Run benchmarks
bench:
	$(GO) test -bench=. -benchmem ./...

## integration-test: Run integration tests
integration-test:
	$(GO) test -tags=integration -race -v ./test/integration/...

## chaos-test: Run chaos tests
chaos-test:
	$(GO) test -tags=chaos -race -v ./test/chaos/...
