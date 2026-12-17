.PHONY: all build build-mock build-docker build-placement-preflight build-placement-repair install clean deps test test-volume test-integration build-e2e test-e2e test-coverage test-coverage-all lint run run-mock run-mock-delay run-docker fmt generate verify help

# Binary names
BINARY_NAME=providerd
MOCK_BINARY_NAME=mock-backend
DOCKER_BINARY_NAME=docker-backend
PLACEMENT_PREFLIGHT_BINARY_NAME=placement-preflight
PLACEMENT_REPAIR_BINARY_NAME=placement-repair

# Build directory
BUILD_DIR=./build

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOTEST=$(GOCMD) test
GOMOD=$(GOCMD) mod
GOVET=$(GOCMD) vet

# Version
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")

# Timeout for the full `-run Integration` docker suite. Overridable so CI can
# grant the grown suite (volume + the slower retain/restore tests) extra headroom
# without changing the local default. e.g. `make test-integration INTEGRATION_TIMEOUT=30m`.
INTEGRATION_TIMEOUT ?= 15m

# Pinned golangci-lint version. Single source of truth: .github/workflows/{ci,release}.yml
# read the same file, so local `make lint` and CI can never drift. Bumping the
# linter is a one-line edit to .golangci-lint-version.
GOLANGCI_LINT_VERSION := $(shell cat .golangci-lint-version 2>/dev/null)

# Build flags
LDFLAGS=-ldflags "-s -w -X main.version=$(VERSION)"

# Default target
all: build build-mock build-docker build-placement-preflight build-placement-repair

# Build providerd
build:
	@echo "Building $(BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(BINARY_NAME) ./cmd/providerd

# Build mock-backend
build-mock:
	@echo "Building $(MOCK_BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(MOCK_BINARY_NAME) ./cmd/mock-backend

# Build docker-backend
build-docker:
	@echo "Building $(DOCKER_BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(DOCKER_BINARY_NAME) ./cmd/docker-backend

# Build the offline placement inspector, preparer, and fresh initializer
build-placement-preflight:
	@echo "Building $(PLACEMENT_PREFLIGHT_BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(PLACEMENT_PREFLIGHT_BINARY_NAME) ./cmd/placement-preflight

# Build the offline exact-attempt placement repair tool
build-placement-repair:
	@echo "Building $(PLACEMENT_REPAIR_BINARY_NAME)..."
	@mkdir -p $(BUILD_DIR)
	$(GOBUILD) $(LDFLAGS) -o $(BUILD_DIR)/$(PLACEMENT_REPAIR_BINARY_NAME) ./cmd/placement-repair

# Install the binaries to GOPATH/bin
install:
	@echo "Installing $(BINARY_NAME)..."
	$(GOCMD) install $(LDFLAGS) ./cmd/providerd
	@echo "Installing $(MOCK_BINARY_NAME)..."
	$(GOCMD) install $(LDFLAGS) ./cmd/mock-backend
	@echo "Installing $(DOCKER_BINARY_NAME)..."
	$(GOCMD) install $(LDFLAGS) ./cmd/docker-backend
	@echo "Installing $(PLACEMENT_PREFLIGHT_BINARY_NAME)..."
	$(GOCMD) install $(LDFLAGS) ./cmd/placement-preflight
	@echo "Installing $(PLACEMENT_REPAIR_BINARY_NAME)..."
	$(GOCMD) install $(LDFLAGS) ./cmd/placement-repair

# Clean build artifacts
clean:
	@echo "Cleaning..."
	@rm -rf $(BUILD_DIR)
	@$(GOCMD) clean

# Download dependencies
deps:
	@echo "Downloading dependencies..."
	$(GOMOD) download
	$(GOMOD) tidy

# Run tests
test:
	@echo "Running tests..."
	$(GOTEST) -v ./...

# Sample formal models and require historical counterexamples to reproduce.
# Install the pinned tool first: npm ci --prefix models/quint --ignore-scripts
.PHONY: test-models
test-models:
	models/quint/node_modules/.bin/quint test --backend=typescript --main=migrationExportInspectionTests models/quint/migration_export_inspection_test.qnt
	python3 models/quint/run.py

# Check the cases marked exhaustive in every reachable state (needs Java)
.PHONY: test-models-exhaustive
test-models-exhaustive:
	python3 -m unittest discover -s models/quint -p '*_test.py'
	python3 models/quint/verify.py

# Veil needs a newer CLI than the simulation and TLC runners. See models/quint/README.md.
LEAN_DIR := $(CURDIR)/models/quint/results/lean-cli
QUINT_LEAN_DIR := $(CURDIR)/models/quint/lean-cli
QUINT_LEAN ?= $(QUINT_LEAN_DIR)/node_modules/.bin/quint
QUINT_LEAN_VERSION := 0.35.0
.PHONY: setup-models-lean test-models-lean
setup-models-lean test-models-lean: export QUINT_HOME ?= $(LEAN_DIR)/quint-home
setup-models-lean test-models-lean: export ELAN_HOME ?= $(LEAN_DIR)/elan-home
setup-models-lean:
	npm ci --prefix "$(QUINT_LEAN_DIR)" --ignore-scripts --no-audit --no-fund
	"$(QUINT_LEAN)" veil install

test-models-lean:
	@test "$$("$(QUINT_LEAN)" --version)" = "$(QUINT_LEAN_VERSION)" || { echo "Run make setup-models-lean first" >&2; exit 1; }
	cd models/quint && "$(QUINT_LEAN)" verify cross_node_restore.qnt --backend=veil --main=crossNodeRestore --invariant=protocolSafety --proofs=cross_node_restore.lean
	cd models/quint && "$(QUINT_LEAN)" verify migration_fit.qnt --backend=veil --main=migrationFit --invariant=allFit --proofs=migration_fit.lean
	cd models/quint && "$(QUINT_LEAN)" verify migration_generation.qnt --backend=veil --main=migrationGeneration --invariant=latest --proofs=migration_generation.lean
	cd models/quint && "$(QUINT_LEAN)" verify migration_pool.qnt --backend=veil --main=migrationPool --invariant=safe --proofs=migration_pool.lean

# Run volume unit tests (no special requirements)
test-volume:
	@echo "Running volume unit tests..."
	$(GOTEST) -v ./internal/backend/docker/ -run "TestDoProvision_Stateful|TestDoProvision_Volume|TestDoProvision_Cleanup|TestProvision_ReProvisionKeeps|TestDeprovision_Destroys|TestDeprovision_Volume|TestCleanupOrphaned"

# Run Docker integration tests, plus fstree's mount boundary tests, so CI's
# SKIP guard covers both. Requires root, Docker, xfsprogs,
# rsync and capsh, plus FRED_TEST_IMAGE_STORE (see CONTRIBUTING.md).
# Usage: sudo -E env "PATH=$PATH" make test-integration INTEGRATION_TIMEOUT=30m
# INTEGRATION_COVERPROFILE, when set, names a statement coverage profile of
# every internal and cmd package, written when the run ends.
INTEGRATION_COVERPROFILE ?=
comma := ,
test-integration:
	@echo "Running Docker integration tests..."
	$(GOTEST) -tags integration -v ./internal/backend/docker/ ./internal/fstree/ ./internal/backend/shared/internal/worker/ ./internal/backend/shared/internal/stream/ ./internal/backend/shared/ -run Integration -timeout $(INTEGRATION_TIMEOUT) $(if $(INTEGRATION_COVERPROFILE),-coverpkg=./internal/...$(comma)./cmd/... -coverprofile=$(INTEGRATION_COVERPROFILE))

# Black-box suite (test/e2e): the real binaries run as separate processes.
E2E_DIR=$(BUILD_DIR)/e2e
E2E_TIMEOUT ?= 45m

# Build the binaries under test and the e2e test binaries as the invoking user,
# so the privileged run never writes root-owned files into the Go caches. The
# binaries carry coverage instrumentation; the harness gives each process a
# GOCOVERDIR, under FRED_E2E_COVER_DIR when the caller sets it and in a
# throwaway directory otherwise.
build-e2e:
	@echo "Building e2e binaries..."
	@mkdir -p $(E2E_DIR)/bin $(E2E_DIR)/tests $(E2E_DIR)/logs
	$(GOBUILD) -cover -o $(E2E_DIR)/bin/$(DOCKER_BINARY_NAME) ./cmd/docker-backend
	$(GOBUILD) -cover -o $(E2E_DIR)/bin/$(BINARY_NAME) ./cmd/providerd
	$(GOBUILD) -cover -o $(E2E_DIR)/bin/$(PLACEMENT_PREFLIGHT_BINARY_NAME) ./cmd/placement-preflight
	$(GOBUILD) -o $(E2E_DIR)/bin/lease-token ./cmd/lease-token
	$(GOTEST) -tags integration -c -o $(E2E_DIR)/tests/ ./test/e2e/...

# Run the black-box suite (requires sudo, Docker, xfsprogs and capsh).
# Usage: make test-e2e   (as yourself: only the test binaries run under sudo)
# The providerd tier also needs MANIFESTD, the path of the manifestd release
# pinned in .manifestd-version; without it that tier skips. Its two-backend
# tests need a second Docker daemon (scripts/e2e-second-dockerd.sh), named
# with the system one in FRED_E2E_DOCKER_SOCKETS; without it they skip.
# One run at a time per Docker daemon: the suite removes a killed run's leftovers.
# Every test binary runs, so a failure in one tier does not hide the other's.
test-e2e: build-e2e
	@failed=0; for bin in $(E2E_DIR)/tests/*.test; do \
		echo "Running $$bin..."; \
		sudo env "PATH=$$PATH" \
			"FRED_E2E_BACKEND_BIN_DIR=$(abspath $(E2E_DIR)/bin)" \
			"FRED_E2E_PROVIDER_BIN_DIR=$(abspath $(E2E_DIR)/bin)" \
			"MANIFESTD=$$MANIFESTD" \
			"FRED_E2E_DOCKER_SOCKETS=$$FRED_E2E_DOCKER_SOCKETS" \
			"FRED_E2E_LOG_DIR=$(abspath $(E2E_DIR)/logs)" \
			"FRED_E2E_COVER_DIR=$$FRED_E2E_COVER_DIR" \
			"FRED_TEST_IMAGE_DATA_PATH=$$FRED_TEST_IMAGE_DATA_PATH" \
			"$$bin" -test.v -test.timeout $(E2E_TIMEOUT) || failed=1; \
	done; exit $$failed

# Run tests with coverage (integration tests skip volume tests without root)
test-coverage:
	@echo "Running tests with coverage..."
	$(GOTEST) -tags integration -v -coverprofile=coverage.out -timeout 5m ./...
	$(GOCMD) tool cover -html=coverage.out -o coverage.html

# Run all tests with coverage including volume integration tests
# Usage: sudo -E env "PATH=$PATH" make test-coverage-all
test-coverage-all:
	@echo "Running all tests with coverage (requires root + Docker + xfsprogs)..."
	$(GOTEST) -tags integration -v -coverprofile=coverage.out -timeout 10m ./...
	$(GOCMD) tool cover -html=coverage.out -o coverage.html

# Run linter
lint:
	@echo "Running linter..."
	$(GOVET) ./...
	@if [ -z "$(GOLANGCI_LINT_VERSION)" ]; then \
		echo "ERROR: could not read a version from .golangci-lint-version (missing or empty)."; \
		echo "  That file is the single source of truth for the linter version, shared with CI."; \
		echo "  Without it there is nothing to check against, so linting would be unpinned."; \
		echo "  Restore it: git checkout -- .golangci-lint-version"; \
		exit 1; \
	fi
	@have=$$(golangci-lint version 2>/dev/null | sed -n 's/^golangci-lint has version v\{0,1\}\([^ ]*\) .*/\1/p'); \
	want=$$(echo "$(GOLANGCI_LINT_VERSION)" | sed 's/^v//'); \
	if [ "$$have" != "$$want" ]; then \
		if [ -z "$$have" ]; then \
			echo "ERROR: golangci-lint is not on PATH."; \
		else \
			echo "ERROR: golangci-lint $$have is on PATH, but this repo pins $$want."; \
		fi; \
		echo "  CI lints every PR with $(GOLANGCI_LINT_VERSION), so a local run that skips or"; \
		echo "  version-drifts proves nothing. A v1 binary is the worst case: it ignores"; \
		echo "  .golangci.yml's v2 keys and quietly runs a DIFFERENT linter set."; \
		echo "  Install the pinned version:"; \
		echo "    curl -sSfL https://golangci-lint.run/install.sh | sh -s -- -b \$$(go env GOPATH)/bin $(GOLANGCI_LINT_VERSION)"; \
		echo "  and put \$$(go env GOPATH)/bin on your PATH. To bump it, edit .golangci-lint-version."; \
		exit 1; \
	fi
	golangci-lint run ./...

# Run the daemon with example config
run: build
	@echo "Running $(BINARY_NAME)..."
	@exec $(BUILD_DIR)/$(BINARY_NAME) --config config.example.yaml

# Run the mock backend. It exits unless the environment provides
# MOCK_BACKEND_STORAGE_ID (a stable canonical UUIDv4) and
# MOCK_BACKEND_CALLBACK_SECRET (at least 32 bytes); export both first.
run-mock: build-mock
	@echo "Running $(MOCK_BINARY_NAME)..."
	@exec $(BUILD_DIR)/$(MOCK_BINARY_NAME)

# Run mock backend with delay (for testing async provisioning); needs the same
# environment as run-mock
run-mock-delay: build-mock
	@echo "Running $(MOCK_BINARY_NAME) with 2s delay..."
	@MOCK_BACKEND_DELAY=2s exec $(BUILD_DIR)/$(MOCK_BINARY_NAME)

# Run the docker backend
# Override config with: DOCKER_BACKEND_CONFIG=path/to/config.yaml make run-docker
DOCKER_BACKEND_CONFIG ?= docker-backend.yaml
run-docker: build-docker
	@echo "Running $(DOCKER_BINARY_NAME) with config $(DOCKER_BACKEND_CONFIG)..."
	@exec $(BUILD_DIR)/$(DOCKER_BINARY_NAME) --config $(DOCKER_BACKEND_CONFIG)

# Format code
fmt:
	@echo "Formatting code..."
	$(GOCMD) fmt ./...

# Generate mocks (if using mockgen)
generate:
	@echo "Generating mocks..."
	$(GOCMD) generate ./...

# Verify dependencies
verify:
	@echo "Verifying dependencies..."
	$(GOMOD) verify

# Help
help:
	@echo "Available targets:"
	@echo "  build            - Build providerd"
	@echo "  build-mock       - Build mock-backend for testing"
	@echo "  build-docker     - Build docker-backend"
	@echo "  build-placement-preflight - Build the fresh placement initializer"
	@echo "  build-placement-repair    - Build the offline placement inspector and exact repair tool"
	@echo "  install          - Install binaries to GOPATH/bin"
	@echo "  clean            - Clean build artifacts"
	@echo "  deps             - Download and tidy dependencies"
	@echo "  test                    - Run tests"
	@echo "  test-models             - Run the pinned Quint simulation suite"
	@echo "  test-models-exhaustive  - Check the exhaustive Quint cases in every reachable state (Java)"
	@echo "  setup-models-lean       - Install Quint $(QUINT_LEAN_VERSION) and build the Veil backend separately"
	@echo "  test-models-lean        - Check the migration proofs with Quint and Lean"
	@echo "  test-volume             - Run volume unit tests"
	@echo "  test-integration               - Run Docker integration tests (sudo, Docker, xfsprogs)"
	@echo "  test-e2e                - Run the black-box suite in test/e2e (sudo, Docker, xfsprogs, capsh)"
	@echo "  test-coverage           - Run tests with coverage report"
	@echo "  test-coverage-all       - Full coverage including volume tests (sudo)"
	@echo "  lint             - Run linter"
	@echo "  run              - Build and run providerd with example config"
	@echo "  run-mock         - Build and run mock-backend (export MOCK_BACKEND_STORAGE_ID and MOCK_BACKEND_CALLBACK_SECRET)"
	@echo "  run-mock-delay   - Run mock-backend with 2s provisioning delay (same variables as run-mock)"
	@echo "  run-docker       - Build and run docker-backend (DOCKER_BACKEND_CONFIG=path to override)"
	@echo "  fmt              - Format code"
	@echo "  generate         - Generate mocks"
	@echo "  verify           - Verify dependencies"
