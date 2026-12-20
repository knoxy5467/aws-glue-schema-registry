# GSR Go client Makefile.
#
# Targets in priority order:
#   make test               unit + component tests (<30s, no Docker / AWS)
#   make test-integ         integration scenarios against testcontainers + fake Glue
#   make test-integ-dockerized   the same suite run inside a CI parity container
#   make test-integ-real    the same suite against real AWS Glue (bills AWS)
#
# How the integration targets work:
#   - test-integ drives the suite via the //go:build integration tag
#     + AWS_INTEGRATION=1 env var. Docker startup is owned by
#     testcontainers-go inside the test process; docker-compose stays
#     as a fallback for environments that can't reach /var/run/docker.sock
#     from the test process.
#   - test-integ-dockerized mounts ~/.aws read-only into the container
#     without baking secrets into the image. GSR_GLUE is unset there, so the
#     suite runs against the in-process fake Glue and the credentials are not
#     used. Only test-integ-real sets GSR_GLUE=real and reaches real Glue.
#   - 15-minute timeout cap on test-integ so a stuck Kafka container
#     fails fast.

BUILD_DIR := build
COVERAGE_DIR := $(BUILD_DIR)/coverage
PKG_DIR := $(BUILD_DIR)/pkg

PROTO_SRC_DIR := ../shared/test/protos
PROTO_OUT_DIR := integration-tests/testpb
GO_MODULE_PATH := github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang
GO_MODULE_PREFIX := github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/testpb
PACKAGE_PREFIX_TO_TRIM := com.amazonaws.services.schemaregistry.tests.protobuf

# 15-minute cap on the integration run — enough for testcontainers
# Kafka startup + the full scenario matrix + Glue round-trip; short enough
# that a stuck container surfaces fast.
INTEG_TIMEOUT := 15m

GO ?= go

# Fail a recipe when any stage of a pipeline fails, so `go test | tee` does
# not report success for a failing test run.
SHELL := /bin/bash
.SHELLFLAGS := -o pipefail -c

# Oldest Go toolchain that carries the standard library security fixes.
# scripts/check-go-toolchain.sh reads this value.
MIN_GO_VERSION := 1.27.5

.PHONY: all
all: build

.PHONY: setup-dirs
setup-dirs:
	@mkdir -p $(BUILD_DIR)
	@mkdir -p $(COVERAGE_DIR)
	@mkdir -p $(PKG_DIR)

.PHONY: build
build: setup-dirs
	@echo "Building Go module..."
	$(GO) build -o $(PKG_DIR)/ ./...
	$(GO) mod download
	@echo "Build complete."

# Unit + Component tests: fast inner loop, never touch Docker or AWS.
# Stays under 30s on a warm cache. `make test COVERAGE=true` writes a coverage
# report under $(COVERAGE_DIR); `make test-integ COVERAGE=true` does the same
# for the integration suite.
.PHONY: test
test: setup-dirs
ifdef COVERAGE
	@echo "Running unit and component tests with coverage..."
	$(GO) test -count=1 -coverprofile=$(COVERAGE_DIR)/unit-coverage.out ./...
	$(GO) tool cover -html=$(COVERAGE_DIR)/unit-coverage.out -o $(COVERAGE_DIR)/unit-coverage.html
	@echo "Unit and component test coverage report: $(COVERAGE_DIR)/unit-coverage.html"
else
	@echo "Running unit and component tests..."
	$(GO) test -count=1 -short ./... 2>&1 | tee $(BUILD_DIR)/unit-test-output.txt
endif

# Integration tests.
#
# Sets AWS_INTEGRATION=1 unconditionally and leaves GSR_GLUE unset, so the
# suite runs against the in-process fake Glue. It does not bill AWS; use
# test-integ-real for that. Docker startup is owned by testcontainers-go from
# inside the test process (no `docker compose up` required); the legacy
# docker-compose.yml stays as a fallback for CI environments that
# pre-provision Kafka.
.PHONY: test-integ
test-integ: setup-dirs generate-protos
ifdef COVERAGE
	@echo "Running integration tests with coverage..."
	cd integration-tests && AWS_INTEGRATION=1 $(GO) test -tags integration -count=1 -timeout $(INTEG_TIMEOUT) \
	  -coverpkg=../pkg/gsrserde-go/... -coverprofile=../$(COVERAGE_DIR)/integration-tests-coverage.out ./...
	cd integration-tests && $(GO) tool cover -html=../$(COVERAGE_DIR)/integration-tests-coverage.out -o ../$(COVERAGE_DIR)/integration-tests-coverage.html
	@echo "Integration test coverage report: $(COVERAGE_DIR)/integration-tests-coverage.html"
else
	@echo "Running integration tests (AWS_INTEGRATION=1, timeout $(INTEG_TIMEOUT))..."
	cd integration-tests && AWS_INTEGRATION=1 $(GO) test -tags integration -count=1 -timeout $(INTEG_TIMEOUT) ./... 2>&1 | tee ../$(BUILD_DIR)/integration-test-output.txt
	@echo "Integration test report: $(BUILD_DIR)/integration-test-output.txt"
endif

# test-integ-real runs the integration suite against REAL AWS Glue
# (GSR_GLUE=real). The realglue package and the newGlueHandle selector
# provide the connection; this target is the user-facing entry point.
#
# Safety layers:
#   1. Hard fail if neither AWS_PROFILE nor AWS_ACCESS_KEY_ID is set
#      (no creds → realglue.New errors at construction, but failing
#      earlier here keeps the user from waiting on Kafka startup
#      before learning their creds aren't set).
#   2. 5s sleep + banner so an accidental invocation is interruptible.
#   3. 30-minute timeout cap so a stuck real-Glue call doesn't run
#      forever.
#
# Region defaults to AWS_REGION, falling back to us-east-2 inside
# realglue.New (the same default the Java sidecar uses).
REAL_INTEG_TIMEOUT := 30m
REAL_REGION := $(if $(AWS_REGION),$(AWS_REGION),us-east-2)

.PHONY: test-integ-real
test-integ-real: setup-dirs generate-protos
	@if [ -z "$$AWS_PROFILE" ] && [ -z "$$AWS_ACCESS_KEY_ID" ]; then \
		echo "ERROR: test-integ-real requires AWS credentials"; \
		echo "  set AWS_PROFILE=<your-beta-profile> OR"; \
		echo "  set AWS_ACCESS_KEY_ID + AWS_SECRET_ACCESS_KEY"; \
		echo "  see integration-tests/REAL-AWS-RUNBOOK.md for the full prereqs list"; \
		exit 1; \
	fi
	@echo ""
	@echo "============================================================"
	@echo "About to bill real AWS Glue in $(REAL_REGION)."
	@echo "Press Ctrl-C within 5s to abort."
	@echo "============================================================"
	@echo ""
	@sleep 5
	cd integration-tests && GSR_GLUE=real AWS_INTEGRATION=1 $(GO) test -tags integration -count=1 -timeout $(REAL_INTEG_TIMEOUT) ./... 2>&1 | tee ../$(BUILD_DIR)/integration-test-real-output.txt
	@echo ""
	@echo "Run complete. Verify no leaked SCHEMAS in default-registry:"
	@echo "  aws glue list-schemas --registry-id RegistryName=default-registry --region $(REAL_REGION) \\"
	@echo "    --query 'Schemas[?starts_with(SchemaName, \`gsr-go-it-\`)].SchemaName' --output text"
	@echo "  (should print nothing; see integration-tests/REAL-AWS-RUNBOOK.md for manual cleanup)"

# test-integ-confluent adds the `confluent` build tag so the
# confluent-kafka-go adapter (CGO + librdkafka) and its leg of the
# scenario matrix are exercised. Separated from test-integ because
# librdkafka isn't on every dev host; sarama and confluent are the two
# officially supported clients, so confluent coverage runs
# in the merge gate, not the default `make test-integ` developer flow.
.PHONY: test-integ-confluent
test-integ-confluent: setup-dirs generate-protos
	@echo "Running integration tests with confluent tag (AWS_INTEGRATION=1, timeout $(INTEG_TIMEOUT))..."
	cd integration-tests && AWS_INTEGRATION=1 $(GO) test -tags 'integration confluent' -count=1 -timeout $(INTEG_TIMEOUT) ./... 2>&1 | tee ../$(BUILD_DIR)/integration-test-confluent-output.txt
	@echo "Confluent integration test report: $(BUILD_DIR)/integration-test-confluent-output.txt"

# Release gate: toolchain floor, reachable-vulnerability scan, then unit tests.
# check-toolchain fails on a Go release older than MIN_GO_VERSION.
# vuln-gate scans the library module, the integration test module and the
# Kafka demo module.
.PHONY: check-toolchain
check-toolchain:
	MIN_GO_VERSION=$(MIN_GO_VERSION) scripts/check-go-toolchain.sh

.PHONY: vuln-gate
vuln-gate:
	scripts/govulncheck-gate.sh .
	GOVULN_TAGS=integration scripts/govulncheck-gate.sh integration-tests
	scripts/govulncheck-gate.sh ../GolangDemoGSRKafka

.PHONY: release-check
release-check: check-toolchain vuln-gate test

.PHONY: clean
clean:
	@echo "Cleaning build directory..."
	rm -rf $(BUILD_DIR)
	@echo "Clean complete."

# Generate protobuf files. Requires `protoc` + `protoc-gen-go` on PATH.
# If protoc isn't installed, `make test-integ` still works because the
# generated testpb/ is committed; this target is only needed when
# .proto files change.
.PHONY: generate-protos
generate-protos: setup-dirs
	@echo "Generating protobuf files..."
	@mkdir -p $(PROTO_OUT_DIR)
	@if ! command -v protoc >/dev/null 2>&1; then \
		echo "  -> protoc not on PATH; skipping (committed testpb/ is in use)"; \
		exit 0; \
	fi
	@for proto_file in $(PROTO_SRC_DIR)/*.proto; do \
		if [ -f "$$proto_file" ]; then \
			basename=$$(basename "$$proto_file"); \
			package_name=$$(awk '/^\s*package\s+[^;]+;/ { print $$2 }' "$$proto_file" | tr -d ';'); \
			has_go_package=$$(grep -q "option go_package" "$$proto_file" && echo "true" || echo "false"); \
			echo "Processing $$basename: package=$$package_name, has_go_package=$$has_go_package"; \
			if [ "$$has_go_package" = "false" ]; then \
				trimmed_package=$$(echo "$$package_name" | sed "s/^$(PACKAGE_PREFIX_TO_TRIM)\.//"); \
				package_path=$$(echo "$$trimmed_package" | sed 's/\./\//g'); \
				output_dir="$(PROTO_OUT_DIR)/$$package_path"; \
				import_path="$(GO_MODULE_PREFIX)/$$package_path"; \
				mkdir -p "$$output_dir"; \
				protoc --proto_path=$(PROTO_SRC_DIR) \
					--go_out="$$output_dir" \
					--go_opt=paths=source_relative \
					--go_opt=M$$basename="$$import_path" \
					"$$proto_file"; \
			else \
				protoc --proto_path=$(PROTO_SRC_DIR) \
					--go_out=$(PROTO_OUT_DIR) \
					--go_opt=paths=source_relative \
					"$$proto_file"; \
			fi; \
		fi; \
	done
	@echo "Generating integration test protobuf files..."
	@protoc --proto_path=integration-tests --go_out=integration-tests/testpb --go_opt=paths=source_relative integration-tests/test_message.proto
	@echo "Protobuf generation complete"

# Dockerized integration tests: run the same suite inside an Alpine
# Go container. GSR_GLUE is unset, so the suite uses the fake Glue. This is
# the CI-parity path that proves a fresh-image developer can run test-integ
# end-to-end.
#
# The host's ~/.aws is mounted read-only. AWS credentials should never be
# writable from inside a build container: accidental writes (e.g. an `aws
# configure` inside the container) would silently rotate the host's creds.
.PHONY: test-integ-dockerized
test-integ-dockerized: setup-dirs
ifdef COVERAGE
	@echo "Running dockerized integration tests with coverage..."
	cd integration-tests && COVERAGE=true AWS_INTEGRATION=1 docker compose -f docker-compose.dockerized.yml up --build --abort-on-container-exit
	cd integration-tests && docker compose -f docker-compose.dockerized.yml down
	@test -s $(COVERAGE_DIR)/dockerized-integration-coverage.html || { echo "ERROR: the dockerized run wrote no coverage report at $(COVERAGE_DIR)/dockerized-integration-coverage.html"; exit 1; }
	@echo "Alpine integration test coverage report: $(COVERAGE_DIR)/dockerized-integration-coverage.html"
else
	@echo "Running Alpine integration tests..."
	cd integration-tests && AWS_INTEGRATION=1 docker compose -f docker-compose.dockerized.yml up --build --abort-on-container-exit | tee ../$(BUILD_DIR)/dockerized-integ-docker-logs.txt
	cd integration-tests && docker compose -f docker-compose.dockerized.yml logs golang-tests > ../$(BUILD_DIR)/dockerized-test-logs.txt 2>&1 || true
	cd integration-tests && docker compose -f docker-compose.dockerized.yml down
	@echo "Alpine integration test logs: $(BUILD_DIR)/dockerized-integ-docker-logs.txt and $(BUILD_DIR)/dockerized-test-logs.txt"
endif

# Java <-> Go interop sidecar.
#
# java-sidecar-build packages the fat JAR via Maven and tags the Docker image
# locally so testcontainers-go can pick it up in container mode.
#
# JAVA_MVN resolution order:
#   1. value from the user's environment / make invocation (override wins)
#   2. `mvn` on PATH (covers system-wide installs)
#   3. ~/.local/opt/apache-maven-3.9.9/bin/mvn (matches README install hint)
# If none of those exist the target errors with a clear message.
JAVA_INTEROP_DIR     := integration-tests/java-interop
JAVA_INTEROP_JAR     := $(JAVA_INTEROP_DIR)/target/java-interop-sidecar.jar
JAVA_SIDECAR_IMAGE   := gsr-go-it-java-sidecar:latest
JAVA_MVN             ?= $(or $(shell command -v mvn 2>/dev/null),$(HOME)/.local/opt/apache-maven-3.9.9/bin/mvn)

.PHONY: java-sidecar-build
java-sidecar-build:
	@if [ ! -x "$(JAVA_MVN)" ] && ! command -v "$(JAVA_MVN)" >/dev/null 2>&1; then \
		echo "ERROR: Maven not found at $(JAVA_MVN)"; \
		echo "  Set JAVA_MVN=<path-to-mvn> or follow integration-tests/java-interop/README.md to install Maven 3.9+."; \
		exit 1; \
	fi
	@echo "Building Java interop sidecar JAR via $(JAVA_MVN)..."
	$(JAVA_MVN) -B -DskipTests -f $(JAVA_INTEROP_DIR)/pom.xml package
	@echo "Building Docker image $(JAVA_SIDECAR_IMAGE)..."
	docker build -t $(JAVA_SIDECAR_IMAGE) $(JAVA_INTEROP_DIR)
	@echo "Java sidecar JAR: $(JAVA_INTEROP_JAR)"
	@echo "Java sidecar image: $(JAVA_SIDECAR_IMAGE)"

# test-integ-interop runs only the interop_*_test.go cells in
# local mode. Requires a JDK on PATH; falls back to a skip if absent.
.PHONY: test-integ-interop
test-integ-interop:
	@echo "Running interop tests (GSR_INTEROP_MODE=local)..."
	cd integration-tests && GSR_INTEROP_MODE=local $(GO) test -tags integration -count=1 -timeout=10m -run=Interop ./... 2>&1 | tee ../$(BUILD_DIR)/integration-test-interop-local.txt

# test-integ-interop-container is the same suite in container mode.
# Requires the Docker image built by java-sidecar-build.
.PHONY: test-integ-interop-container
test-integ-interop-container:
	@echo "Running interop tests (GSR_INTEROP_MODE=container)..."
	cd integration-tests && GSR_INTEROP_MODE=container $(GO) test -tags integration -count=1 -timeout=15m -run=Interop ./... 2>&1 | tee ../$(BUILD_DIR)/integration-test-interop-container.txt

# test-integ-interop-real runs the Kafka-in-the-loop interop tests
# against REAL AWS Glue + testcontainers-go Kafka. THIS BILLS AWS.
#
# Required gates (mirroring test-integ-real):
#   1. AWS credentials present (AWS_PROFILE or AWS_ACCESS_KEY_ID).
#   2. GSR_GLUE=real + AWS_INTEGRATION=1 (the test skips otherwise).
#   3. GSR_INTEROP_MODE=local — Java JVM must talk to the Kafka container's
#      host-mapped port, which is only reachable when the JVM is on the host.
#
# All registered schemas are prefixed gsr-go-it- so realglue.Cleanup
# deletes them on test teardown.
.PHONY: test-integ-interop-real
test-integ-interop-real: setup-dirs java-sidecar-build
	@if [ -z "$$AWS_PROFILE" ] && [ -z "$$AWS_ACCESS_KEY_ID" ]; then \
		echo "ERROR: test-integ-interop-real requires AWS credentials"; \
		echo "  set AWS_PROFILE=<your-beta-profile> OR"; \
		echo "  set AWS_ACCESS_KEY_ID + AWS_SECRET_ACCESS_KEY"; \
		exit 1; \
	fi
	@echo ""
	@echo "============================================================"
	@echo "About to bill real AWS Glue (Kafka-in-the-loop interop) in $(REAL_REGION)."
	@echo "Press Ctrl-C within 5s to abort."
	@echo "============================================================"
	@echo ""
	@sleep 5
	cd integration-tests && GSR_GLUE=real GSR_INTEROP_MODE=local AWS_INTEGRATION=1 \
	  $(GO) test -tags integration -count=1 -timeout=30m -run='TestInterop_Kafka' ./tests/ \
	  2>&1 | tee ../$(BUILD_DIR)/integration-test-interop-real.txt

# demo-interop — Narrated Java↔Go cross-language cross-version interop demo.
#
# Runs the demo binary in integration-tests/cmd/demo-interop against real AWS
# Glue (region us-east-2 by default). Narrates every step:
# schema registration, wire-byte hex dumps, UUID assignment, deserialized values.
# Covers all three formats (Avro, JSON Schema, Protobuf) in both directions.
# Cleans up all created schemas on exit (success or failure).
#
# Required:  AWS_PROFILE  or  AWS_ACCESS_KEY_ID + AWS_SECRET_ACCESS_KEY
# Optional:  AWS_REGION (default: us-east-2), DEMO_REGISTRY (default: default-registry)
# Capture:   make demo-interop 2>&1 | tee demo.log
.PHONY: demo-interop
demo-interop: java-sidecar-build
	@if [ -z "$$AWS_PROFILE" ] && [ -z "$$AWS_ACCESS_KEY_ID" ]; then \
		echo "ERROR: demo-interop requires AWS credentials" >&2; \
		echo "  set AWS_PROFILE=<your-profile> OR" >&2; \
		echo "  set AWS_ACCESS_KEY_ID + AWS_SECRET_ACCESS_KEY" >&2; \
		exit 1; \
	fi
	cd integration-tests && $(GO) run -tags integration ./cmd/demo-interop/

.PHONY: help
help:
	@echo "Available targets:"
	@echo "  build                       Compile and validate the module"
	@echo "  test                        Run unit + component tests (excludes integration tests, <30s, no Docker/AWS); COVERAGE=true writes a report"
	@echo "  test-integ                  Run integration tests (AWS_INTEGRATION=1, fakeglue, testcontainers-go Kafka, $(INTEG_TIMEOUT) timeout)"
	@echo "  test-integ-real             Run integration tests against REAL AWS Glue (GSR_GLUE=real, bills AWS, $(REAL_INTEG_TIMEOUT) timeout)"
	@echo "  test-integ-dockerized       Run integration tests inside an Alpine container (CI parity, mounts ~/.aws ro)"
	@echo "  java-sidecar-build          Build Java interop sidecar JAR + Docker image"
	@echo "  test-integ-interop          Run interop_*_test.go in GSR_INTEROP_MODE=local"
	@echo "  test-integ-interop-container Run interop_*_test.go in GSR_INTEROP_MODE=container"
	@echo "  test-integ-interop-real     Kafka-in-the-loop interop against REAL AWS Glue (bills AWS)"
	@echo "  demo-interop                Narrated Java↔Go cross-language cross-version interop demo (bills AWS)"
	@echo "  generate-protos             Generate .pb.go files from .proto files (no-op when protoc missing)"
	@echo "  check-toolchain             Fail when the Go toolchain is older than MIN_GO_VERSION ($(MIN_GO_VERSION))"
	@echo "  vuln-gate                   Fail on reachable vulnerabilities outside the allowlist"
	@echo "  release-check               check-toolchain, vuln-gate and test"
	@echo "  clean                       Remove build directory"
	@echo "  help                        Show this help message"
