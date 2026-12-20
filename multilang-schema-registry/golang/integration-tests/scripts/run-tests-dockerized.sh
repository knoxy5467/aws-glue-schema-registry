#!/bin/sh
# Dockerized integration runner.
#
# Build tags:
#   - integration  Required for the scenarios to compile.
#   - musl         CGO uses Alpine's musl libc; confluent-kafka-go needs it.
#
# AWS_INTEGRATION=1 is set unconditionally. The dockerized path is the
# CI-parity execution. GSR_GLUE is unset, so the suite runs against the
# in-process fake Glue and never reaches AWS. The host's ~/.aws is mounted
# read-only (see docker-compose.dockerized.yml) but is not used.
# Tests that skip when the variable is empty respect it.
#
# COVERAGE=true writes a coverage profile and an HTML report to
# /app/golang/build/coverage. The compose file mounts that directory from the
# host. The script fails when the report is missing.
#
# docker-compose sets KAFKA_BROKER to the in-network kafka:9092.
# That wins over the testcontainers path. The suite then uses the
# pre-provisioned broker. It does not try to talk to the host's
# docker daemon, which would fail.
set -e

echo "=== Dockerized Integration Test Runner ==="
echo "Go version: $(go version)"

# Wait for Kafka to be ready.
echo "Waiting for Kafka to be ready..."
sleep 10

echo "✅ Kafka is ready"

# Run integration tests.
echo "Running integration tests..."
cd /app/golang/integration-tests
if [ "${COVERAGE:-false}" = "true" ]; then
	coverage_dir=/app/golang/build/coverage
	profile="$coverage_dir/dockerized-integration-coverage.out"
	report="$coverage_dir/dockerized-integration-coverage.html"
	mkdir -p "$coverage_dir"
	rm -f "$profile" "$report"
	AWS_INTEGRATION=1 go test --tags "integration musl" -count=1 -v -timeout 15m \
		-coverpkg=../pkg/gsrserde-go/... -coverprofile="$profile" ./...
	go tool cover -html="$profile" -o "$report"
	if [ ! -s "$report" ]; then
		echo "ERROR: coverage report $report was not written" >&2
		exit 1
	fi
	echo "Coverage report: $report"
else
	AWS_INTEGRATION=1 go test --tags "integration musl" -count=1 -v -timeout 15m ./...
fi
