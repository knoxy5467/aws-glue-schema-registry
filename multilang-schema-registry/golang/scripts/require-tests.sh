#!/usr/bin/env bash
set -euo pipefail
# Usage: require-tests.sh <package> <TestName>...
#
# Runs the named tests. Fails unless every one exists and passes.
# Go exits 0 when -run matches nothing, so the script checks the
# `go test -list` output for each exact name first.
# A skipped test is not a pass.
# GOFLAGS is honored, so integration tests can pass -tags=integration.

if [ "$#" -lt 2 ]; then
	echo "usage: $0 <package> <TestName>..." >&2
	exit 2
fi

pkg=$1
shift

names=("$@")
alternation=$(IFS='|'; echo "${names[*]}")
pattern="^(${alternation})\$"

listing=$(go test -list "$pattern" "$pkg" 2>&1) || {
	echo "$listing" >&2
	echo "require-tests: go test -list failed for $pkg" >&2
	exit 1
}

missing=0
for name in "${names[@]}"; do
	if ! printf '%s\n' "$listing" | grep -qx -- "$name"; then
		echo "require-tests: test not found in $pkg: $name" >&2
		missing=1
	fi
done
if [ "$missing" -ne 0 ]; then
	exit 1
fi

output=$(go test -race -count=1 -v -run "$pattern" "$pkg" 2>&1) || {
	printf '%s\n' "$output" >&2
	echo "require-tests: go test failed for $pkg" >&2
	exit 1
}

failed=0
for name in "${names[@]}"; do
	if ! printf '%s\n' "$output" | grep -q -- "^--- PASS: ${name} ("; then
		echo "require-tests: test did not pass (absent, failed or skipped): $name" >&2
		failed=1
	fi
done
if [ "$failed" -ne 0 ]; then
	printf '%s\n' "$output" >&2
	exit 1
fi

echo "require-tests: ${#names[@]} test(s) passed in $pkg"
