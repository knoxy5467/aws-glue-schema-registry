#!/usr/bin/env bash
set -euo pipefail
# Usage: check-coverage.sh <package> <min-percent>
#
# Runs the package tests with coverage.
# Fails when the statement coverage is missing from the output.
# Fails when it is lower than the minimum.
# Test failures are left to the test gate.

if [ "$#" -ne 2 ]; then
	echo "usage: $0 <package> <min-percent>" >&2
	exit 2
fi

pkg=$1
min=$2

# A failing test does not hide the figure. The test gate reports failures.
# This script only judges coverage, so a build error still ends in a
# missing figure and a failure.
status=0
output=$(go test -count=1 -cover "$pkg" 2>&1) || status=$?
if [ "$status" -ne 0 ]; then
	echo "check-coverage: go test exited with status $status for $pkg" >&2
fi

figure=$(printf '%s\n' "$output" | sed -n 's/.*coverage: \([0-9][0-9]*\(\.[0-9]*\)\?\)% of statements.*/\1/p' | tail -n 1)
if [ -z "$figure" ]; then
	printf '%s\n' "$output" >&2
	echo "check-coverage: no coverage figure in the output for $pkg" >&2
	exit 1
fi

if awk -v got="$figure" -v min="$min" 'BEGIN { exit !(got + 0 >= min + 0) }'; then
	echo "check-coverage: $pkg at ${figure}% (minimum ${min}%)"
else
	echo "check-coverage: $pkg at ${figure}% is below the minimum ${min}%" >&2
	exit 1
fi
