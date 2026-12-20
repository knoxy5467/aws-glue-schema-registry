#!/usr/bin/env bash
set -euo pipefail
# Usage: govulncheck-gate.sh [--ignore-stdlib] <module-dir>...
#
# Runs govulncheck in each <module-dir> and honors GOVULN_TAGS as build tags.
# Collects the advisory id of every finding that has a call trace.
# Fails on any id that is not in the allowlist below.
# It scans every directory, then fails if any of them failed.
# With --ignore-stdlib, findings in the standard library are skipped.
# That lets a machine on an older local toolchain still run the gate.
# The release gate runs without that flag.
#
# Allowlist: GO-2026-5046, GO-2026-5047 and GO-2026-5048.
# They affect github.com/hamba/avro/v2 v2.31.0 and have no upstream fix.
# The Avro decoder tests cover the reachable bounds.
# The README records them.
# Empty the allowlist when hamba/avro moves to a fixed release.

allowlist="GO-2026-5046 GO-2026-5047 GO-2026-5048"

ignore_stdlib=0
if [ "${1:-}" = "--ignore-stdlib" ]; then
	ignore_stdlib=1
	shift
fi

if [ "$#" -lt 1 ]; then
	echo "usage: $0 [--ignore-stdlib] <module-dir>..." >&2
	exit 2
fi

tags_args=()
if [ -n "${GOVULN_TAGS:-}" ]; then
	tags_args=(-tags "$GOVULN_TAGS")
fi

report=$(mktemp)
trap 'rm -f "$report"' EXIT

# scan_dir prints the result for one module directory. It returns 1 when the
# scan fails or finds an advisory that is not on the allowlist.
scan_dir() {
	local dir=$1
	if ! (cd "$dir" && govulncheck -format json ${tags_args[@]+"${tags_args[@]}"} ./... > "$report"); then
		cat "$report" >&2
		echo "govulncheck-gate: govulncheck failed in $dir" >&2
		return 1
	fi

	local ids
	ids=$(python3 -I - "$report" "$ignore_stdlib" <<'PY'
import json, sys

path, ignore_stdlib = sys.argv[1], sys.argv[2] == "1"
text = open(path).read()
decoder = json.JSONDecoder()
pos = 0
found = set()
while True:
    while pos < len(text) and text[pos].isspace():
        pos += 1
    if pos >= len(text):
        break
    obj, pos = decoder.raw_decode(text, pos)
    finding = obj.get("finding")
    if not finding:
        continue
    trace = finding.get("trace") or []
    if not any(frame.get("function") for frame in trace):
        continue
    if ignore_stdlib and trace and trace[0].get("module") == "stdlib":
        continue
    found.add(finding["osv"])
print("\n".join(sorted(found)))
PY
)

	local status=0 id
	for id in $ids; do
		case " $allowlist " in
		*" $id "*) echo "govulncheck-gate: allowlisted $id" ;;
		*)
			echo "govulncheck-gate: reachable vulnerability $id in $dir" >&2
			status=1
			;;
		esac
	done

	if [ "$status" -eq 0 ]; then
		echo "govulncheck-gate: $dir clean"
	fi
	return "$status"
}

overall=0
for dir in "$@"; do
	scan_dir "$dir" || overall=1
done
exit "$overall"
