#!/usr/bin/env bash
set -euo pipefail
# Usage: check-go-toolchain.sh
#
# Fails unless the Go toolchain is at least $MIN_GO_VERSION (default 1.27.5).
# Earlier releases carry the standard library advisories
# GO-2026-7051, GO-2026-7049, GO-2026-6859, GO-2026-7052,
# GO-2026-7038 and GO-2026-6809.
# They are fixed in go1.27.3 through go1.27.5.

min=${MIN_GO_VERSION:-1.27.5}

normalize() {
	local v=${1#go}
	v=${v%% *}
	case "$v" in
	*.*.*) ;;
	*.*) v="$v.0" ;;
	esac
	printf '%s' "$v"
}

found=$(normalize "$(go env GOVERSION)")
want=$(normalize "$min")

lowest=$(printf '%s\n%s\n' "$found" "$want" | sort -V | head -n 1)
if [ "$lowest" != "$want" ]; then
	echo "check-go-toolchain: found go$found, need at least go$want" >&2
	exit 1
fi

echo "check-go-toolchain: found go$found (minimum go$want)"
