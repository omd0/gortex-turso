#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 || ! -f "$1/libturso_sync_sdk_kit.so" ]]; then
    printf 'Usage: bash %s <directory containing libturso_sync_sdk_kit.so>\n' "$0" >&2
    exit 2
fi

library_dir=$(cd "$1" && pwd)
scratch=$(mktemp -d "${XDG_CACHE_HOME:-$HOME/.cache}/gortex-turso-fts.XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT

export LD_LIBRARY_PATH="$library_dir"
export TMPDIR="$scratch" GOTMPDIR="$scratch"
export CC=${TURSO_TEST_CC:-/usr/bin/gcc}

cd "$(dirname "$0")/tursofts-probe"
go run -mod=readonly .
