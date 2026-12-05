#!/usr/bin/env bash
set -euo pipefail

turso_commit=72eafab83fee6ad5876657c5861b1fc9e5a39ec1
turso_remote=https://github.com/tursodatabase/turso.git
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
build_dir=${TURSO_BUILD_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/gortex/turso/$turso_commit}

mkdir -p -- "$build_dir"
build_dir=$(cd -- "$build_dir" && pwd -P)
exec 9>"$build_dir/.build.lock"
flock 9

src="$build_dir/src"
if [[ ! -e "$src" ]]; then
    git init --quiet "$src"
fi
if [[ ! -d "$src/.git" ]]; then
    printf 'Turso source directory is not a Git checkout: %s\n' "$src" >&2
    exit 1
fi
if [[ -n $(git -C "$src" status --porcelain --untracked-files=all) ]]; then
    printf 'Refusing to build Turso from a modified checkout: %s\n' "$src" >&2
    exit 1
fi
current=$(git -C "$src" rev-parse --verify HEAD 2>/dev/null || :)
if [[ -n "$current" && "$current" != "$turso_commit" ]]; then
    printf 'Turso checkout is at %s, expected %s\n' "$current" "$turso_commit" >&2
    exit 1
fi
if [[ -z "$current" ]]; then
    git -C "$src" fetch --quiet --depth=1 "$turso_remote" "$turso_commit"
    git -C "$src" checkout --quiet --detach "$turso_commit"
fi

mkdir -p -- "$build_dir/tmp"
export TMPDIR="$build_dir/tmp"
export CC=${TURSO_BUILD_CC:-/usr/bin/gcc}
export CXX=${TURSO_BUILD_CXX:-/usr/bin/g++}

(
    cd -- "$src"
    CARGO_TERM_COLOR=never cargo build --locked --target-dir "$src/target" \
        -p turso_sync_sdk_kit --features turso_core/fts
)
library_dir="$src/target/debug"
bash "$script_dir/check-turso-native-fts.sh" "$library_dir"
(
    cd -- "$script_dir/.."
    GORTEX_TURSO_TEST_LIBRARY_DIR="$library_dir" go test -race -count=1 ./internal/tursonative
)
printf 'TURSO_LIBRARY=%s/libturso_sync_sdk_kit.so\n' "$library_dir"
