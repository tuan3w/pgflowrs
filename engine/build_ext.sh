#!/usr/bin/env bash
# Build the sqlahydrate CPython C extension over the Rust engine.
#
# Usage: ./build_ext.sh [PYTHON]
#
# Builds `sqlahydrate<EXT_SUFFIX>.so` next to this script, linked against the
# engine's cdylib (target/release/libsqlahydrate.so) with an rpath so the
# extension finds the lib at import. The extension is a thin CPython C module
# over the engine's `ffi_*` C ABI; see ext/sqlahydrate_ext.c.
#
# The target interpreter is a free-threaded CPython 3.14 build, which plain
# PyO3 cannot target, so the module is hand-written C against the stable C API
# and the Rust side is linked as a cdylib.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
PY="${1:-python3.14t}"

cd "$HERE"
cargo build --release

INC="$("$PY" -c 'import sysconfig;print(sysconfig.get_paths()["include"])')"
SUF="$("$PY" -c 'import sysconfig;print(sysconfig.get_config_var("EXT_SUFFIX"))')"
OUT="$HERE/sqlahydrate$SUF"

cc -shared -fPIC -O2 -I"$INC" -o "$OUT" \
    "$HERE/ext/sqlahydrate_ext.c" \
    -L"$HERE/target/release" -lsqlahydrate \
    -Wl,-rpath,"$HERE/target/release"

echo "built $OUT"