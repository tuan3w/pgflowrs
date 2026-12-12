#!/usr/bin/env bash
# Build the optional native record builder (engine/pyext, abi3, one binary for every CPython >= 3.10)
# and copy it into the package as pgflowrs/pgflowrs_native.abi3.so, where
# pgflowrs/_native.py finds it. Linux only (it resolves CPython symbols with dlsym).
#
#   tools/build_native.sh            # then: cd pgflowrs && uv build --wheel
#
# The wheel works without it: the package falls back to the pure-Python decoders.
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
(cd "$here/engine/pyext" && cargo build --release)
target="${CARGO_TARGET_DIR:-$here/engine/pyext/target}"
install -m 755 "$target/release/libpgflowrs_native.so" "$here/pgflowrs/src/pgflowrs/pgflowrs_native.abi3.so"
echo "built $here/pgflowrs/src/pgflowrs/pgflowrs_native.abi3.so"
