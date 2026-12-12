#!/bin/sh
# Run cargo-mutants over the connection layer in N shards at once, each with its own
# target directory. (One shared CARGO_TARGET_DIR does not work with --jobs > 1: every
# job's copy of the crate has the same artefact names, so the jobs overwrite each
# other's test binaries and survivors are reported for mutants that were never tested.)
#
#   tests/run_mutants.sh [SHARDS=3] [BASE=/tmp/qa/rustqa/mut] [cargo-mutants args...]     (from engine/)
#   e.g. tests/run_mutants.sh 2 /tmp/qa/rustqa/mut -F prepare_fitting -F write_cell
#
# Needs PGFLOWRS_TEST_DSN (and optionally PGFLOWRS_TEST_AUTH_PORT). Results: $BASE/out-K/mutants.out,
# and a summary on stdout. Delete $BASE afterwards (about 150 MB per shard).
set -e
SHARDS=${1:-3}
BASE=${2:-/tmp/qa/rustqa/mut}
[ "$#" -ge 2 ] && shift 2 || shift $#
: "${PGFLOWRS_TEST_DSN:?set PGFLOWRS_TEST_DSN}"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_STRIP=symbols CARGO_PROFILE_TEST_STRIP=symbols CARGO_INCREMENTAL=0
mkdir -p "$BASE"
k=0
while [ "$k" -lt "$SHARDS" ]; do
  mkdir -p "$BASE/tmp-$k" "$BASE/out-$k"
  CARGO_TARGET_DIR="$BASE/target-$k" TMPDIR="$BASE/tmp-$k" \
    cargo mutants --shard "$k/$SHARDS" --jobs 1 --timeout 60 --build-timeout 300 "$@" \
      -o "$BASE/out-$k" > "$BASE/out-$k/run.log" 2>&1 &
  k=$((k + 1))
done
wait
python3 - "$BASE" "$SHARDS" <<'PY'
import json, sys
base, shards = sys.argv[1], int(sys.argv[2])
counts = {}
for k in range(shards):
    for o in json.load(open(f"{base}/out-{k}/mutants.out/outcomes.json"))["outcomes"]:
        if o["summary"] != "Success":
            counts[o["summary"]] = counts.get(o["summary"], 0) + 1
caught, timeout, missed, unviable = (counts.get(n, 0) for n in ("CaughtMutant", "Timeout", "MissedMutant", "Unviable"))
tested = caught + timeout + missed
print(counts)
print(f"score {100 * (caught + timeout) / tested:.1f}%  ({caught} caught + {timeout} timeout of {tested} viable; {missed} missed, {unviable} unviable)")
PY
