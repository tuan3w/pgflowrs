#!/usr/bin/env bash
# Compare the Rust port's output against the oracle's, scenario by scenario.
# Usage: ./compare.sh [split]
set -uo pipefail
cd "$(dirname "$0")"
SPLIT="${1:-dev}"
PORT=./target/release/sqlahydrate
DSN="${PGFLOWRS_TEST_DSN:-postgresql://localhost:5432/pgflowrs}"
PY=~/.venvs/pf-oracle/bin/python

pass=0; fail=0; failed_ids=()
for f in oracle/corpus/$SPLIT/*.json; do
    id=$(basename "$f" .json)
    # oracle output (already computed by run_oracle.py into results/<split>/<id>.out.json)
    oracle_file="oracle/results/$SPLIT/$id.out.json"
    if [[ ! -f "$oracle_file" ]]; then
        echo "SKIP $id (no oracle result)"
        continue
    fi
    # oracle outputs are a JSON array of strings; the port prints a JSON array of strings.
    oracle_out=$($PY -c "import json,sys; print(json.dumps(json.load(open('$oracle_file'))['outputs']))")
    port_out=$($PORT "$DSN" "$f" 2>/dev/null)
    if [[ "$oracle_out" == "$port_out" ]]; then
        pass=$((pass+1))
    else
        fail=$((fail+1))
        failed_ids+=("$id")
        echo "FAIL $id"
        echo "  oracle: ${oracle_out:0:200}"
        echo "  port:   ${port_out:0:200}"
    fi
done
echo ""
echo "$SPLIT: $pass pass, $fail fail"
[[ $fail -gt 0 ]] && echo "failed: ${failed_ids[*]}"
exit $((fail > 0))