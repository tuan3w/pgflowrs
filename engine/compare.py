#!/usr/bin/env python3
"""Compare the Rust port's output against the oracle's, scenario by scenario.

The contract is the canonical bytes of each op's output. The oracle stores them
as a JSON array of strings in results/<split>/<id>.out.json; the port prints a
JSON array of strings. We compare the two lists element-by-element (the outer
JSON encoding's whitespace is not part of the contract).

Usage: compare.py [split]
"""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys

HERE = pathlib.Path(__file__).parent
PORT = HERE / "target" / "release" / "sqlahydrate"
DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")


def main():
    split = sys.argv[1] if len(sys.argv) > 1 else "dev"
    only = sys.argv[2] if len(sys.argv) > 2 else None
    corpus = sorted((HERE / "oracle" / "corpus" / split).glob("*.json"))
    pass_n = fail = 0
    failed = []
    for f in corpus:
        sid = f.stem
        if only and sid != only:
            continue
        oracle_file = HERE / "oracle" / "results" / split / f"{sid}.out.json"
        if not oracle_file.exists():
            print(f"SKIP {sid} (no oracle result)")
            continue
        oracle_outputs = json.loads(oracle_file.read_text())["outputs"]
        proc = subprocess.run(
            [str(PORT), DSN, str(f)], check=False, capture_output=True, text=True
        )
        if proc.returncode != 0:
            fail += 1
            failed.append(sid)
            print(f"FAIL {sid} (port exit {proc.returncode})")
            print(f"  stderr: {proc.stderr.strip()[:200]}")
            continue
        try:
            port_outputs = json.loads(proc.stdout)
        except json.JSONDecodeError as e:
            fail += 1
            failed.append(sid)
            print(f"FAIL {sid} (port output not JSON: {e})")
            continue
        if oracle_outputs == port_outputs:
            pass_n += 1
        else:
            fail += 1
            failed.append(sid)
            print(f"FAIL {sid}")
            for i, (o, p) in enumerate(zip(oracle_outputs, port_outputs)):
                if o != p:
                    print(f"  op {i} differs:")
                    print(f"    oracle: {o[:160]}")
                    print(f"    port:   {p[:160]}")
                    break
            if len(oracle_outputs) != len(port_outputs):
                print(
                    f"  op count: oracle {len(oracle_outputs)} vs port {len(port_outputs)}"
                )
    print(f"\n{split}: {pass_n} pass, {fail} fail")
    if failed:
        print("failed:", " ".join(failed))
    return 1 if fail else 0


if __name__ == "__main__":
    sys.exit(main())
