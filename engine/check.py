"""The campaign check: the Rust port must pass every conformance scenario
byte-for-byte against the oracle. This is the correctness gate — a performance
optimisation that breaks any scenario's output fails the check and is reverted.

Usage: check.py {result} {tree} {out}
  {tree} = the work dir; the binary is at {tree}/port/target/release/sqlahydrate
  the corpus, oracle results live at {root} (outside the agent-editable tree)

Writes {"ok": bool, "detail": str, "facts": [[label, value]]}.
"""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(os.environ.get("CAMPAIGN_ROOT", ".")).resolve()
DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")


def main():
    _result = sys.argv[1]
    tree = pathlib.Path(sys.argv[2])
    out = pathlib.Path(sys.argv[3])

    binary = tree / "target" / "release" / "sqlahydrate"
    if not binary.exists():
        out.write_text(
            json.dumps(
                {"ok": False, "detail": f"binary not found: {binary}", "facts": []}
            )
        )
        return 1

    total = passed = 0
    failures = []
    for split in ("dev", "held"):
        corpus_dir = ROOT / "corpus" / split
        # Batch mode (the scored path): one process, one connection, one private
        # schema, every scenario as BEGIN -> create -> seed -> ops -> ROLLBACK.
        proc = subprocess.run(
            [str(binary), "--batch", DSN, str(corpus_dir)],
            capture_output=True,
            text=True,
            check=False,
        )
        batch_outputs: dict[str, list] = {}
        if proc.returncode == 0:
            for line in proc.stdout.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, dict) and "id" in obj:
                    batch_outputs[obj["id"]] = obj.get("outputs")
        else:
            failures.append(
                f"{split}: batch mode exit {proc.returncode}: {proc.stderr.strip()[:120]}"
            )

        for f in sorted(corpus_dir.glob("*.json")):
            total += 1
            sid = f.stem
            oracle_file = ROOT / "oracle_results" / split / f"{sid}.out.json"
            if not oracle_file.exists():
                failures.append(f"{sid}: no oracle result")
                continue
            oracle_outputs = json.loads(oracle_file.read_text())["outputs"]
            # The scenario file's scenario_id is the key the batch mode reports under.
            scenario_id = json.loads(f.read_text()).get("scenario_id", sid)
            port_outputs = batch_outputs.get(scenario_id)
            if port_outputs is None:
                failures.append(f"{sid}: missing from batch output")
            elif oracle_outputs == port_outputs:
                passed += 1
            else:
                failures.append(f"{sid}: batch output differs from oracle")

    ok = passed == total and not failures
    detail = f"{passed}/{total} scenarios match the oracle"
    if failures:
        detail += "; failures: " + "; ".join(failures[:5])
    out.write_text(
        json.dumps(
            {
                "ok": ok,
                "detail": detail,
                "facts": [["passed", passed], ["total", total]],
            },
            indent=2,
        )
    )
    print(json.dumps({"ok": ok, "detail": detail}))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
