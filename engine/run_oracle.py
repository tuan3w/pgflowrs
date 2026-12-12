"""Run the whole corpus through the oracle; report per-scenario results.

Usage: python run_oracle.py <split> [--scenario ID]
Writes results/<split>/<scenario>.out.json ({"outputs": [...], "error": null}).
"""

from __future__ import annotations

import json
import os
import pathlib
import sys
import time

import scenario

HERE = pathlib.Path(__file__).parent

DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")


def main():
    split = sys.argv[1] if len(sys.argv) > 1 else "dev"
    only = None
    if "--scenario" in sys.argv:
        only = sys.argv[sys.argv.index("--scenario") + 1]
    outdir = HERE / "results" / split
    outdir.mkdir(parents=True, exist_ok=True)
    corpus = sorted((HERE / "corpus" / split).glob("*.json"))
    fails = 0
    t0 = time.time()
    for f in corpus:
        s = json.loads(f.read_text())
        if only and s["scenario_id"] != only:
            continue
        t1 = time.time()
        try:
            r = scenario.run_scenario(DSN, s)
            (outdir / f"{s['scenario_id']}.out.json").write_text(
                json.dumps(r, indent=2) + "\n"
            )
            status = "ok"
        except Exception as e:  # noqa: BLE001
            fails += 1
            status = f"FAIL {type(e).__name__}: {e}"
            (outdir / f"{s['scenario_id']}.out.json").write_text(
                json.dumps({"outputs": [], "error": str(e)}, indent=2) + "\n"
            )
        print(f"{s['scenario_id']:28} {status}  ({time.time() - t1:.2f}s)")
    print(
        f"\n{split}: {len(corpus)} scenarios, {fails} oracle failures, {time.time() - t0:.1f}s total"
    )
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
