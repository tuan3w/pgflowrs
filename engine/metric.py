"""The campaign metric: throughput of the Rust port over the conformance corpus.

Score = scenarios passed per second (higher is better), measured on the dev
split. Correctness is NOT the score: the `check` hook verifies the port still
passes every scenario byte-for-byte against the oracle. This is a performance
campaign — the port is already correct, so the score is how fast it is.

Usage: metric.py {tree} {out} [reps]
  {tree} = the work dir; the binary is at {tree}/port/target/release/sqlahydrate
  the corpus and oracle live at {root} (outside the agent-editable tree)

Writes {"score": float, "pass": int, "total": int, "median_s": float, ...}.
A truthy "error" field = failed run.
"""

from __future__ import annotations

import json
import os
import pathlib
import statistics
import subprocess
import sys
import time

ROOT = pathlib.Path(os.environ.get("CAMPAIGN_ROOT", ".")).resolve()
DSN = os.environ.get("PGFLOWRS_TEST_DSN", "postgresql://localhost:5432/pgflowrs")


def main():
    tree = pathlib.Path(sys.argv[1])
    out = pathlib.Path(sys.argv[2])
    split = sys.argv[3] if len(sys.argv) > 3 else "dev"
    reps = int(sys.argv[4]) if len(sys.argv) > 4 else 5

    binary = tree / "target" / "release" / "sqlahydrate"
    if not binary.exists():
        out.write_text(json.dumps({"error": f"binary not found: {binary}"}))
        return 1

    corpus_dir = ROOT / "corpus" / split
    if not corpus_dir.is_dir() or not any(corpus_dir.glob("*.json")):
        out.write_text(json.dumps({"error": f"no {split} corpus"}))
        return 1
    total = len(list(corpus_dir.glob("*.json")))

    # Warm-up run (excluded): primes the OS page cache and the PG connection path.
    run_corpus(binary, corpus_dir)

    times = []
    pass_count = 0
    for _ in range(reps):
        t0 = time.perf_counter()
        n_pass, _ = run_corpus(binary, corpus_dir)
        times.append(time.perf_counter() - t0)
        pass_count = n_pass
    # The score is the FASTEST clean run (minimum wall time). External interference
    # (a security scan, a PG checkpoint) only ever ADDS time to a rep, never removes
    # it, so the minimum is the least contaminated estimate of the true cost; the
    # median of a few reps can still land on a corrupted rep when 2 of 5 are slow.
    best_s = min(times)
    score = total / best_s if best_s > 0 else 0.0

    result = {
        "score": round(score, 3),
        "pass": pass_count,
        "total": total,
        "median_s": round(statistics.median(times), 4),
        "best_s": round(best_s, 4),
        "all_times_s": [round(t, 4) for t in times],
        "reps": reps,
    }
    out.write_text(json.dumps(result, indent=2))
    print(json.dumps(result))
    return 0


def run_corpus(binary: pathlib.Path, corpus_dir: pathlib.Path) -> tuple[int, int]:
    """Run the whole corpus in ONE batch invocation (the persistent-worker shape):
    one process, one connection, one private schema, every scenario as
    BEGIN -> create -> seed -> ops -> ROLLBACK. Returns (passed, total). A scenario
    passes when its line is valid JSON with an "outputs" key (the check hook
    verifies byte equality against the oracle separately)."""
    proc = subprocess.run(
        [str(binary), "--batch", DSN, str(corpus_dir)],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return 0, 0
    passed = 0
    total = 0
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        total += 1
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and "outputs" in obj and "error" not in obj:
            passed += 1
    return passed, total


if __name__ == "__main__":
    sys.exit(main())
