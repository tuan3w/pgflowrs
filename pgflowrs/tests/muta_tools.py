"""Helpers around ``muta`` (https://github.com/tuan3w/muta); not a test module.

``triage``  prints every survivor of a muta JSON report as the source line it
            changed, so a survivor can be read without running ``muta show``;
``rerun``   runs the survivors of a report again against another (slower) set of
            tests and writes a report of the same shape. muta runs one test set per
            run and cannot be told to run only some mutants, so the tiers are:
            muta with the fast tests on every mutant, then ``rerun`` with the slow
            ones on what survived.

    python tests/muta_tools.py triage .muta/report.json [--file src/pgflowrs/fast.py]
    python tests/muta_tools.py rerun  .muta/report.json --out tier2.json --jobs 8 \\
        --tests tests/test_differential.py tests/test_chaos.py

Run from ``pgflowrs/`` with the same environment as ``muta run`` (see tests/README.md).
A ``rerun`` runs each mutant in a fresh ``pytest`` process with muta's own import hook
(``muta_plugin``), exactly as ``muta run --no-worker`` does.
"""

from __future__ import annotations

import argparse
import ast
import base64
import collections
import concurrent.futures
import json
import os
import pathlib
import re
import subprocess
import sys

MUTA = os.environ.get("MUTA", "/tmp/qa/muta")
HOOK_DIR = os.environ.get("MUTA_HOOK_DIR", "/tmp/qa/pyqa/hook")
PYTHON = os.environ.get("MUTA_PYTHON", "/tmp/pgf20/bin/python")

_LINE = re.compile(r"^(?P<path>\S+?):(?P<line>\d+):(?P<col>\d+) (?P<op>\w+) (?P<start>\d+)\.\.(?P<end>\d+) -> (?P<rep>.*)$")


def _unrust(literal: str) -> bytes:
    """A Rust ``{:?}`` string literal, as bytes."""
    body = re.sub(r"\\u\{([0-9a-fA-F]+)\}", lambda m: "\\u%04x" % int(m.group(1), 16), literal)
    return json.loads(body).encode("utf-8")


def all_mutants(root: pathlib.Path) -> dict[tuple[str, int, int, str], tuple[int, int, bytes]]:
    out = subprocess.run([MUTA, "mutants", "--root", str(root)], capture_output=True, text=True, check=True).stdout
    found: dict[tuple[str, int, int, str], tuple[int, int, bytes]] = {}
    for raw in out.splitlines():
        m = _LINE.match(raw)
        if m:
            key = (m["path"], int(m["line"]), int(m["col"]), m["op"])
            found[key] = (int(m["start"]), int(m["end"]), _unrust(m["rep"]))
    return found


def survivors(report: dict) -> list[dict]:
    return report.get("survivors", [])


def _annotation_ranges(src: bytes) -> list[tuple[int, int]]:
    """Byte ranges of every annotation (parameter, return, variable)."""
    starts = [0]
    for line in src.split(b"\n"):
        starts.append(starts[-1] + len(line) + 1)
    ranges = []

    def add(node: ast.AST | None) -> None:
        if node is not None:
            ranges.append((starts[node.lineno - 1] + node.col_offset, starts[node.end_lineno - 1] + node.end_col_offset))

    for node in ast.walk(ast.parse(src)):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            add(node.returns)
            a = node.args
            for arg in [*a.posonlyargs, *a.args, *a.kwonlyargs, a.vararg, a.kwarg]:
                if arg is not None:
                    add(arg.annotation)
        elif isinstance(node, ast.AnnAssign):
            add(node.annotation)
    return ranges


def equivalent(src: bytes, ranges: list[tuple[int, int]], start: int, end: int, rep: bytes) -> str | None:
    """Why a mutant cannot change behaviour, or None. Both reasons are about the
    mutant, not about the tests: ``muta`` mutates annotations (the package has
    ``from __future__ import annotations``, so they are never evaluated) and emits
    mutants that equal the source."""
    if src[start:end] == rep:
        return "identity: the replacement equals the source text"
    if any(a <= start and end <= b for a, b in ranges):
        return "annotation: never evaluated (from __future__ import annotations)"
    return None


def triage(args: argparse.Namespace) -> None:
    root = pathlib.Path(".").resolve()
    mutants = all_mutants(root)
    report = json.loads(pathlib.Path(args.report).read_text())
    cache: dict[str, bytes] = {}
    ann: dict[str, list[tuple[int, int]]] = {}
    skipped: collections.Counter[str] = collections.Counter()
    for s in sorted(survivors(report), key=lambda s: (s["path"], s["line"], s["col"])):
        if args.file and s["path"] != args.file:
            continue
        key = (s["path"], s["line"], s["col"], s["operator"])
        if key not in mutants:
            continue
        start, end, rep = mutants[key]
        src = cache.setdefault(s["path"], (root / s["path"]).read_bytes())
        reason = equivalent(src, ann.setdefault(s["path"], _annotation_ranges(src)), start, end, rep)
        if reason and not args.all:
            skipped[reason.split(":")[0]] += 1
            continue
        line_start = src.rfind(b"\n", 0, start) + 1
        line_end = src.find(b"\n", end)
        before = src[line_start:line_end if line_end >= 0 else len(src)].decode("utf-8", "replace")
        after = (src[line_start:start] + rep + src[end:line_end if line_end >= 0 else len(src)]).decode("utf-8", "replace")
        print(f"{s['path']}:{s['line']}:{s['col']} {s['operator']}\n  - {before.strip()}\n  + {after.strip()}")
    print(f"# equivalent by construction, not listed: {dict(skipped)}")


def _run_one(item: tuple[tuple[str, int, int, str], tuple[int, int, bytes]], tests: list[str], timeout: int) -> tuple[str, str]:
    (path, _line, _col, _op), (start, end, rep) = item
    env = dict(os.environ)
    env.update(
        MUTA_ACTIVE="1",
        MUTA_TARGET=path,
        MUTA_EDIT=f"{start}:{end}:{base64.b64encode(rep).decode()}",
        MUTA_ROOT=str(pathlib.Path(".").resolve()),
        PYTHONPATH=HOOK_DIR + (":" + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""),
    )
    cmd = [PYTHON, "-m", "pytest", "-p", "muta_plugin", "-p", "no:unraisableexception", "-p", "no:cacheprovider",
           "-x", "-q", "--tb=no", *tests]
    try:
        proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return "timeout", ""
    tail = (proc.stdout + proc.stderr)[-300:].replace("\n", " | ")
    if proc.returncode == 0:
        return "survived", tail
    return ("killed" if proc.returncode == 1 else "error"), tail


def _execute(work: list, args: argparse.Namespace) -> None:
    verdicts: dict[tuple[str, int, int, str], tuple[str, str]] = {}
    with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
        futures = {pool.submit(_run_one, item, args.tests, args.timeout): item[0] for item in work}
        for future in concurrent.futures.as_completed(futures):
            verdicts[futures[future]] = future.result()
    counts = collections.Counter(v for v, _ in verdicts.values())
    out = {
        "total": len(verdicts),
        **{k: counts.get(k, 0) for k in ("killed", "survived", "timeout", "error")},
        "survivors": [
            {"path": k[0], "line": k[1], "col": k[2], "operator": k[3], "detail": d}
            for k, (v, d) in sorted(verdicts.items())
            if v == "survived"
        ],
        "errored": [
            {"path": k[0], "line": k[1], "col": k[2], "operator": k[3], "detail": d}
            for k, (v, d) in sorted(verdicts.items())
            if v in ("error", "timeout")
        ],
    }
    pathlib.Path(args.out).write_text(json.dumps(out, indent=1))
    print({k: out[k] for k in ("total", "killed", "survived", "timeout", "error")})


def rerun(args: argparse.Namespace) -> None:
    root = pathlib.Path(".").resolve()
    mutants = all_mutants(root)
    report = json.loads(pathlib.Path(args.report).read_text())
    work = []
    sources: dict[str, tuple[bytes, list[tuple[int, int]]]] = {}
    for s in survivors(report):
        key = (s["path"], s["line"], s["col"], s["operator"])
        if key not in mutants:
            continue
        src, ranges = sources.setdefault(s["path"], (lambda b: (b, _annotation_ranges(b)))((root / s["path"]).read_bytes()))
        if equivalent(src, ranges, *mutants[key]) is None:
            work.append((key, mutants[key]))
    _execute(work, args)


def _changed_lines(base: str, path: str) -> set[int]:
    diff = subprocess.run(["git", "diff", "-U0", base, "--", path], capture_output=True, text=True, check=True).stdout
    lines: set[int] = set()
    for m in re.finditer(r"^@@ -\S+ \+(\d+)(?:,(\d+))? @@", diff, re.M):
        start, count = int(m[1]), int(m[2] if m[2] is not None else 1)
        lines.update(range(start, start + count))
    return lines


def changed(args: argparse.Namespace) -> None:
    root = pathlib.Path(".").resolve()
    wanted = {path: _changed_lines(args.base, path) for path in args.file}
    work = []
    sources: dict[str, tuple[bytes, list[tuple[int, int]]]] = {}
    for key, mutant in all_mutants(root).items():
        if key[1] not in wanted.get(key[0], ()):
            continue
        src, ranges = sources.setdefault(key[0], (lambda b: (b, _annotation_ranges(b)))((root / key[0]).read_bytes()))
        if equivalent(src, ranges, *mutant) is None:
            work.append((key, mutant))
    print(f"{len(work)} mutants on {sum(len(v) for v in wanted.values())} changed lines")
    _execute(work, args)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(required=True)
    t = sub.add_parser("triage")
    t.add_argument("report")
    t.add_argument("--file")
    t.add_argument("--all", action="store_true", help="also list annotation and identity mutants")
    t.set_defaults(fn=triage)
    r = sub.add_parser("rerun")
    r.add_argument("report")
    r.add_argument("--out", required=True)
    r.add_argument("--jobs", type=int, default=8)
    r.add_argument("--timeout", type=int, default=300)
    r.add_argument("--tests", nargs="+", default=["tests"])
    r.set_defaults(fn=rerun)
    c = sub.add_parser("changed", help="mutants on the lines a git diff touched, run against the given tests")
    c.add_argument("--base", required=True, help="git revision the working tree is compared with")
    c.add_argument("--file", nargs="+", required=True, help="paths relative to pgflowrs/, e.g. src/pgflowrs/asyncapi.py")
    c.add_argument("--out", required=True)
    c.add_argument("--jobs", type=int, default=6)
    c.add_argument("--timeout", type=int, default=300)
    c.add_argument("--tests", nargs="+", default=["tests"])
    c.set_defaults(fn=changed)
    args = parser.parse_args()
    args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
