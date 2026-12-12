#!/usr/bin/env python3
"""Generate THIRD-PARTY-NOTICES.txt: the licence terms of the Rust crates linked into the wheel.

    python tools/gen_notices.py [--output pgflowrs/THIRD-PARTY-NOTICES.txt] [--check]

Reads `cargo metadata --locked` for the two crates that end up in the wheel (`engine`, which
builds libsqlahydrate.so, and `engine/pyext`, which builds pgflowrs_native.abi3.so) for
x86_64-unknown-linux-gnu, keeps the crates reachable through normal (non-dev, non-build)
dependency edges, drops proc-macro crates (they run in the compiler and are not linked) and the
workspace crates themselves, and writes name, version, licence expression, repository and the
licence/notice files the crate ships, with identical texts printed once. The output depends only on
the lock files and the crate sources they pin, so it is reproducible; `--check` exits 1 when the
file on disk differs (the release job regenerates and compares, see .github/workflows/release.yml).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANIFESTS = (ROOT / "engine" / "Cargo.toml", ROOT / "engine" / "pyext" / "Cargo.toml")
TARGET = "x86_64-unknown-linux-gnu"
LICENSE_FILE = re.compile(
    r"^(LICEN[CS]E|COPYING|NOTICE|UNLICENSE)([-._].*)?$", re.IGNORECASE
)

HEADER = """\
THIRD-PARTY NOTICES

pgflowrs is MIT licensed (see LICENSE). The shared libraries shipped in this wheel
(libsqlahydrate.so, and the optional pgflowrs_native.abi3.so) statically link the Rust crates
listed below, each under the terms given for it. The list is generated from the Cargo.lock files
of engine/ and engine/pyext/ (x86_64-unknown-linux-gnu, normal dependencies, no proc-macro
crates) by tools/gen_notices.py. The wheel has no Python runtime dependencies.
"""


def cargo_metadata(manifest: Path) -> dict:
    out = subprocess.run(
        [
            "cargo",
            "metadata",
            "--locked",
            "--format-version",
            "1",
            "--filter-platform",
            TARGET,
            "--manifest-path",
            str(manifest),
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out)


def linked_crates(manifest: Path) -> list[dict]:
    meta = cargo_metadata(manifest)
    packages = {p["id"]: p for p in meta["packages"]}
    nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}
    root = meta["resolve"]["root"]
    seen: set[str] = set()
    stack = [root]
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        for dep in nodes[current]["deps"]:
            if any(kind["kind"] is None for kind in dep["dep_kinds"]):
                stack.append(dep["pkg"])
    crates = []
    for package_id in seen:
        package = packages[package_id]
        if package["source"] is None:
            continue
        if any("proc-macro" in target["kind"] for target in package["targets"]):
            continue
        crates.append(package)
    return crates


def license_texts(package: dict) -> list[tuple[str, str]]:
    directory = Path(package["manifest_path"]).parent
    files = sorted(
        p for p in directory.iterdir() if p.is_file() and LICENSE_FILE.match(p.name)
    )
    return [
        (
            p.name,
            p.read_bytes()
            .decode("utf-8", errors="replace")
            .replace("\r\n", "\n")
            .strip(),
        )
        for p in files
    ]


def render() -> str:
    unique: dict[tuple[str, str], dict] = {}
    for manifest in MANIFESTS:
        for package in linked_crates(manifest):
            unique[(package["name"], package["version"])] = package
    crates = [unique[key] for key in sorted(unique)]

    lines = [HEADER, f"Crates ({len(crates)}):\n"]
    groups: dict[str, dict] = {}
    for package in crates:
        expression = package["license"] or f"see {package['license_file']}"
        repository = package["repository"] or package["homepage"] or "-"
        lines.append(
            f"* {package['name']} {package['version']} - {expression} - {repository}"
        )
        for name, text in license_texts(package):
            digest = hashlib.sha256(text.encode()).hexdigest()
            group = groups.setdefault(digest, {"text": text, "users": []})
            group["users"].append(f"{package['name']} {package['version']} ({name})")
        if not license_texts(package):
            lines.append(
                "    (the crate ships no licence file; the terms are the SPDX expression above)"
            )

    lines.append("\n\nLicence and notice texts (identical texts are printed once)\n")
    for group in sorted(groups.values(), key=lambda g: g["users"][0]):
        lines.append("=" * 78)
        lines.append("Used by: " + ", ".join(sorted(group["users"])))
        lines.append("=" * 78)
        lines.append(group["text"])
        lines.append("")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--output", type=Path, default=ROOT / "pgflowrs" / "THIRD-PARTY-NOTICES.txt"
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="fail if --output differs from the generated text",
    )
    args = parser.parse_args()
    text = render()
    if args.check:
        if not args.output.is_file() or args.output.read_text() != text:
            print(
                f"{args.output} is stale: run `python tools/gen_notices.py` and commit the result",
                file=sys.stderr,
            )
            return 1
        print(f"{args.output} is up to date")
        return 0
    args.output.write_text(text)
    print(f"wrote {args.output} ({text.count(chr(10))} lines)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
