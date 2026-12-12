#!/usr/bin/env python3
"""Fail the release if dist/ is not exactly what we mean to publish.

    python tools/check_dist.py DIST_DIR [--version X.Y.Z] [--platform-tag TAG]
        [--package-dir pgflowrs/src/pgflowrs] [--engine-lib PATH] [--native-lib PATH]
        [--license PATH] [--notices PATH] [--auditwheel-report PATH]

Stdlib only, so it runs before anything third-party is trusted. Checks:

* dist/ holds exactly one wheel and one sdist (nothing else, apart from uv's dist/.gitignore),
  both for the expected version;
* wheel platform tag is exactly ``--platform-tag`` (default manylinux_2_34_x86_64), and, with
  ``--auditwheel-report``, the saved `auditwheel show` output says the same tag;
* neither archive has an absolute or ``..`` member, a backslash, a symlink or a duplicate;
* wheel: members only under ``pgflowrs/`` and ``<name>.dist-info/`` (METADATA, WHEEL, RECORD,
  entry_points.txt, licenses/LICENSE, licenses/THIRD-PARTY-NOTICES.txt); the only binaries are
  ``libsqlahydrate.so`` (required) and ``pgflowrs_native.abi3.so`` (optional), both ELF x86-64,
  and with ``--engine-lib``/``--native-lib`` byte-identical to the fresh cargo output; every other
  member is compared byte-for-byte with the tree (``--package-dir``) and with the sdist; RECORD
  matches the bytes; no runtime ``Requires-Dist`` (only the ``fast`` extra);
* LICENSE and THIRD-PARTY-NOTICES.txt are in both archives, equal to ``--license``/``--notices``;
* sdist: only an allowlist of members (PKG-INFO, pyproject.toml, pyproject.toml.orig, README.md,
  LICENSE, THIRD-PARTY-NOTICES.txt, src/pgflowrs/**.py and py.typed) and no binary at all.
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import io
import re
import stat
import sys
import tarfile
import zipfile
from pathlib import Path, PurePosixPath

DEFAULT_PLATFORM_TAG = "manylinux_2_34_x86_64"
ALLOWED_BINARIES = {
    "pgflowrs/libsqlahydrate.so": True,  # required
    "pgflowrs/pgflowrs_native.abi3.so": False,  # optional (experimental native record builder)
}
BINARY_SUFFIXES = (
    ".so",
    ".dylib",
    ".dll",
    ".exe",
    ".pyd",
    ".a",
    ".o",
    ".bin",
    ".node",
    ".wasm",
)
MAGICS = (
    b"\x7fELF",
    b"MZ",
    b"\xcf\xfa\xed\xfe",
    b"\xce\xfa\xed\xfe",
    b"\xca\xfe\xba\xbe",
    b"\0asm",
)
ELF_X86_64 = b"\x7fELF\x02\x01"  # 64-bit, little-endian
EM_X86_64 = 62
DIST_INFO_FILES = {
    "METADATA",
    "WHEEL",
    "RECORD",
    "entry_points.txt",
    "licenses/LICENSE",
    "licenses/THIRD-PARTY-NOTICES.txt",
}
SDIST_ROOT_FILES = {
    "PKG-INFO",
    "pyproject.toml",
    "pyproject.toml.orig",
    "README.md",
    "LICENSE",
    "THIRD-PARTY-NOTICES.txt",
}

errors: list[str] = []


def fail(message: str) -> None:
    errors.append(message)
    print(f"FAIL  {message}")


def ok(message: str) -> None:
    print(f"ok    {message}")


def looks_binary(name: str, data: bytes) -> bool:
    return name.endswith(BINARY_SUFFIXES) or data.startswith(MAGICS)


def check_elf_x86_64(name: str, data: bytes) -> None:
    if (
        not data.startswith(ELF_X86_64)
        or int.from_bytes(data[18:20], "little") != EM_X86_64
    ):
        fail(f"{name}: not a 64-bit little-endian x86-64 ELF")


def unsafe_name(name: str) -> bool:
    path = PurePosixPath(name)
    return (
        path.is_absolute() or ".." in path.parts or "\\" in name or name.startswith("/")
    )


def tree_files(package_dir: Path) -> dict[str, bytes]:
    return {
        "pgflowrs/" + path.relative_to(package_dir).as_posix(): path.read_bytes()
        for path in sorted(package_dir.rglob("*"))
        if path.is_file() and "__pycache__" not in path.parts and path.suffix != ".pyc"
    }


def read_wheel(path: Path) -> tuple[dict[str, bytes], list[str]]:
    contents: dict[str, bytes] = {}
    problems: list[str] = []
    with zipfile.ZipFile(path) as wheel:
        for info in wheel.infolist():
            if info.is_dir():
                continue
            if unsafe_name(info.filename):
                problems.append(f"unsafe wheel member name: {info.filename!r}")
            if stat.S_ISLNK(info.external_attr >> 16):
                problems.append(f"symlink in wheel: {info.filename}")
            if info.filename in contents:
                problems.append(f"duplicate wheel member: {info.filename}")
            contents[info.filename] = wheel.read(info)
    return contents, problems


def read_sdist(path: Path, root: str) -> tuple[dict[str, bytes], list[str]]:
    contents: dict[str, bytes] = {}
    problems: list[str] = []
    with tarfile.open(path) as sdist:
        for member in sdist.getmembers():
            if unsafe_name(member.name):
                problems.append(f"unsafe sdist member name: {member.name!r}")
                continue
            if member.isdir():
                continue
            if not member.isfile():
                problems.append(
                    f"sdist member is not a regular file (symlink, hardlink or device): {member.name}"
                )
                continue
            if not member.name.startswith(root):
                problems.append(f"sdist member outside {root}: {member.name}")
                continue
            relative = member.name[len(root) :]
            if relative in contents:
                problems.append(f"duplicate sdist member: {member.name}")
            contents[relative] = sdist.extractfile(member).read()
    return contents, problems


def check_wheel(
    path: Path,
    version: str,
    platform_tag: str,
    contents: dict[str, bytes],
    expected: dict[str, bytes] | None,
) -> None:
    before = len(errors)
    if path.name != f"pgflowrs-{version}-py3-none-{platform_tag}.whl":
        fail(
            f"{path.name}: expected exactly pgflowrs-{version}-py3-none-{platform_tag}.whl"
        )
    dist_info = f"pgflowrs-{version}.dist-info"
    names = list(contents)

    stray = [n for n in names if not n.startswith(("pgflowrs/", dist_info + "/"))]
    if stray:
        fail(f"wheel members outside pgflowrs/ and {dist_info}/: {stray}")
    unexpected_info = [
        n
        for n in names
        if n.startswith(dist_info + "/") and n.split("/", 1)[1] not in DIST_INFO_FILES
    ]
    if unexpected_info:
        fail(f"unexpected dist-info members: {unexpected_info}")
    for required in (
        "METADATA",
        "WHEEL",
        "RECORD",
        "licenses/LICENSE",
        "licenses/THIRD-PARTY-NOTICES.txt",
    ):
        if f"{dist_info}/{required}" not in contents:
            fail(f"wheel is missing {dist_info}/{required}")
    if (
        f"{dist_info}/WHEEL" in contents
        and f"Tag: py3-none-{platform_tag}\n"
        not in contents[f"{dist_info}/WHEEL"].decode().replace("\r\n", "\n")
    ):
        fail(f"WHEEL does not carry the tag py3-none-{platform_tag}")

    package_members = {n for n in names if n.startswith("pgflowrs/")}
    if expected is not None:
        expected_text = {n for n in expected if n not in ALLOWED_BINARIES}
        extra = sorted(
            n for n in package_members - set(ALLOWED_BINARIES) - expected_text
        )
        missing = sorted(expected_text - package_members)
        if extra or missing:
            fail(
                f"wheel package files differ from the tree: only in wheel {extra}, only in tree {missing}"
            )
        for name in sorted(expected_text & package_members):
            if contents[name] != expected[name]:
                fail(f"{name}: wheel bytes differ from the tree")

    for name, required in ALLOWED_BINARIES.items():
        if name in contents:
            check_elf_x86_64(name, contents[name])
        elif required:
            fail(f"required binary missing from wheel: {name}")
    for name, data in contents.items():
        if looks_binary(name, data) and name not in ALLOWED_BINARIES:
            fail(f"unexpected binary in wheel: {name}")

    record_name = f"{dist_info}/RECORD"
    if record_name in contents:
        rows = list(csv.reader(io.StringIO(contents[record_name].decode())))
        recorded = {row[0]: row[1] for row in rows if len(row) >= 2 and row[1]}
        for name, data in contents.items():
            if name == record_name:
                continue
            digest = (
                "sha256="
                + base64.urlsafe_b64encode(hashlib.sha256(data).digest())
                .rstrip(b"=")
                .decode()
            )
            if recorded.get(name) != digest:
                fail(f"RECORD does not match the bytes of {name}")
        if set(recorded) - set(contents):
            fail(
                f"RECORD lists files not in the wheel: {sorted(set(recorded) - set(contents))}"
            )

    metadata = contents.get(f"{dist_info}/METADATA", b"").decode()
    if f"\nVersion: {version}\n" not in "\n" + metadata:
        fail("METADATA Version does not match the release version")
    requires = re.findall(r"^Requires-Dist: (.*)$", metadata, re.MULTILINE)
    runtime = [r for r in requires if "extra ==" not in r]
    if runtime:
        fail(f"wheel declares runtime dependencies (must be none): {runtime}")
    if any('extra == "fast"' not in r and "extra == 'fast'" not in r for r in requires):
        fail(f"Requires-Dist names an extra other than 'fast': {requires}")
    if len(errors) == before:
        present = [n for n in ALLOWED_BINARIES if n in contents]
        ok(f"{path.name}: {len(names)} files, binaries {present}")


def check_sdist(path: Path, version: str, contents: dict[str, bytes]) -> None:
    before = len(errors)
    for relative, data in contents.items():
        allowed = relative in SDIST_ROOT_FILES or (
            relative.startswith("src/pgflowrs/")
            and relative.endswith((".py", "/py.typed"))
        )
        if not allowed:
            fail(f"sdist member not on the allowlist: {relative}")
        if looks_binary(relative, data):
            fail(f"binary in sdist: {relative}")
    for required in (
        "PKG-INFO",
        "pyproject.toml",
        "README.md",
        "LICENSE",
        "THIRD-PARTY-NOTICES.txt",
    ):
        if required not in contents:
            fail(f"sdist is missing {required}")
    if len(errors) == before:
        ok(f"{path.name}: {len(contents)} files, allowlisted, no binaries")


def compare(label: str, left: bytes | None, right: bytes | None, what: str) -> None:
    if left is None or right is None:
        return
    if left != right:
        fail(f"{label}: {what} differ")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("dist", type=Path)
    parser.add_argument("--version")
    parser.add_argument("--platform-tag", default=DEFAULT_PLATFORM_TAG)
    parser.add_argument(
        "--package-dir",
        type=Path,
        help="pgflowrs/src/pgflowrs; omitted: skip the tree comparison",
    )
    parser.add_argument(
        "--engine-lib", type=Path, help="fresh libsqlahydrate.so from cargo"
    )
    parser.add_argument(
        "--native-lib", type=Path, help="fresh libpgflowrs_native.so from cargo"
    )
    parser.add_argument(
        "--license", type=Path, help="the LICENSE both archives must carry"
    )
    parser.add_argument(
        "--notices", type=Path, help="the freshly generated THIRD-PARTY-NOTICES.txt"
    )
    parser.add_argument(
        "--auditwheel-report", type=Path, help="saved output of `auditwheel show`"
    )
    args = parser.parse_args()

    wheels = sorted(args.dist.glob("*.whl"))
    sdists = sorted(args.dist.glob("*.tar.gz"))
    others = sorted(
        p.name
        for p in args.dist.iterdir()
        if p not in wheels and p not in sdists and p.name != ".gitignore"
    )
    if len(wheels) != 1 or len(sdists) != 1 or others:
        fail(
            f"{args.dist} must hold exactly one wheel and one sdist: wheels={wheels} sdists={sdists} other={others}"
        )
        return 1
    match = re.fullmatch(r"pgflowrs-(.+)\.tar\.gz", sdists[0].name)
    version = args.version or (match.group(1) if match else "")
    if not re.fullmatch(r"\d+(\.\d+)*([a-z]+\d+)?", version):
        fail(f"cannot determine a sane version from {sdists[0].name!r}")
        return 1

    wheel_files, problems = read_wheel(wheels[0])
    sdist_files, sdist_problems = read_sdist(sdists[0], f"pgflowrs-{version}/")
    for problem in problems + sdist_problems:
        fail(problem)

    expected = tree_files(args.package_dir) if args.package_dir else None
    check_wheel(wheels[0], version, args.platform_tag, wheel_files, expected)
    check_sdist(sdists[0], version, sdist_files)

    wheel_py = {
        n: d
        for n, d in wheel_files.items()
        if n.startswith("pgflowrs/") and n.endswith(".py")
    }
    sdist_py = {
        "pgflowrs/" + n[len("src/pgflowrs/") :]: d
        for n, d in sdist_files.items()
        if n.startswith("src/pgflowrs/") and n.endswith(".py")
    }
    if set(wheel_py) != set(sdist_py):
        fail(
            f"wheel and sdist .py files differ: {sorted(set(wheel_py) ^ set(sdist_py))}"
        )
    for name in sorted(set(wheel_py) & set(sdist_py)):
        compare(name, wheel_py[name], sdist_py[name], "wheel and sdist bytes")

    dist_info = f"pgflowrs-{version}.dist-info/licenses/"
    for name, expected_file in (
        ("LICENSE", args.license),
        ("THIRD-PARTY-NOTICES.txt", args.notices),
    ):
        wanted = expected_file.read_bytes() if expected_file else None
        if wanted is not None and not wanted.strip():
            fail(f"{expected_file} is empty")
        compare(
            f"wheel {name}",
            wheel_files.get(dist_info + name),
            wanted,
            "bytes and the expected file",
        )
        compare(
            f"sdist {name}",
            sdist_files.get(name),
            wanted,
            "bytes and the expected file",
        )
        compare(
            f"{name}",
            wheel_files.get(dist_info + name),
            sdist_files.get(name),
            "wheel and sdist copies",
        )
    if args.engine_lib:
        compare(
            "libsqlahydrate.so",
            wheel_files.get("pgflowrs/libsqlahydrate.so"),
            args.engine_lib.read_bytes(),
            "wheel and cargo output",
        )
    if args.native_lib and "pgflowrs/pgflowrs_native.abi3.so" in wheel_files:
        compare(
            "pgflowrs_native.abi3.so",
            wheel_files["pgflowrs/pgflowrs_native.abi3.so"],
            args.native_lib.read_bytes(),
            "wheel and cargo output",
        )

    if args.auditwheel_report:
        report = " ".join(args.auditwheel_report.read_text().split())
        found = re.search(
            r'is consistent with the following platform tag: "([^"]+)"', report
        )
        if not found or found.group(1) != args.platform_tag:
            fail(
                f"auditwheel show does not report platform tag {args.platform_tag}: {found.group(1) if found else report[:200]!r}"
            )
        else:
            ok(f"auditwheel show: {found.group(1)}")

    for path in (*wheels, *sdists):
        print(f"sha256 {hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
