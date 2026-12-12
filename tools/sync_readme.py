"""Write ``pgflowrs/README.md`` (the PyPI long description) from the root ``README.md``.

There is one README. The package needs its own copy because ``pgflowrs/pyproject.toml`` reads ``README.md`` from its own directory, and PyPI does not resolve
relative links, so every relative link of the root README becomes an absolute one on GitHub.

    python tools/sync_readme.py            # write pgflowrs/README.md
    python tools/sync_readme.py --check    # exit 1 when pgflowrs/README.md is not what the root README produces
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
BASE = "https://github.com/tuan3w/pgflowrs/blob/main/"
RAW = "https://raw.githubusercontent.com/tuan3w/pgflowrs/main/"
# [text](target) and ![alt](target); a target that is a scheme, an anchor or an absolute path is left as it is
_LINK = re.compile(r"(!?)\[([^\]]*)\]\(([^)\s]+)((?:\s+\"[^\"]*\")?)\)")
_SKIP = re.compile(r"^(?:[a-z][a-z0-9+.-]*:|#|/)", re.IGNORECASE)
_FENCE = re.compile(r"^\s*(```|~~~)")


def absolute(markdown: str) -> str:
    """The same Markdown with every relative link target made absolute; fenced code is left alone."""
    out: list[str] = []
    fenced = False
    for line in markdown.split("\n"):
        if _FENCE.match(line):
            fenced = not fenced
        if not fenced:
            line = _LINK.sub(lambda m: _rewrite(m), line)
        out.append(line)
    return "\n".join(out)


def _rewrite(match: re.Match[str]) -> str:
    bang, text, target, title = match.groups()
    if _SKIP.match(target):
        return match.group(0)
    path = target.removeprefix("./")
    return f"{bang}[{text}]({(RAW if bang else BASE)}{path}{title})"


def generated(root: pathlib.Path = ROOT) -> str:
    return absolute((root / "README.md").read_text(encoding="utf-8"))


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    target = ROOT / "pgflowrs" / "README.md"
    want = generated()
    if args.check:
        if not target.exists() or target.read_text(encoding="utf-8") != want:
            print(
                "pgflowrs/README.md is out of date: run python tools/sync_readme.py",
                file=sys.stderr,
            )
            return 1
        return 0
    target.write_text(want, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
