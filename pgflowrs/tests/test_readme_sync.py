"""The package README (the PyPI page) is generated from the root README: they must not drift apart again."""

from __future__ import annotations

import importlib.util
import pathlib

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "tools" / "sync_readme.py"

pytestmark = pytest.mark.skipif(
    not SCRIPT.exists() or not (ROOT / "README.md").exists(),
    reason="not a checkout of the repository",
)


def _load():
    spec = importlib.util.spec_from_file_location("sync_readme", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_package_readme_is_what_the_root_readme_produces() -> None:
    sync = _load()
    assert (ROOT / "pgflowrs" / "README.md").read_text(
        encoding="utf-8"
    ) == sync.generated(), "run: python tools/sync_readme.py"


def test_relative_links_become_absolute_and_the_rest_is_left_alone() -> None:
    sync = _load()
    text = '[a](docs/x.md) [b](./SECURITY.md#top) [c](https://example.com/p) [d](#anchor) [e](mailto:a@b.c)\n![img](docs/pic.png)\n[t](docs/x.md "title")\n```\n[code](docs/not-a-link.md)\n```'
    out = sync.absolute(text).split("\n")
    assert out[0] == (
        f"[a]({sync.BASE}docs/x.md) [b]({sync.BASE}SECURITY.md#top) [c](https://example.com/p) [d](#anchor) [e](mailto:a@b.c)"
    )
    assert out[1] == f"![img]({sync.RAW}docs/pic.png)"
    assert out[2] == f'[t]({sync.BASE}docs/x.md "title")'
    assert out[4] == "[code](docs/not-a-link.md)"
