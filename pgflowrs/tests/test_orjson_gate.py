"""Which fast JSON library pgflowrs uses (see pgflowrs/_orjson.py).

meteorjson (Trail of Bits' patched fork) when installed; upstream orjson only when it is newer than the
releases with open advisories (PYSEC-2026-4403 to 4406); otherwise none. The choice is made at import,
so the cases that need it import pgflowrs in a fresh interpreter, with stub modules that shadow the real
libraries so the result does not depend on what is installed. A regression here puts bound parameters
and result values back in front of orjson's unfixed advisories.
"""

import importlib.util
import os
import subprocess
import sys

import pytest

from pgflowrs._orjson import AFFECTED_THROUGH, is_newer_than_affected

PROBE = """
import pgflowrs, pgflowrs.dbapi as dbapi, pgflowrs.prepared as prepared, pgflowrs.orm.writer as writer
print(dbapi._orjson_loads is not None, prepared._orjson_dumps is not None, writer._orjson is not None)
"""
ABSENT = "raise ImportError('not installed')\n"


def _stub(version: str) -> str:
    return f'__version__ = "{version}"\ndef loads(raw): raise NotImplementedError\ndef dumps(value, default=None): raise NotImplementedError\n'


def _probe(tmp_path, *, meteorjson: str = ABSENT, orjson: str = ABSENT) -> list[str]:
    (tmp_path / "meteorjson.py").write_text(meteorjson)
    (tmp_path / "orjson.py").write_text(orjson)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(tmp_path), env.get("PYTHONPATH", "")])
    )
    done = subprocess.run(
        [sys.executable, "-c", PROBE],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return done.stdout.split()


ON, OFF = ["True"] * 3, ["False"] * 3


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        ("3.13.0", False),  # the newest upstream release with open advisories
        ("3.12.0", False),
        ("3.8.9", False),
        ("2.0.10", False),
        ("3.13.0rc1", False),  # read as 3.13.0
        ("3.13.1", True),
        ("3.14.0", True),
        ("4.0.0", True),
        ("3.13", False),  # not a release number this can read
        ("", False),
        ("unknown", False),
    ],
)
def test_the_upstream_version_gate(version: str, expected: bool) -> None:
    assert is_newer_than_affected(version) is expected


def test_the_gate_boundary_is_the_newest_affected_release() -> None:
    major, minor, patch = AFFECTED_THROUGH
    assert not is_newer_than_affected(f"{major}.{minor}.{patch}")
    assert is_newer_than_affected(f"{major}.{minor}.{patch + 1}")


def test_nothing_installed_leaves_every_fast_path_off(tmp_path) -> None:
    assert _probe(tmp_path) == OFF


def test_upstream_orjson_with_open_advisories_is_never_used(tmp_path) -> None:
    assert _probe(tmp_path, orjson=_stub("3.13.0")) == OFF
    assert _probe(tmp_path, orjson=_stub("3.11.8")) == OFF


def test_a_newer_upstream_orjson_switches_on_by_itself(tmp_path) -> None:
    assert _probe(tmp_path, orjson=_stub("3.13.1")) == ON


def test_meteorjson_is_used_when_installed(tmp_path) -> None:
    assert _probe(tmp_path, meteorjson=_stub("3.13.0")) == ON


def test_meteorjson_wins_over_an_affected_orjson(tmp_path) -> None:
    assert _probe(tmp_path, meteorjson=_stub("3.13.0"), orjson=_stub("3.13.0")) == ON


@pytest.mark.skipif(
    importlib.util.find_spec("meteorjson") is None,
    reason="the fast extra is not installed",
)
def test_the_installed_meteorjson_is_what_pgflowrs_uses() -> None:
    import meteorjson

    from pgflowrs import dbapi, prepared
    from pgflowrs.orm import writer

    assert dbapi._orjson_loads is meteorjson.loads
    assert prepared._orjson_dumps is meteorjson.dumps
    assert writer._orjson is meteorjson
