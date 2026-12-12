"""The dialect entry points of an installed pgflowrs load the right dialect classes."""

from importlib import metadata

import pytest

pytest.importorskip("sqlalchemy")


def _installed() -> bool:
    try:
        metadata.distribution("pgflowrs")
    except metadata.PackageNotFoundError:
        return False
    return True


@pytest.mark.skipif(
    not _installed(), reason="pgflowrs is not installed (running from source)"
)
@pytest.mark.parametrize(
    ("name", "is_async"),
    [("postgresql.pgflowrs", False), ("postgresql.pgflowrs_async", True)],
)
def test_entry_point_loads_the_matching_dialect(name: str, is_async: bool) -> None:
    (entry,) = [
        e for e in metadata.entry_points(group="sqlalchemy.dialects") if e.name == name
    ]
    dialect = entry.load()
    assert dialect.is_async is is_async
