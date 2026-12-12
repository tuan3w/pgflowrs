"""The fast JSON library, when there is a safe one.

orjson 3.13.0, the newest upstream release when this was written, has unfixed advisories in ``loads``
and ``dumps`` (PYSEC-2026-4403 to 4406: a key-hash collision that puts a value under another key, a read
of freed memory through a released memoryview, and heap overflows when a list or nested arrays are
written). pgflowrs gives it bound query parameters, row values and result envelopes, so:

1. ``meteorjson`` is used when it is installed. It is Trail of Bits' drop-in fork of orjson 3.13.0 with
   fixes for these problems (https://github.com/trailofbits/meteorjson), a temporary project they
   maintain until 2027-05-31. ``pip install "pgflowrs[fast]"`` installs it.
2. Otherwise upstream ``orjson`` is used only when its version is newer than ``AFFECTED_THROUGH``, which
   no release is today.
3. Otherwise nothing is used: the standard library ``json`` and the engine's own decoders do the same
   work, only slower.

Nothing to configure. When a newer upstream orjson appears, read its advisories: if it still has one of
the four open, raise ``AFFECTED_THROUGH`` to it.
"""

import re
from types import ModuleType

AFFECTED_THROUGH = (3, 13, 0)


def is_newer_than_affected(version: str) -> bool:
    """Whether an upstream orjson ``version`` ("3.13.1") is newer than the newest release with open
    advisories. A version this cannot read counts as affected."""
    match = re.match(r"(\d+)\.(\d+)\.(\d+)", version)
    return match is not None and tuple(map(int, match.groups())) > AFFECTED_THROUGH


def _load() -> ModuleType | None:
    try:
        import meteorjson
    except ImportError:
        pass
    else:
        return meteorjson
    try:
        import orjson
    except ImportError:
        return None
    return orjson if is_newer_than_affected(orjson.__version__) else None


orjson: ModuleType | None = _load()
