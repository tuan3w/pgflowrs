"""Shared plumbing of the QA suites (properties, differential, chaos).

Hypothesis profiles (select with ``HYPOTHESIS_PROFILE``):

``default``    50 examples, random seed each run, no example database
``ci``         30 examples, derandomized (same examples every run)
``mutation``   20 examples, derandomized: a mutation run needs a deterministic
               verdict per mutant, and must stay fast
``thorough``   2000 examples, random seed

``run`` drives a coroutine on a private loop with a hard timeout, so a hang is a
failure instead of a stuck process.
"""

from __future__ import annotations

import asyncio
import os

from hypothesis import HealthCheck, settings

_COMMON = {
    "deadline": None,
    "suppress_health_check": list(HealthCheck),
    "database": None,
    "print_blob": True,
}
settings.register_profile("default", max_examples=50, **_COMMON)
settings.register_profile("ci", max_examples=30, derandomize=True, **_COMMON)
settings.register_profile("mutation", max_examples=20, derandomize=True, **_COMMON)
settings.register_profile("thorough", max_examples=2000, **_COMMON)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))


def run(coro, timeout: float = 60.0):
    """Run ``coro`` to completion on a new event loop; fail after ``timeout``."""

    async def bounded():
        return await asyncio.wait_for(coro, timeout)

    return asyncio.run(bounded())


def make_loop(kind: str) -> asyncio.AbstractEventLoop:
    """A new event loop of ``kind``: ``asyncio`` or ``uvloop``."""
    if kind == "uvloop":
        import uvloop

        return uvloop.new_event_loop()
    return asyncio.new_event_loop()
