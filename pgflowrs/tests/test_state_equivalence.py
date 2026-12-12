"""Entity state after FastAsyncSession reads equals the stock AsyncSession's, scenario by scenario
(state dict order, identity key, load path, committed state, expiry, identity map, events)."""

import os
import subprocess
import sys


def test_state_equivalence_scenarios():
    here = os.path.dirname(os.path.abspath(__file__))
    p = subprocess.run(
        [sys.executable, os.path.join(here, "state_diff_scenarios.py")],
        capture_output=True,
        text=True,
        timeout=600,
        env=dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path)),
    )
    assert p.returncode == 0, p.stdout[-3000:] + p.stderr[-2000:]
    assert "mismatches 0" in p.stdout
