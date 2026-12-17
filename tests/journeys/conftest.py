"""The MVP journeys' shared rig: the app's routes on the backend's fake warehouse and draft store, the
engine's job phases on its fake workspace, and one fake MLflow both sides read and write (the engine suite's), so a
record the app saves is the record the job reads. Nothing reaches a workspace.

Run: ``env -u G1E_JOB_ID uv run --frozen --extra dev pytest tests/journeys -q`` (not in the default testpaths).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

_ENGINE_TESTS = Path(__file__).resolve().parents[2] / "packages" / "genie-one-eval" / "tests"
if str(_ENGINE_TESTS) not in sys.path:
    sys.path.insert(0, str(_ENGINE_TESTS))  # the engine suite's fakes, as package ``unit``

os.environ.setdefault("MLFLOW_ENABLE_ASYNC_TRACE_LOGGING", "false")
os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")

from backend.tests._g1e_fakes import g1e  # noqa: E402,F401 - the app's rig, a fixture
from unit.conftest import _no_active_experiment_carried_over, _no_live_prompt_registry  # noqa: E402,F401 - autouse
