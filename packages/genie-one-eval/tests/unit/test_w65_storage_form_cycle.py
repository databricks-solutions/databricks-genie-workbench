"""Importing tracing.build first, in a fresh interpreter, must not fail on an import cycle (build -> gateway_join -> scorers ->
right_tool -> build). The storage form lives in a module that imports neither side."""

from __future__ import annotations

import subprocess
import sys


def _import_in_fresh_interpreter(module: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-c", f"import {module}"], capture_output=True, text=True, timeout=120, check=False)


def test_w65_the_trace_builder_imports_first_in_a_fresh_interpreter():
    result = _import_in_fresh_interpreter("genie_one_eval.tracing.build")
    assert result.returncode == 0, result.stderr[-600:]


def test_w65_the_right_tool_scorer_imports_first_in_a_fresh_interpreter():
    result = _import_in_fresh_interpreter("genie_one_eval.scorers.right_tool")
    assert result.returncode == 0, result.stderr[-600:]


def test_w65_the_storage_form_module_imports_neither_side():
    code = ("import sys; import genie_one_eval.tracing.storage_form; "
            "print(sorted(m for m in sys.modules if m.startswith('genie_one_eval')))")
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120, check=False)
    assert result.returncode == 0, result.stderr[-600:]
    assert "genie_one_eval.tracing.build" not in result.stdout and "genie_one_eval.scorers" not in result.stdout
