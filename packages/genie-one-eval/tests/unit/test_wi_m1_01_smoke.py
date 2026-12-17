"""The package imports and carries its static version."""

import tomllib
from pathlib import Path

import genie_one_eval

PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"


def test_wi_m1_01_imports_with_static_version():
    assert genie_one_eval.__version__ == "0.1.0"


def test_wi_m1_01_dependencies_are_exact_pins():
    deps = tomllib.loads(PYPROJECT.read_text())["project"]["dependencies"]
    assert deps, "the package declares its dependencies"
    for dep in deps:
        assert "==" in dep and not any(op in dep for op in (">", "<", "~", "^", "*")), dep
    assert "mlflow[databricks]==3.17.2" in deps
