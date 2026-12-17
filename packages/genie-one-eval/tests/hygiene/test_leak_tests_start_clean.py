"""Every leak test through the real SDK starts with the diagnostics off (operating manual, Core safety).

Importing ``pipeline`` turns withholding on for the whole process, so a leak test that didn't undo it would pass
with its own read's ``install()`` deleted: three plants went uncaught that way (daily item 11)."""

import ast
from pathlib import Path

UNIT = Path(__file__).resolve().parents[1] / "unit"


def leak_tests_without_the_fixture(paths) -> list[str]:
    missing = []
    for path in paths:
        for node in ast.walk(ast.parse(path.read_text())):
            leak_test = isinstance(node, ast.FunctionDef) and node.name.startswith("test_") \
                and "through_the_real_sdk" in node.name
            if leak_test and "diagnostics_off" not in {a.arg for a in node.args.args}:
                missing.append(f"{path.name}::{node.name}")
    return missing


def test_every_real_sdk_leak_test_requests_diagnostics_off():
    paths = sorted(UNIT.glob("test_*.py"))
    found = [p for p in paths if "through_the_real_sdk" in p.read_text()]
    assert len(found) >= 3, "the leak tests weren't found: the check would pass on nothing"
    assert leak_tests_without_the_fixture(paths) == []


def test_a_leak_test_without_the_fixture_is_named(tmp_path):
    bad = tmp_path / "test_x.py"
    bad.write_text("def test_x_reads_leak_nothing_through_the_real_sdk(transport, capfd):\n    pass\n")
    good = tmp_path / "test_y.py"
    good.write_text("def test_y_reads_leak_nothing_through_the_real_sdk(diagnostics_off, transport):\n    pass\n")
    assert leak_tests_without_the_fixture([bad, good]) == ["test_x.py::test_x_reads_leak_nothing_through_the_real_sdk"]
