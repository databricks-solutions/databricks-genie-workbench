"""The walk's display rule is the TS table's: its Python port reads `genie-one-eval-display.fixture.json` and agrees
with it on every case ("A display guard"). One source of patterns: the fixture, which a TS test keeps
equal to the table in `frontend/src/lib/genie-one-eval-display.ts`.
"""

import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
FIXTURE = ROOT / "frontend" / "src" / "lib" / "genie-one-eval-display.fixture.json"
_PATH = ROOT / "tests" / "e2e" / "g1e" / "browser" / "display_rules.py"
_spec = importlib.util.spec_from_file_location("display_rules", _PATH)
dr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dr)

CASES = json.loads(FIXTURE.read_text(encoding="utf-8"))["cases"]


def test_wi_m21_the_port_reads_the_fixture_the_table_generates():
    assert dr.FIXTURE.resolve() == FIXTURE.resolve()
    assert len(CASES) >= 30


@pytest.mark.parametrize("case", CASES, ids=[c["text"][:40] or "<empty>" for c in CASES])
def test_wi_m21_the_port_names_the_same_rules_as_the_table_on_each_case(case):
    assert dr.display_rule_names(case["text"]) == case["rules"]


def test_wi_m21_the_port_reports_every_match_on_a_line():
    problems = dr.display_problems("Run 1234567890 and 2345678901 on main.demo.one, main.demo.two")
    for expected in ["a long number: 1234567890", "a long number: 2345678901",
                     "a three-part path: main.demo.one", "a three-part path: main.demo.two"]:
        assert expected in problems


def test_wi_m21_a_contradictory_pair_is_named_when_both_texts_share_the_text():
    pairs = json.loads(FIXTURE.read_text(encoding="utf-8"))["pairs"]
    for a, b in pairs:
        assert "contradictory copy" in dr.display_rule_names(f"{a}\n{b}")
    assert "contradictory copy" not in dr.display_rule_names("Setup needed")


def test_wi_m21_the_port_compiles_the_fixture_patterns_unchanged():
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    rules = dr.rules(fixture)
    assert [name for name, _ in rules] == [r["name"] for r in fixture["rules"]]
    assert [pattern.pattern for _, pattern in rules] == [r["pattern"] for r in fixture["rules"]]
