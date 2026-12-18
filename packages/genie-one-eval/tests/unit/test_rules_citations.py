"""Which citation kinds name a source, and which name a stable asset (parity P1 2).

Two questions, two answers, one home (`genie_one_eval.rules.citations`): the view's Cited lists only citations
that name a source the answer used, and consistency compares only citations whose IDs name a stable asset.
"""

from __future__ import annotations

from pathlib import Path

from .contract_yaml import load_yaml
from genie_one_eval.attribution import combine
from genie_one_eval.rules.citations import (
    CITATION_KINDS,
    SOURCE_CITATION_KINDS,
    STABLE_CITATION_KINDS,
    UNSTABLE_CITATION_KINDS,
    fixture_text,
    names_a_source,
)

ROOT = Path(__file__).resolve().parents[4]
FIXTURE = ROOT / "frontend" / "src" / "lib" / "g1e-citations.fixture.json"
OBSERVATION = ROOT / "contracts" / "package" / "observation.yaml"


def _contract_kinds() -> set[str]:
    def walk(node):
        if isinstance(node, dict):
            if node.get("enum") and "query_result" in node["enum"]:
                yield set(node["enum"])
            for value in node.values():
                yield from walk(value)
        elif isinstance(node, list):
            for value in node:
                yield from walk(value)

    found = list(walk(load_yaml(OBSERVATION)))
    assert found, "the observation contract lists the citation kinds"
    return found[0]


def test_rules_citations_kinds_are_the_observation_contracts():
    assert set(CITATION_KINDS) == _contract_kinds()


def test_rules_citations_a_step_type_never_names_a_source():
    """Parity principle: "Query Result" is Genie One's step, not a source (from package/diagnosis 1.19): a knowledge
    snippet is one."""
    for kind in ("query_result", "conversation", "unknown"):
        assert not names_a_source(kind), kind
    for kind in ("agent", "table_or_metric_view", "page", "web", "dashboard", "snippet"):
        assert names_a_source(kind), kind


def test_rules_citations_an_unlisted_kind_fails_closed():
    assert not names_a_source("tool_call") and not names_a_source("") and not names_a_source("Agent")


def test_rules_citations_stable_and_unstable_split_the_kinds():
    """Stable kinds are compared for consistency; the unstable ones never make repeats disagree."""
    assert STABLE_CITATION_KINDS | UNSTABLE_CITATION_KINDS == set(CITATION_KINDS)
    assert not STABLE_CITATION_KINDS & UNSTABLE_CITATION_KINDS
    assert UNSTABLE_CITATION_KINDS == {"query_result", "snippet", "conversation"}
    # A snippet names a source but stays unstable; every other source kind is stable.
    assert SOURCE_CITATION_KINDS - {"snippet"} <= STABLE_CITATION_KINDS


def test_rules_citations_consistency_reads_the_one_rule():
    assert combine.UNSTABLE_CITATION_KINDS is UNSTABLE_CITATION_KINDS


def test_rules_citations_the_frontend_fixture_is_the_rules_output():
    """`frontend/src/lib/genie-one-eval.ts`'s namesASource is proven against this file."""
    assert FIXTURE.read_text() == fixture_text(), "regenerate it with the command in genie_one_eval.rules.citations"
