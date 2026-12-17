"""WI-M2-20 AC-30: the benchmark corpus, the one list of secrets (recommendation.yaml 1.3
``benchmark_corpus``, ``gate.normalize``). Synthetic questions, results and answers only."""

from __future__ import annotations

import ast
import dataclasses
import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

import genie_one_eval
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.recommend import corpus as corpus_module
from genie_one_eval.recommend.corpus import BenchmarkCorpus, CorpusUnavailable, build_corpus
from genie_one_eval.recommend.firewall import canonical_number, normalize
from genie_one_eval.scorers.exact import ReferenceResult

from . import guardkit as kit

CONTRACT = Path(__file__).resolve().parents[4] / "contracts/package/recommendation.yaml"
PACKAGE = Path(genie_one_eval.__file__).resolve().parent
RUN = "00000000-0000-4000-8000-0000000000c8"
T0 = dt.datetime(2026, 11, 1, 12, 0, tzinfo=dt.timezone.utc)
QUESTION = "How much net revenue did the northern stores book in October?"


def contract() -> dict:
    return load_yaml(CONTRACT)


SQL = "SELECT SUM(net_revenue) FROM main.sales.orders WHERE region = 'North' AND month = 10"


def q(text: str = QUESTION, facts=("Net revenue was **1,234.5** in October",), qid: str = "q-1",
      sql: str | None = SQL) -> Question:
    return Question(id=qid, question=text, expected_facts=list(facts), reference_sql=sql)


def obs(rows=(("EMEA", 12.5, True, None),), answer: str | None = "Net revenue was 99. The north led!",
        qid: str = "q-1") -> Observation:
    result = QueryResult(item_id="i1", columns=[Column(name=f"c{i}") for i in range(len(rows[0]) if rows else 0)],
                         row_count=len(rows), rows_sample=[list(r) for r in rows], rows_hash="h")
    return Observation(run_id=RUN, question_id=qid, repeat=1, identity="app", status="completed", asked_at=T0,
                       polls=1, final_answer=answer, result=[result])


def ref(rows=(("Northern Stores", 7),)) -> ReferenceResult:
    return ReferenceResult(columns=[{"name": "a"}, {"name": "b"}], rows=[list(r) for r in rows])


def build(questions=None, observations=None, references=None) -> BenchmarkCorpus:
    return build_corpus(questions if questions is not None else [q()],
                        observations if observations is not None else [obs()],
                        references if references is not None else {"q-1": ref()})


def test_wi_m2_20_corpus_counts_every_kind_of_the_contract_and_nothing_else():
    kinds = [e["kind"] for e in contract()["benchmark_corpus"]["entries"]]
    assert list(corpus_module.KINDS) == kinds
    c = build()
    assert set(c.counts) == set(kinds)
    assert all(c.counts[k] >= 1 for k in kinds), c.counts
    # nothing else holds values; recommendation 1.11 adds the fact_value numbers and their rounded forms
    assert [f.name for f in dataclasses.fields(BenchmarkCorpus)] == ["texts", "numbers", "counts", "fact_numbers", "rounded"]


def test_wi_m2_20_corpus_holds_each_entry_kind_folded_and_canonical():
    c = build()
    assert normalize(QUESTION) in c.texts  # question_text, whole
    assert "net revenue was 1 234 5 in october" in c.texts  # expected_fact, whole
    assert Decimal("1234.5") in c.numbers  # fact_value: the fact's headline value
    assert "northern stores" in c.texts and Decimal(7) in c.numbers  # reference_value
    assert "emea" in c.texts and Decimal("12.5") in c.numbers and "true" in c.texts  # result_value
    assert "net revenue was 99" in c.texts and "the north led" in c.texts  # answer_sentence, each
    assert c.counts["answer_sentence"] == 2 and c.counts["question_text"] == 1


def test_wi_m2_20_q12_corpus_reads_every_fact_number_and_the_reference_sql():
    c = build(questions=[q(facts=("Orders were about 3.9 million, 12k of them late",))])
    assert {Decimal("3.9"), Decimal(12)} <= c.numbers  # unbolded, and a number before a letter
    assert normalize(SQL) in c.texts and c.counts["reference_sql"] == 1  # the reference SQL, whole
    empty = build(questions=[q(sql=""), q("Which region sold most?", qid="q-2", sql=None)])
    assert empty.counts["reference_sql"] == 0  # an empty or absent reference SQL is no entry


def test_wi_m2_20_corpus_folds_per_gate_normalize():
    c = build(observations=[obs(rows=(("ＥＭＥＡ  North_East!", "12.50"),))])
    assert "emea north east" in c.texts  # NFKC, casefold, non-word runs (underscore too) to one space
    assert Decimal("12.5") in c.numbers  # a numeric text cell is a number too, canonical
    assert canonical_number("+1.25e1") in c.numbers and canonical_number("12.500") in c.numbers


def test_wi_m2_20_corpus_reads_every_result_sample_and_every_reference():
    hand_off = obs(rows=(("APAC", 3),), answer=None, qid="q-2")
    c = build(questions=[q(), q("Which region sold most?", facts=(), qid="q-2")],
              observations=[obs(), hand_off], references={"q-1": ref(), "q-2": None})
    assert {"apac", "emea", "northern stores"} <= c.texts and {Decimal(3), Decimal(7)} <= c.numbers
    assert normalize("Which region sold most?") in c.texts


def test_wi_m2_20_corpus_counts_distinct_entries():
    c = build(observations=[obs(rows=(("EMEA", 1), ("EMEA", 1), ("emea", 1.0)))])
    assert c.counts["result_value"] == 2  # "emea" and 1


@pytest.mark.parametrize("questions", [[], [q("??? !")]], ids=["no questions", "a question that folds to nothing"])
def test_wi_m2_20_corpus_without_question_text_is_unavailable(questions):
    with pytest.raises(CorpusUnavailable) as e:
        build(questions=questions)
    assert e.value.args[0] == "no_question_text"


UNSUPPORTED = [dt.date(2026, 1, 1), dt.datetime(2026, 1, 1), b"x", ["a"], {"a": 1}, Decimal("1.5"),
               float("nan"), float("inf"), object()]


@pytest.mark.parametrize("cell", UNSUPPORTED, ids=lambda c: type(c).__name__ + repr(c)[:12])
@pytest.mark.parametrize("where", ["result", "reference"])
def test_wi_m2_20_a_cell_it_cant_compare_makes_the_corpus_unavailable(cell, where):
    observations = [obs(rows=(("EMEA", cell),))] if where == "result" else None
    references = {"q-1": ref(rows=(("x", cell),))} if where == "reference" else None
    with pytest.raises(CorpusUnavailable) as e:
        build(observations=observations, references=references)
    assert e.value.args[0] == "unsupported_value_type"


def test_wi_m2_20_handled_cells_build_the_corpus():  # the control of the cell types
    c = build(observations=[obs(rows=(("EMEA", 12.5, True, None, 3, -0.25, "  "),))])
    assert {Decimal(3), Decimal("0.25"), Decimal("12.5")} <= c.numbers


def test_wi_m2_20_a_read_that_fails_makes_the_corpus_unavailable():
    def broken():
        yield obs()
        raise OSError("the store went away")

    with pytest.raises(CorpusUnavailable) as e:
        build(observations=broken())
    assert e.value.args[0] == "read_failed"
    with pytest.raises(CorpusUnavailable) as e:
        build(references={"q-1": object()})
    assert e.value.args[0] == "read_failed"


def test_wi_m2_20_corpus_unavailable_reasons_are_the_interfaces():
    assert corpus_module.REASONS == ("no_question_text", "unsupported_value_type", "read_failed")


# --- the layering rule: only recommend/corpus.py builds the list of secrets --------------------

CORPUS_MODULE = "recommend/corpus.py"
# Only recommend/corpus.py builds the list. pipeline.firewall_corpus is grade's one call of
# build_corpus (it builds nothing itself) and _read_the_run its one caller. leak_check's Benchmark
# stays until architect retires leak_check.py.
LEGACY_DEFINITIONS = frozenset({
    ("pipeline.py", "firewall_corpus"),  # delegates to corpus.build_corpus
    ("recommend/leak_check.py", "Benchmark.from_corpus"),  # architect retires leak_check.py
})
LEGACY_CALLS = frozenset({
    ("pipeline.py", "_read_the_run"),  # calls firewall_corpus, i.e. build_corpus
})
BUILDERS = frozenset({"BenchmarkCorpus", "Corpus", "from_cells", "from_corpus", "corpus_for", "firewall_corpus"})


def _called(node: ast.AST) -> str | None:
    if isinstance(node, ast.Call):
        f = node.func
        return f.id if isinstance(f, ast.Name) else f.attr if isinstance(f, ast.Attribute) else None
    return None


def corpus_findings(module: str, tree: ast.AST) -> list[str]:
    """A definition named for a corpus, or a call that builds one, outside corpus.py."""
    if module == CORPUS_MODULE:
        return []
    out = []
    for node, where in kit.sites(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            site = node.name if isinstance(node, ast.ClassDef) and where == "<module>" else where
            if "corpus" in node.name.casefold() and (module, site) not in LEGACY_DEFINITIONS:
                out.append(f"{module}:{node.lineno}: defines {node.name} in {where}")
        if (name := _called(node)) in BUILDERS and (module, where) not in LEGACY_CALLS:
            out.append(f"{module}:{node.lineno}: builds a corpus with {name} in {where}")
    return out


def scan_layering(root: Path) -> list[str]:
    out = []
    for path in sorted(root.rglob("*.py")):
        module = path.relative_to(root).as_posix()
        out += corpus_findings(module, ast.parse(path.read_text(), filename=module))
    return out


def test_wi_m2_20_no_module_but_corpus_py_builds_the_list_of_secrets():
    assert scan_layering(PACKAGE) == []


LAYERING_PLANTS = [
    ("scorers/exact.py", "def secret_corpus(rows):\n    return {str(c) for r in rows for c in r}\n"),
    ("recommend/brief.py", "class LocalCorpus:\n    pass\n"),
    ("recommend/__init__.py", "def go(q, o, r):\n    return BenchmarkCorpus(texts=frozenset(), numbers=frozenset(), counts={})\n"),
    ("recommend/levers/__init__.py", "def go(q, o):\n    return firewall.corpus_for(q, o)\n"),
    ("recommend/firewall.py", "def gate_corpus(q):\n    return Corpus.from_cells(q, (), ())\n"),
]


@pytest.mark.parametrize("module,source", LAYERING_PLANTS, ids=[m for m, _ in LAYERING_PLANTS])
def test_wi_m2_20_each_corpus_builder_outside_corpus_py_is_a_finding(module, source):
    assert corpus_findings(module, ast.parse(source)) != []


def test_wi_m2_20_corpus_py_itself_is_not_a_finding():  # the rule's control
    assert corpus_findings(CORPUS_MODULE, ast.parse((PACKAGE / CORPUS_MODULE).read_text())) == []
