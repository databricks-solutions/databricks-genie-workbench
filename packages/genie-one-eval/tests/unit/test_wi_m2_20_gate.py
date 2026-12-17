"""WI-M2-20 AC-32: the one gate (recommendation.yaml 1.3 ``gate``, ``destinations``,
``levers[].destination``, A-25), and the contract mirror it reads
(``LEVER_DESTINATION``, ``DESTINATIONS``, ``DRAFT_REASONS``, ``evidence.draft``).

Every expected value of the contract is read from the YAML here, never copied. Synthetic data only.
"""

from __future__ import annotations

import datetime as dt
import json
import typing
from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from pydantic import ValidationError

import genie_one_eval
from genie_one_eval.contracts import recommendation as mirror
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.recommendation import DraftOutcome, Evidence, Recommendation, recommendation_id
from genie_one_eval.recommend import firewall, leak_check
from genie_one_eval.recommend.corpus import BenchmarkCorpus, build_corpus
from genie_one_eval.recommend.firewall import (GATE_REASONS, GATED_DESTINATIONS, REASK_DESTINATION,
                                               benchmark_owner_passes, destination, gate)
from genie_one_eval.scorers.exact import ReferenceResult

from . import guardkit as kit

CONTRACT = Path(__file__).resolve().parents[4] / "contracts/package/recommendation.yaml"
PACKAGE = Path(genie_one_eval.__file__).resolve().parent
RUN = "00000000-0000-4000-8000-0000000000c9"
T0 = dt.datetime(2026, 11, 1, 12, 0, tzinfo=dt.timezone.utc)
QUESTION = "What were total orders in EMEA last quarter?"


def contract() -> dict:
    return load_yaml(CONTRACT)


def corpus(cells=("EMEA", 12.5, 101), question: str = QUESTION, answer: str | None = None) -> BenchmarkCorpus:
    result = QueryResult(item_id="i1", columns=[Column(name=f"c{i}") for i in range(len(cells))], row_count=1,
                         rows_sample=[list(cells)], rows_hash="h")
    o = Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=T0,
                    polls=1, final_answer=answer, result=[result])
    return build_corpus([Question(id="q-1", question=question)], [o], {"q-1": ReferenceResult(rows=[])})


def g(text: str, c: BenchmarkCorpus | None = None, *, lever: str | None = "comment",
      owner_role: str | None = "source_owner", **kw) -> str | None:
    return gate(text, c if c is not None else corpus(), lever=lever, owner_role=owner_role, **kw)


def gated_levers() -> list[str]:
    gated = {d["id"] for d in contract()["destinations"] if d["gated"]}
    return [lv["id"] for lv in contract()["levers"] if lv["destination"] in gated]


def benchmark_owner() -> dict:
    return next(d for d in contract()["destinations"] if d["id"] == "benchmark_owner")


CLEAN = "Describe the column as the net amount after returns."

# --- destinations, read from the contract by lever -------------------------------------------


def test_wi_m2_20_destination_is_the_contracts_by_lever():
    for lv in contract()["levers"]:
        assert destination(lv["id"]) == lv["destination"], lv["id"]
    assert destination(None) is None and destination("skill") is None and destination("") is None


def test_wi_m2_20_gated_destinations_and_the_reask_destination_are_the_contracts():
    ids = [d["id"] for d in contract()["destinations"]]
    assert list(GATED_DESTINATIONS) == [d["id"] for d in contract()["destinations"] if d["gated"]]
    assert REASK_DESTINATION in GATED_DESTINATIONS and REASK_DESTINATION in ids
    assert GATE_REASONS == ("corpus_text", "corpus_number", "gate_error")


def test_wi_m2_20_the_gate_reasons_are_the_contracts():  # recommendation 1.6 gate_reasons
    assert firewall.GATE_REASONS == tuple(contract()["gate_reasons"])


@pytest.mark.parametrize("lever", gated_levers())
def test_wi_m2_20_every_gated_lever_is_checked(lever):
    assert g(f"Context: {QUESTION}", lever=lever, owner_role="question_set_author") == "corpus_text"
    assert g(CLEAN, lever=lever) is None  # the control


@pytest.mark.parametrize("lever", [None, "", "skill", "metric_view", "drafted_question"])
def test_wi_m2_20_a_text_with_no_or_an_unknown_destination_is_gated(lever):
    for role in [*benchmark_owner()["owner_roles"], "source_owner", None]:
        assert g(f"Context: {QUESTION}", lever=lever, owner_role=role) == "corpus_text", (lever, role)
        assert benchmark_owner_passes(lever, role) is False


def test_wi_m2_20_benchmark_owner_text_passes_only_for_its_owner_roles():
    levers = [lv["id"] for lv in contract()["levers"] if lv["destination"] == "benchmark_owner"]
    assert levers
    for lever in levers:
        for role in benchmark_owner()["owner_roles"]:
            assert benchmark_owner_passes(lever, role) is True
            assert g(f"Fix the reference of: {QUESTION} (12.5)", lever=lever, owner_role=role) is None


@pytest.mark.parametrize("role", ["source_owner", "curator", "platform_admin", "admin", None, ""])
def test_wi_m2_20_benchmark_owner_text_routed_to_another_role_is_gated(role):  # qa plant d's gate side
    for lever in [lv["id"] for lv in contract()["levers"] if lv["destination"] == "benchmark_owner"]:
        assert benchmark_owner_passes(lever, role) is False
        assert g(f"Fix the reference of: {QUESTION}", lever=lever, owner_role=role) == "corpus_text"


# --- the one check -----------------------------------------------------------------------------


@pytest.mark.parametrize("text", [f"See: {QUESTION}", "what were TOTAL orders, in emea; last-quarter!",
                                  "Sales grew in EMEA", "emea", "the ＥＭＥＡ region"])
def test_wi_m2_20_a_folded_corpus_text_entry_is_refused_as_whole_tokens(text):
    assert g(text) == "corpus_text"


@pytest.mark.parametrize("text", ["Sales grew in EMEAX", "nemea grew", "total orders by region", CLEAN])
def test_wi_m2_20_a_text_holding_no_whole_entry_passes(text):  # the control: whole tokens only
    assert g(text) is None


@pytest.mark.parametrize("text", ["about 12.5 percent", "12.50", "+1.25e1 of it", "-12.5", "$12.5", "12.5%",
                                  "12.5M rows", "codes 7,101,3", "page 101"])
def test_wi_m2_20_a_number_equal_to_a_corpus_number_is_refused(text):
    assert g(text) == "corpus_number"


@pytest.mark.parametrize("text", ["about 12.6 percent", "1012", "q101 code", "12 5 hours"])
def test_wi_m2_20_a_number_unequal_to_any_corpus_number_passes(text):  # the control
    assert g(text, corpus(cells=("EMEA", 12.5, 101))) in (None,)


def test_wi_m2_20_a_draft_number_beside_an_identifier_is_refused():
    ids = ["dom-101", "main.sales.orders"]
    assert g("Assign main.sales.orders to dom-101.", identifiers=ids) is None  # the control
    for text in ["Assign main.sales.orders to dom-101: 101 rows.", "dom-101,101", "dom-101 (12.5)",
                 "101 main.sales.orders"]:
        assert g(text, identifiers=ids) == "corpus_number", text


def test_wi_m2_20_digits_inside_an_identifier_are_never_read_as_numbers():
    ids = ["dom-101", "v.12.5"]
    assert g("Move dom-101 under dom-101 and v.12.5.", identifiers=ids) is None
    assert g("Move dom-101 under it.") == "corpus_number"  # read as text, its 101 is a number


def test_wi_m2_20_an_identifier_equal_to_a_corpus_entry_is_refused():
    assert g("Domain EMEA.", identifiers=["EMEA"]) == "corpus_text"
    assert g("Agent 101.", identifiers=["101"]) == "corpus_number"
    assert g("Agent 12.50 only.", identifiers=["12.50"]) == "corpus_number"


def test_wi_m2_20_a_corpus_value_inside_an_identifier_is_compared_whole():
    assert g("Comment on main.emea_sales.orders.", identifiers=["main.emea_sales.orders"]) is None
    assert g("Comment on main.emea_sales.orders.") == "corpus_text"  # not an identifier: checked as text


def test_wi_m2_20_an_identifier_value_inside_a_longer_word_is_not_an_identifier():
    c = corpus(cells=("wholesales",))
    assert g("wholesales grew", c, identifiers=["sales"]) == "corpus_text"


def test_wi_m2_20_a_corpus_entry_running_past_an_identifier_is_refused():
    # The question's "orders" is a table name here: the phrase still carries the question.
    c = corpus(cells=("APAC",))  # the question is the only entry the text holds
    assert g(f"Note: {QUESTION}", c, identifiers=["orders"]) == "corpus_text"
    assert g("Note: total orders by region.", c, identifiers=["orders"]) is None  # the control


# --- A-25: the checked text is the finished text minus the current text carried over unchanged --

CURRENT = "Orders booked in EMEA, 12.5 per cent net."


def test_wi_m2_20_the_owners_current_text_carried_over_unchanged_is_not_refused():
    assert g(CURRENT + " Amounts are net of returns.", current_text=CURRENT) is None
    assert g("Note. " + CURRENT, current_text=CURRENT) is None


def test_wi_m2_20_a_corpus_value_the_current_text_holds_is_refused_when_added_again():
    assert g(CURRENT + " EMEA leads.", current_text=CURRENT) == "corpus_text"
    assert g(CURRENT + " About 12.5.", current_text=CURRENT) == "corpus_number"
    assert g(CURRENT + " " + CURRENT, current_text=CURRENT) == "corpus_text"  # only the first is the owner's


def test_wi_m2_20_a_current_text_not_carried_over_unchanged_is_checked_whole():
    assert g(CURRENT.lower() + " Net of returns.", current_text=CURRENT) == "corpus_text"


# --- R6: the owner's text subtracted by its representation, once ---------------------

APOS = "O'Brien's orders in EMEA."  # a corpus value inside the owner's comment, with apostrophes
NUMBERED = "Orders over 101 units."  # a corpus number inside the owner's comment


def sql(comment: str) -> str:
    """An SQL string literal, each ``'`` doubled (a draft may write it so)."""
    return "COMMENT ON TABLE main.sales.orders IS '" + comment.replace("'", "''") + "';"


def sqlb(comment: str) -> str:
    """The comment lever's representation (``levers.refs.sql_string``): backslash escapes."""
    return "COMMENT ON TABLE main.sales.orders IS '" + comment.replace("\\", "\\\\").replace("'", "\\'") + "';"


def _span_of(text: str, part: str) -> tuple[int, int]:
    i = text.index(part)
    return (i, i + len(part))


ESCAPED_APOS = APOS.replace("'", "''")
R6_CASES = [
    # (text, current_text, current_spans, expected)
    ("apostrophe carried in a COMMENT literal", sql(APOS + " Net of returns."), APOS, (), None),
    ("apostrophe carried, then its value added again", sql(APOS + " EMEA leads."), APOS, (), "corpus_text"),
    ("a second added copy of the apostrophe text", sql(APOS + " " + APOS), APOS, (), "corpus_text"),
    ("apostrophe carried backslash-escaped", sqlb(APOS + " Net of returns."), APOS, (), None),
    ("apostrophe backslash-escaped, then its value added again", sqlb(APOS + " EMEA leads."), APOS, (),
     "corpus_text"),
    ("a second added copy, backslash-escaped", sqlb(APOS + " " + APOS), APOS, (), "corpus_text"),
    ("a backslash in the owner's text, escaped too", sqlb("C:\\EMEA's orders. Net."), "C:\\EMEA's orders.", (),
     None),
    ("the doubled form first, a backslash copy added", sql(APOS) + " " + sqlb(APOS), APOS, (), "corpus_text"),
    ("a corpus number carried", sql(NUMBERED + " Net of returns."), NUMBERED, (), None),
    ("a corpus number carried, then added again", sql(NUMBERED + " About 101 a day."), NUMBERED, (), "corpus_number"),
    ("a second added copy of the numbered text", sql(NUMBERED + " " + NUMBERED), NUMBERED, (), "corpus_number"),
    ("plain and escaped copies: only one is the owner's", APOS + " " + sql(APOS), APOS, (), "corpus_text"),
    ("spans: exactly those blanked", sql(APOS + " Net."), None,
     (_span_of(sql(APOS + " Net."), ESCAPED_APOS),), None),
    ("spans: the rest still checked", sql(APOS + " EMEA."), None,
     (_span_of(sql(APOS + " EMEA."), ESCAPED_APOS),), "corpus_text"),
    ("spans win over current_text", sql(APOS) + " " + APOS, APOS, (_span_of(sql(APOS), ESCAPED_APOS),),
     "corpus_text"),
]


@pytest.mark.parametrize("text,current_text,current_spans,expected", [c[1:] for c in R6_CASES],
                         ids=[c[0] for c in R6_CASES])
def test_wi_m2_20_r6_the_owners_text_is_subtracted_by_its_representation(text, current_text, current_spans,
                                                                           expected):
    assert g(text, current_text=current_text, current_spans=current_spans) == expected
    if expected is None:  # the control: unsubtracted, the same text is refused
        assert g(text) is not None


@pytest.mark.parametrize("spans", [((0, 999),), ((-1, 3),), ((5, 5),), ((6, 2),), ((0, 10), (5, 15)),
                                   ((0, 3.0),), ((True, 3),), ((0,),), "0-3", ((0, 3), None)],
                         ids=["past the end", "negative", "empty", "reversed", "overlapping", "a float",
                              "a bool", "not a pair", "a string", "not a span"])
def test_wi_m2_20_r6_invalid_current_spans_are_gate_error(spans):
    assert g(CLEAN, current_spans=spans) == "gate_error"
    assert g(CLEAN, current_spans=((0, 8), (8, 12))) is None  # the control: adjacent, in range


# --- R2: only identifier-shaped values are exempt ------------------------------

SHAPED = [  # each holds a corpus value read as text, and has an identifier's shape
    "main.emea_sales.orders",  # a Unity Catalog name, 3 parts
    "main.emea_sales.orders.region",  # 4 parts
    "00000000-0000-4000-8000-000000000101",  # a UUID
    "101" + "a" * 29,  # a 32-hex ID
    "sales/emea-101",  # a tag-key token
]
UNSHAPED = ["EMEA region", "EMEA!", "orders: 101", "Stores in EMEA, 12.5 per cent", "EMEA\tnorth"]


def test_wi_m2_20_r2_only_identifier_shaped_values_are_exempt():
    assert all(firewall.identifier_shaped(v) for v in SHAPED)
    assert not any(firewall.identifier_shaped(v) for v in UNSHAPED)
    for value in SHAPED:
        assert g(f"Use {value} here.") is not None, value  # read as text, it carries a corpus value
        assert g(f"Use {value} here.", identifiers=[value]) is None, value  # compared whole: exempt
    for value in UNSHAPED:
        assert g(f"Use {value} here.", identifiers=[value]) is not None, value  # ordinary text: gated


DESCRIPTION = "Stores of the EMEA region, about 12.5 per cent of all orders"


def test_wi_m2_20_r2_a_domain_description_with_a_corpus_value_is_refused():
    text = f"Assign main.sales.orders to the domain Retail.\n\nRetail: {DESCRIPTION}."
    ids = ["main.sales.orders", "Retail", DESCRIPTION]  # the description passed as an identifier
    assert g(text, lever="domain", owner_role="domain_curator", identifiers=ids) == "corpus_text"
    clean = "Stores of the northern region, net of returns"
    assert g(text.replace(DESCRIPTION, clean), lever="domain", owner_role="domain_curator",
             identifiers=["main.sales.orders", "Retail", clean]) is None  # the control


# --- Q-12 (recommendation 1.5): every fact number, and the reference SQL whole -------------------

REFERENCE_SQL = "SELECT region, SUM(order_count) FROM main.sales.orders WHERE quarter = 'Q3' GROUP BY region"


def q12_corpus(facts=("Total orders were about 3.9 million last quarter, 42k of them late",),
               reference_sql: str | None = REFERENCE_SQL) -> BenchmarkCorpus:
    return build_corpus([Question(id="q-1", question=QUESTION, expected_facts=list(facts),
                                  reference_sql=reference_sql)], [], {"q-1": ReferenceResult(rows=[])})


def test_wi_m2_20_q12_an_unbolded_fact_number_is_refused():
    c = q12_corpus()
    for text in ["Orders run near 3.9 million a quarter.", "About 3.90M orders.", "42 thousand late",
                 "42k late"]:
        assert g(text, c) == "corpus_number", text
    assert g("Orders run near 4.1 million a quarter.", c) is None  # the control


def test_wi_m2_20_q12_a_verbatim_reference_query_is_refused():
    c = q12_corpus()
    assert g(f"Run this:\n{REFERENCE_SQL};", c) == "corpus_text"
    assert g(REFERENCE_SQL.lower(), c) == "corpus_text"  # folded
    # a misrouted Benchmark fix whose reference query returns no rows: its SQL alone is refused
    fix = f"Fix the reference query:\n```sql\n{REFERENCE_SQL}\n```"
    assert g(fix, c, lever="benchmark_fix", owner_role="source_owner") == "corpus_text"
    assert g(fix, c, lever="benchmark_fix", owner_role="question_set_author") is None  # authorised control
    assert g(REFERENCE_SQL.replace("order_count", "line_count"), c) is None  # no near-copy check
    assert g(f"Run this:\n{REFERENCE_SQL};", q12_corpus(reference_sql="")) is None  # an empty one is no entry


# --- fail closed, and no benchmark echo --------------------------------------------------------


def test_wi_m2_20_any_failure_inside_the_gate_is_gate_error(monkeypatch):
    c = corpus()
    assert gate(CLEAN, "not a corpus", lever="comment", owner_role="source_owner") == "gate_error"
    assert gate(CLEAN, BenchmarkCorpus(frozenset(), frozenset(), {}), lever="comment", owner_role=None) == "gate_error"
    assert gate(None, c, lever="comment", owner_role=None) == "gate_error"
    assert g(CLEAN, c, identifiers="dom-101") == "gate_error"
    assert g(CLEAN, c, identifiers=[101]) == "gate_error"
    assert g(CLEAN, c, current_text=5) == "gate_error"

    def boom(text):
        raise RuntimeError("synthetic")

    monkeypatch.setattr(firewall, "normalize", boom)
    assert g(CLEAN, c) == "gate_error"


ECHO_RULES = (
    kit.ProtectedNames(
        label="benchmark echo", names=frozenset({"leak_check", "echoes", "is_benchmark_leak", "Benchmark"}),
        in_modules=frozenset({"recommend/firewall.py"})),  # no site approved: F-039's echo is retired
)


def test_wi_m2_20_the_gate_never_calls_the_benchmark_echo(monkeypatch):
    assert kit.scan(PACKAGE, ECHO_RULES) == []

    def refuse(*a, **k):
        raise AssertionError("the gate called the benchmark echo")

    monkeypatch.setattr(leak_check, "echoes", refuse)
    assert g(CLEAN) is None


def test_wi_m2_20_a_benchmark_echo_in_the_gate_is_a_finding():  # the rule's plant
    source = "from genie_one_eval.recommend import leak_check\n\ndef gate(text):\n    return leak_check.echoes(text, None)\n"
    assert kit.module_scan("recommend/firewall.py", source, ECHO_RULES) != []


# --- qa's P2 cases (requests/ai-engineer/2026-11-02-qa-ai-engineer-f049-draft-text-sample-value-cases.md) --

M05 = ["most of it came from EMEA.", "the region .EMEA was largest", "EMEA.orders grew"]
M06 = ["the range was 10-12.5 this year", "see v.12.5 for detail"]


@pytest.mark.parametrize("text", M05)
def test_wi_m2_20_qa_m05_a_sampled_text_value_beside_a_dot_is_refused(text):
    assert g(text, corpus(cells=("EMEA",))) == "corpus_text"
    assert g(text, corpus(cells=("APAC",))) is None  # the control: an unrelated sample


@pytest.mark.parametrize("text", M06)
def test_wi_m2_20_qa_m06_a_number_after_a_hyphen_or_a_dot_is_refused(text):
    assert g(text, corpus(cells=(12.5,))) == "corpus_number"
    assert g(text, corpus(cells=(7.25,))) is None  # the control


# --- the contract mirror -----------------------------------------------------------------------


def test_wi_m2_20_the_mirrors_lever_destinations_are_the_contracts():
    assert mirror.LEVER_DESTINATION == {lv["id"]: lv["destination"] for lv in contract()["levers"]}


def test_wi_m2_20_the_mirrors_destinations_are_the_contracts():
    want = {d["id"]: (d["gated"], d["drafted"], tuple(d.get("owner_roles", ()))) for d in contract()["destinations"]}
    assert {k: (v.gated, v.drafted, v.owner_roles) for k, v in mirror.DESTINATIONS.items()} == want
    assert set(mirror.LEVER_DESTINATION.values()) <= set(mirror.DESTINATIONS)


def test_wi_m2_20_the_mirrors_draft_reasons_are_the_contracts():
    assert list(mirror.DRAFT_REASONS) == contract()["draft_reasons"]


def test_wi_m2_20_the_mirrors_draft_outcome_is_the_contracts():
    schema = contract()["schema"]["properties"]["evidence"]["properties"]["draft"]
    assert set(DraftOutcome.model_fields) == set(schema["properties"])
    assert {n for n, f in DraftOutcome.model_fields.items() if f.is_required()} == set(schema["required"])
    assert list(typing.get_args(DraftOutcome.model_fields["status"].annotation)) == schema["properties"]["status"]["enum"]
    assert "draft" in Evidence.model_fields and not Evidence.model_fields["draft"].is_required()
    with pytest.raises(ValidationError):
        DraftOutcome(status="template", reason="not_a_reason")
    with pytest.raises(ValidationError):
        DraftOutcome(status="skipped", reason="drafted")


def _record(evidence: dict) -> dict:
    rid = recommendation_id(RUN, "comment", "table:main.sales.orders", "stale_context")
    return {"recommendation_id": rid, "run_id": RUN, "theme_id": None, "lever": "comment", "action": "extend_comment",
            "target_ref": "table:main.sales.orders", "owner_role": "source_owner", "owner_ref": "o",
            "proposed_content": "COMMENT ON TABLE main.sales.orders IS 'x'", "reach": "asset",
            "confidence": "Likely", "verification_status": "pending", "rank_score": None,
            "evidence_json": json.dumps(evidence), "expected_effect_json": json.dumps({"schema_version": 1, "question_ids": []}),
            "prerequisites_json": json.dumps({"schema_version": 1, "items": []})}


def test_wi_m2_20_evidence_rows_without_draft_still_load_and_keep_their_shape():
    old = {"schema_version": 1, "category": "stale_context", "step": 2, "question_ids": ["q-1"], "items": []}
    r = Recommendation.from_row(_record(old))
    assert r.evidence.draft is None
    assert json.loads(r.to_row()["evidence_json"]) == old  # no draft: null is never written


def test_wi_m2_20_evidence_with_a_draft_round_trips():
    draft = {"status": "template", "reason": "gate_refused", "prompt": "draft_text@1"}
    new = {"schema_version": 1, "category": "stale_context", "step": 2, "question_ids": ["q-1"], "items": [], "draft": draft}
    r = Recommendation.from_row(_record(new))
    assert r.evidence.draft == DraftOutcome(**draft)
    assert json.loads(r.to_row()["evidence_json"])["draft"] == draft
