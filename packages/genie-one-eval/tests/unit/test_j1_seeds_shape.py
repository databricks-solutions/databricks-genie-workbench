"""JR-1 P0-3 (recommendation 1.11, ADR-116 A.1): an Auto-Optimize seed carries the question's shape, never its
text or reference SQL, and passes the leakage gate at agent_author like any other artefact.

Synthetic questions, routes and diagnoses only.
"""

from __future__ import annotations

import copy
import json
from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.benchmark import GoldenRoute, parse
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.recommend import firewall, levers, recommend, templates
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.corpus import BenchmarkCorpus, build_corpus
from genie_one_eval.recommend.levers import auto_optimize_seeds

RUN = "00000000-0000-4000-8000-0000000000a1"
T0 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
AGENT = "agent:01ef0000000000000000000000000001"
TEXT = "What was the net revenue by region in Q3?"
SQL = "SELECT region, MEASURE(net_revenue) FROM main.demo.mv_revenue WHERE quarter = 'Q3' GROUP BY region"

BASE_ROUTE = {
    "schema_version": 1, "kind": "metric_view",
    "asset_refs": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
    "sql": SQL, "measure": "net_revenue", "group_by": ["region"],
    "filters": [{"dimension": "quarter", "op": "eq", "values": ["Q3"]}], "time_grain": None, "as_of": None,
    "timezone": "America/New_York", "run_as": "app_sp", "curated": None, "corroboration": None, "agent": None,
    "accepted_sources": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
}


def generated(qid="q-gen-1", text=TEXT, **changes) -> Question:
    route = parse(GoldenRoute, {**copy.deepcopy(BASE_ROUTE), **changes})
    return Question(id=qid, question=text, reference_sql=SQL, golden_route=route,
                    pattern_id="revenue.net_revenue:aggregation", key_terms=["net revenue"])


def curated(qid="q-cur-1", text="How much did the northern stores book?") -> Question:
    return Question(id=qid, question=text, reference_sql=SQL, key_terms=["northern stores"])


def diag(qid: str, category="wrong_agent", asset=AGENT, owner="agent_author") -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=qid, step=3 if category == "wrong_agent" else 4, category=category,
                     owner_role=owner, asset_ref=asset, reason="A synthetic reason.", confidence="exact",
                     provisional=True, inconsistent=False, secondary=[])


def obs(qid: str) -> Observation:
    result = QueryResult(item_id="i1", columns=[Column(name="region"), Column(name="net_revenue")], row_count=1,
                         rows_sample=[["north", 12.5]], rows_hash="h")
    return Observation(run_id=RUN, question_id=qid, repeat=1, identity="app", status="completed", asked_at=T0,
                       polls=1, final_answer="Net revenue was **12.5**.", result=[result])


def corpus_for(questions) -> BenchmarkCorpus:
    return build_corpus(questions, [obs(q.id) for q in questions], {})


def test_j1_the_shape_is_the_route_and_no_text_or_sql():
    q = generated()
    a = levers.build([diag(q.id)], None, LeverContext(questions={q.id: q}))
    doc = json.loads(a.content)
    assert set(doc) == {"shapes"}
    (shape,) = doc["shapes"]
    assert shape == {"pattern_id": "revenue.net_revenue:aggregation", "route_kind": "metric_view",
                     "measure": "net_revenue", "group_by": ["region"], "time_grain": None,
                     "assets": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
                     "filters": [{"dimension": "quarter", "op": "eq"}]}
    assert TEXT not in a.content and "SELECT" not in a.content and "'Q3'" not in a.content  # no text, SQL or value
    assert (a.lever, a.action) == ("auto_optimize_seeds", "seed_benchmark")
    assert auto_optimize_seeds.valid(a.content)


def test_j1_the_seed_document_is_refused_when_it_holds_a_whole_question_text():
    """The shape's names are identifiers, compared whole against the corpus: a question whose whole text is the
    measure's name (a bare measure question) makes the shape refusable, so the gate still catches a copied text."""
    q = generated(text="net_revenue")
    a = levers.build([diag(q.id)], None, LeverContext(questions={q.id: q}))
    reason = firewall.gate(a.content, corpus_for([q]), lever=a.lever, owner_role="agent_author",
                           identifiers=a.identifiers)
    assert reason == firewall.CORPUS_TEXT


def test_j1_a_shape_passes_the_gate_at_agent_author_with_its_identifiers():
    q = generated()
    a = levers.build([diag(q.id)], None, LeverContext(questions={q.id: q}))
    assert firewall.gate(a.content, corpus_for([q]), lever=a.lever, owner_role="agent_author",
                         identifiers=a.identifiers) is None
    assert {"main.demo.mv_revenue", "net_revenue", "region"} <= set(a.identifiers)


def test_j1_a_curated_question_has_no_stored_shape_so_its_seed_is_the_template_form():
    q = curated()
    assert auto_optimize_seeds.build([diag(q.id)], LeverContext(questions={q.id: q})) is None
    a = levers.build([diag(q.id)], None, LeverContext(questions={q.id: q}))
    assert a.content == templates.template(diag(q.id)).content
    assert q.question not in a.content and "SELECT" not in a.content


def test_j1_a_recommendation_carries_the_shape_to_agent_author_and_no_question_text():
    q = generated()
    recs, refused = recommend([diag(q.id)], [q], [obs(q.id)], lever_context=LeverContext(questions={q.id: q}))
    assert refused == []
    (r,) = recs
    assert (r.lever, r.owner_role) == ("auto_optimize_seeds", "agent_author")
    assert TEXT not in r.proposed_content and "SELECT" not in r.proposed_content
    assert all(TEXT not in i.detail and "SELECT" not in i.detail for i in r.evidence.items)


def test_j1_the_seed_contract_is_its_own_destination():
    from genie_one_eval.contracts.recommendation import DESTINATIONS, LEVER_DESTINATION

    assert LEVER_DESTINATION["auto_optimize_seeds"] == "agent_author"
    assert DESTINATIONS["agent_author"].gated and DESTINATIONS["agent_author"].owner_roles == ()
    assert DESTINATIONS["benchmark_owner"].owner_roles == ("question_set_author",)


@pytest.mark.parametrize("doc", [
    {"shapes": [{"route_kind": "metric_view", "assets": [{"kind": "metric_view", "ref": "a.b.c"}],
                 "question": "What was it?"}]},
    {"shapes": [{"route_kind": "metric_view", "assets": [{"kind": "metric_view", "ref": "a.b.c"}],
                 "expected_sql": "SELECT 1"}]},
    {"benchmarks": [{"question": "What was it?", "expected_sql": "SELECT 1"}]},
    {"shapes": []},
    {"shapes": [{"route_kind": "metric_view", "assets": []}]},
], ids=["question_key", "sql_key", "old_benchmark_format", "empty", "no_assets"])
def test_j1_a_seed_document_with_text_or_sql_or_no_shape_is_not_valid(doc):
    assert auto_optimize_seeds.valid(json.dumps(doc)) is False
