"""WI-M2-20 integration, W-11: the template is the floor, benchmark-owner
text stays on its own path, a corpus that can't be built refuses every text
, and a draft attempt is traced without changing the record.

qa's planted faults (a), (c) and (d) are tests here; (b) is test_wi_m2_20_brief's layering test.
Synthetic diagnoses, questions and results only.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

import genie_one_eval.pipeline as pipeline
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.observation import Column, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.recommendation import DRAFT_REASONS, Recommendation
from genie_one_eval.recommend import recommend
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.corpus import CorpusUnavailable
from genie_one_eval.scorers.ai import DraftFailed, FakeDrafter
from genie_one_eval.scorers.prompts import DRAFT_TEXT

RUN = "00000000-0000-4000-8000-0000000000c3"
T0 = datetime(2026, 11, 4, 12, 0, tzinfo=timezone.utc)
TABLE = "main.synthetic.orders"
QUESTION = "How much net revenue did the northern stores book in October?"
SAMPLED = "northvale"  # a sampled cell value: in the corpus, never in a template


def q(qid="q-1", text=QUESTION, **kw) -> Question:
    return Question(id=qid, question=text, key_terms=["net revenue"], **kw)


def diag(category="missing_context", asset=f"table:{TABLE}", owner="curator", qid="q-1", step=2) -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=qid, step=step, category=category, owner_role=owner, asset_ref=asset,
                     reason="A synthetic reason.", confidence="exact", provisional=True, inconsistent=False, secondary=[])


def obs(qid="q-1") -> Observation:
    result = QueryResult(item_id="i1", columns=[Column(name="store"), Column(name="revenue")], row_count=1,
                         rows_sample=[[SAMPLED, 12.5]], rows_hash="h")
    return Observation(run_id=RUN, question_id=qid, repeat=1, identity="app", status="completed", asked_at=T0,
                       polls=1, final_answer="Revenue was **12.5**.", result=[result])


def run(diagnoses=None, drafter=None, trace=None, questions=None, **kw):
    """recommend() on synthetic inputs; an exception out of it is a failed check (a drafter's or a
    trace's failure must never fail the run), never an error of the test."""
    questions = questions or [q()]
    try:
        return recommend(diagnoses or [diag()], questions, [obs(qd.id) for qd in questions], drafter=drafter,
                         trace=trace, lever_context=LeverContext(questions={qd.id: qd for qd in questions}), **kw)
    except Exception as exc:  # noqa: BLE001
        raise AssertionError(f"recommend raised {type(exc).__name__}: a draft or trace failure must ship the template") from None


def page_text(brief) -> str:
    """A Page draft: the definition's prose only; the template keeps the rest."""
    return "Net revenue is revenue after refunds."


# --- AC-WI-M2-20.9: the template is the floor -------------------------------------------------------


def test_wi_m2_20_a_passing_draft_ships_drafted_with_its_prompt():
    drafter = FakeDrafter(answer=page_text)
    (template,), _ = run()
    recs, refused = run(drafter=drafter)
    (r,) = recs
    assert refused == [] and r.lever == "page"
    assert r.proposed_content == template.proposed_content.replace("<to be written by the curator>", page_text(None))
    assert r.evidence.draft.model_dump() == {"status": "drafted", "reason": "drafted", "prompt": DRAFT_TEXT.ref}
    assert DRAFT_TEXT.ref == "draft_text@2" and len(drafter.calls) == 1


@pytest.mark.parametrize("failure", ["drafter_error", "drafter_timeout", "drafter_refused"])
def test_wi_m2_20_the_template_ships_when_the_draft_fails(failure):
    def fail(brief):
        raise DraftFailed(failure)

    (template,), _ = run()
    (r,), refused = run(drafter=FakeDrafter(answer=fail))
    assert refused == [] and r.proposed_content == template.proposed_content
    assert r.evidence.draft.model_dump() == {"status": "template", "reason": failure, "prompt": DRAFT_TEXT.ref}


@pytest.mark.parametrize("answer, reason", [
    (lambda brief: (_ for _ in ()).throw(RuntimeError("boom")), "drafter_error"),  # not a DraftFailed
    (lambda brief: "   ", "drafter_refused"),  # an empty reply
], ids=["any_exception", "empty"])
def test_wi_m2_20_any_other_drafter_failure_ships_the_template(answer, reason):
    (template,), _ = run()
    (r,), _ = run(drafter=FakeDrafter(answer=answer))
    assert r.proposed_content == template.proposed_content and r.evidence.draft.reason == reason


@pytest.mark.parametrize("draft", [f"DROP TABLE {TABLE};", f"COMMENT ON TABLE {TABLE} IS 'replaced';",
                                   "Revenue after refunds."], ids=["not_a_comment", "drops_the_current_text", "prose"])
def test_wi_m2_20_a_draft_that_isnt_valid_for_its_lever_ships_the_template(draft):
    """A-28: a comment draft must be comment statements keeping the current comment whole at the
    start; anything else, a destructive statement above all, is refused and the template ships."""
    from genie_one_eval.scorers.context import FakeMetadataReader, TableMeta

    metadata = FakeMetadataReader(tables={TABLE: TableMeta(full_name=TABLE, kind="table", comment="Orders, one row each.")})
    ctx = LeverContext(metadata=metadata, questions={"q-1": q()})
    stale = [diag("stale_context", f"table:{TABLE}", "source_owner")]
    (template,), _ = recommend(stale, [q()], [obs()], lever_context=ctx)
    try:
        (r,), _ = recommend(stale, [q()], [obs()], lever_context=ctx, drafter=FakeDrafter(answer=lambda b: draft))
    except Exception as exc:  # noqa: BLE001 -- an invalid draft must ship the template, never fail the run
        raise AssertionError(f"recommend raised {type(exc).__name__} on an invalid draft") from None
    assert template.lever == "comment" and template.action == "extend_comment"
    assert r.proposed_content == template.proposed_content and r.evidence.draft.reason == "drafter_refused"


def test_wi_m2_20_no_llm_endpoint_ships_the_template_with_no_attempt():
    (r,), _ = run(drafter=None)
    assert r.evidence.draft.model_dump() == {"status": "template", "reason": "no_llm_endpoint", "prompt": None}


@pytest.mark.parametrize("category, asset, owner", [
    ("hidden_from_identity", f"table:{TABLE}", "platform_admin"),  # access: asset_owner, never drafted
    ("benchmark_fix", None, "question_set_author"),
    ("wrong_query_in_agent", None, "agent_author"),
], ids=["access", "benchmark_fix", "seeds"])
def test_wi_m2_20_a_lever_that_isnt_drafted_never_reaches_the_drafter(category, asset, owner):
    drafter = FakeDrafter(answer=page_text)
    scores = [_hidden()] if category == "hidden_from_identity" else []
    recs, _ = run([diag(category, asset, owner, step=4 if "agent" in category else 2)], drafter=drafter, scores=scores)
    assert drafter.calls == []
    assert len(recs) == 1
    assert all(r.evidence.draft.model_dump() == {"status": "template", "reason": "not_drafted_lever", "prompt": None}
               for r in recs)


def test_wi_m2_20_every_draft_reason_written_is_the_contracts():
    seen = set()
    for drafter in (None, FakeDrafter(answer=page_text), FakeDrafter(answer=lambda b: SAMPLED)):
        (r,), _ = run(drafter=drafter)
        seen.add(r.evidence.draft.reason)
    assert seen <= set(DRAFT_REASONS) and {"drafted", "no_llm_endpoint", "gate_refused"} <= seen


def test_wi_m2_20_qa_plant_a_a_drafter_echoing_its_whole_brief_passes_the_gate():
    """qa's (a): the brief carries no corpus value, so a draft that is the whole brief passes."""
    echo = FakeDrafter(answer=lambda brief: json.dumps(brief.model_dump(), sort_keys=True))  # As the prose
    (r,), refused = run(drafter=echo)
    assert refused == [] and r.evidence.draft.status == "drafted"
    assert f"**Definition:** {json.dumps(echo.calls[0][1].model_dump(), sort_keys=True)}" in r.proposed_content


@pytest.mark.parametrize("leak", [SAMPLED, QUESTION, "12.5", "12.50"], ids=["sample", "question", "number", "number_form"])
def test_wi_m2_20_qa_plant_c_a_corpus_value_drafted_ships_the_template(leak):
    """qa's (c): a draft holding a corpus value verbatim (or as the same number) is refused by the
    gate; the template ships, with gate_refused."""
    (template,), _ = run()
    drafter = FakeDrafter(answer=lambda brief: f"Net revenue, as seen: {leak}\n")  # valid prose, so the gate decides
    (r,), refused = run(drafter=drafter)
    assert refused == [] and r.proposed_content == template.proposed_content and leak not in r.proposed_content
    assert r.evidence.draft.model_dump() == {"status": "template", "reason": "gate_refused", "prompt": DRAFT_TEXT.ref}


def test_wi_m2_20_a_template_the_gate_refuses_drops_the_recommendation_and_drafts_nothing():
    """The floor: refused, the template drops its recommendation (leakage); no draft is attempted."""
    drafter = FakeDrafter(answer=page_text)
    sample = QueryResult(item_id="i2", columns=[Column(name="t")], row_count=1, rows_sample=[[TABLE]], rows_hash="h2")
    sampled = obs().model_copy(update={"result": [sample]})  # the table's whole name is a sampled value
    recs, refused = recommend([diag("missing_context", f"table:{TABLE}", "curator")], [q()], [sampled], drafter=drafter,
                              lever_context=LeverContext(questions={"q-1": q()}))
    assert recs == [] and drafter.calls == []
    assert [(s.check_id, s.outcome, s.reason) for s in refused] == [("recommendation", "not_evaluable", "leakage")]


# --- AC-WI-M2-20.11: benchmark-owner text --------------------------------------------------------------


def test_wi_m2_20_benchmark_owner_text_never_reaches_context_genie_one_or_the_drafter():
    """Benchmark-fix text may carry question text: it ships ungated only to the question-set author, never
    drafted. The seeds (recommendation 1.11) carry no question text at all, and go to the agent author, gated.
    The guard that nothing in recommend/ writes context or reaches targets/ is test_wi_m2_20_levers_guard."""
    drafter = FakeDrafter(answer=page_text)
    question = q(reference_sql="SELECT sum(revenue) FROM main.synthetic.orders")
    recs, refused = run([diag("benchmark_fix", None, "question_set_author", step=5),
                         diag("wrong_query_in_agent", None, "agent_author", qid="q-2", step=4)],
                        drafter=drafter, questions=[question, q("q-2", "Which store sold most in Q3?")])
    assert refused == [] and drafter.calls == [] and {r.lever for r in recs} == {"benchmark_fix", "auto_optimize_seeds"}
    seeds = next(r for r in recs if r.lever == "auto_optimize_seeds")
    assert "Which store sold most in Q3?" not in seeds.proposed_content and seeds.owner_role == "agent_author"
    benchmark = next(r for r in recs if r.lever == "benchmark_fix")
    assert "SELECT sum(revenue)" in json.dumps(benchmark.evidence.model_dump())  # benchmark content, for its owner
    assert all(r.evidence.draft.reason == "not_drafted_lever" for r in recs)


@pytest.mark.parametrize("category, owner", [("benchmark_fix", "source_owner")],
                         ids=["qa_plant_d_benchmark_fix_to_an_asset_owner"])
def test_wi_m2_20_qa_plant_d_benchmark_text_routed_to_anyone_else_is_gated(category, owner):
    """qa's (d): a benchmark_fix routed to an asset owner is refused by the gate (its text holds
    the question). The seeds aren't benchmark text (recommendation 1.11): they go to the agent author whoever
    the diagnosis names, so there's no routing refusal for them."""
    recs, refused = run([diag(category, None, owner, step=5 if category == "benchmark_fix" else 4)],
                        questions=[q(reference_sql="SELECT 1")])
    assert recs == [] and [s.reason for s in refused] == ["leakage"]


# --- review r1 (round 2): R1, and the final record's invariants ------------------------------


@pytest.mark.parametrize("rows, sample", [(None, True), ([], True), ([[SAMPLED]], False), (None, False)],
                         ids=["no_reference_result", "empty_result", "rows_no_sample", "no_sample"])
@pytest.mark.parametrize("category, role", [("benchmark_fix", "source_owner"), ("benchmark_fix", "platform_admin")],
                         ids=["fix_to_asset_owner", "fix_to_the_admin"])
def test_wi_m2_20_r1_misrouted_benchmark_content_is_refused_before_it_is_built(monkeypatch, category, role, rows, sample):
    """R1 (P0): a routing check, not a corpus match: refused whatever the reference result or samples,
    and no lever is asked to build anything."""
    from genie_one_eval.recommend import levers
    from genie_one_eval.scorers.exact import ReferenceResult

    built = []
    real = levers.build
    monkeypatch.setattr(levers, "build", lambda *a, **k: built.append(a) or real(*a, **k))
    question = q(reference_sql="SELECT store FROM main.synthetic.orders WHERE region = 'north'")
    observations = [obs()] if sample else []
    references = {"q-1": ReferenceResult(columns=[{"name": "store"}], rows=rows)} if rows is not None else {}
    recs, refused = recommend([diag(category, None, role, step=5 if category == "benchmark_fix" else 4)], [question],
                              observations, references=references, lever_context=LeverContext(questions={"q-1": question}))
    assert recs == [] and built == []
    assert [(s.reason, s.evidence) for s in refused] == [("leakage", {"firewall": "misrouted"})]


def test_wi_m2_20_r1_the_authorised_owner_gets_its_benchmark_content():
    """The control: a Benchmark fix to the question-set author ships, its reference SQL and rows in evidence."""
    question = q(reference_sql="SELECT store FROM main.synthetic.orders WHERE region = 'north'")
    (r,), refused = recommend([diag("benchmark_fix", None, "question_set_author", step=5)], [question], [obs()],
                              lever_context=LeverContext(questions={"q-1": question}))
    assert refused == [] and r.owner_role == "question_set_author"
    assert any(i.kind == "reference_sql" and "main.synthetic.orders" in i.detail for i in r.evidence.items)


def test_wi_m2_20_r1_the_reference_sql_gates_evidence_too(monkeypatch):
    """Layer 2: should a context recommendation ever carry the reference SQL in its evidence, the
    gate refuses it (the reference SQL is a corpus entry from recommendation 1.5)."""
    from genie_one_eval.contracts.recommendation import EvidenceItem
    import genie_one_eval.recommend as rec

    sql = "SELECT store FROM main.synthetic.orders WHERE region = 'north'"
    question = q(reference_sql=sql)
    real = rec._items
    monkeypatch.setattr(rec, "_items", lambda *a, **k: real(*a, **k) + [EvidenceItem(kind="reference_sql", ref=None, detail=sql)])
    recs, refused = recommend([diag()], [question], [obs()], lever_context=LeverContext(questions={"q-1": question}))
    assert recs == [] and [s.reason for s in refused] == ["leakage"]


class Domains:
    """A table in no domain, beside tables of its schema tagged with the Finance domain."""

    def table_tags(self):
        return [{"catalog_name": "main", "schema_name": "synthetic", "table_name": t, "tag_name": "Finance", "tag_value": ""}
                for t in ("invoices", "refunds")]

    def domain_names(self):
        return {}


def _hidden():
    from genie_one_eval.contracts.score import Score

    return Score(run_id=RUN, question_id="q-1", repeat=1, check_id="source_exists", outcome="fail",
                 reason="hidden_from_identity", evidence={"findings": [
                     {"ref": TABLE, "kind": "table", "outcome": "hidden_from_identity", "missing_privilege": "SELECT"}]})


@pytest.mark.parametrize("category, diagnosed_role, domains, want_lever, want", [
    ("missing_context", "curator", Domains(), "domain", "domain_curator"),  # the one case where the two differ
    ("missing_context", "curator", None, "page", "curator"),
    ("hidden_from_identity", "source_owner", None, "access", "platform_admin"),
], ids=["domain", "page", "access"])
def test_wi_m2_20_r9_the_selected_lever_decides_the_owner_role(category, diagnosed_role, domains, want_lever, want):
    from genie_one_eval.contracts.recommendation import LEVER_OWNER_ROLE

    seen = []
    ctx = LeverContext(domains=domains, questions={"q-1": q()})
    recs, _ = recommend([diag(category, f"table:{TABLE}", diagnosed_role)], [q()], [obs()], lever_context=ctx,
                        scores=[_hidden()] if category == "hidden_from_identity" else [],
                        owner=lambda d, target: seen.append(d.owner_role) or "x")
    (r,) = recs
    assert (r.lever, r.owner_role) == (want_lever, want) and r.owner_role == LEVER_OWNER_ROLE[r.lever]
    assert seen == [want]  # the owner lookup is asked for the emitted role, not the diagnosis's


def test_wi_m2_20_r9_the_lever_owner_roles_are_the_contracts():
    from pathlib import Path

    from genie_one_eval.contracts.recommendation import LEVER_OWNER_ROLE

    from .contract_yaml import load_yaml

    contract = load_yaml(Path(__file__).resolve().parents[4] / "contracts/package/recommendation.yaml")
    assert LEVER_OWNER_ROLE == {lever["id"]: lever["owner_role"] for lever in contract["levers"]}


def test_wi_m2_20_r7_the_comment_diff_is_the_final_texts():
    from genie_one_eval.scorers.context import FakeMetadataReader, TableMeta

    current = "Orders, one row each."
    metadata = FakeMetadataReader(tables={TABLE: TableMeta(full_name=TABLE, kind="table", comment=current)})
    ctx = LeverContext(metadata=metadata, questions={"q-1": q()})
    stale = [diag("stale_context", f"table:{TABLE}", "source_owner")]
    drafted = f"COMMENT ON TABLE {TABLE} IS '{current} Net revenue is revenue after refunds.';"
    (r,), _ = recommend(stale, [q()], [obs()], lever_context=ctx, drafter=FakeDrafter(answer=lambda b: drafted))
    assert r.evidence.draft.status == "drafted" and r.proposed_content == drafted
    diffs = [i for i in r.evidence.items if i.kind == "comment_diff"]
    assert len(diffs) == 1, diffs
    assert "Net revenue is revenue after refunds." in diffs[0].detail  # the shipped text's, not the template's


def _invariants(r: Recommendation, corpus_values):
    """The reviewer's spine: what every shipped record must hold, however it was generated."""
    from genie_one_eval.contracts.recommendation import LEVER_DESTINATION, LEVER_OWNER_ROLE

    assert r.owner_role == LEVER_OWNER_ROLE[r.lever]
    if LEVER_DESTINATION[r.lever] != "benchmark_owner":
        shipped = r.proposed_content + "\n".join(i.detail for i in r.evidence.items if i.kind not in ("diagnosis",))
        for value in corpus_values:
            assert value not in shipped, (r.lever, value)
    assert r.evidence.draft is not None and r.evidence.draft.reason in DRAFT_REASONS


@pytest.mark.parametrize("category, asset, role", [
    ("missing_context", f"table:{TABLE}", "curator"), ("vague_context", f"table:{TABLE}", "source_owner"),
    ("hidden_from_identity", f"table:{TABLE}", "platform_admin"), ("conflicting_definitions", f"table:{TABLE}", "curator"),
    ("benchmark_fix", None, "question_set_author"), ("wrong_query_in_agent", None, "agent_author"),
], ids=["missing", "vague", "hidden", "conflicting", "benchmark_fix", "seeds"])
@pytest.mark.parametrize("draft", ["none", "leaky", "clean"])
def test_wi_m2_20_every_shipped_record_holds_the_invariants(category, asset, role, draft):
    drafter = {"none": None, "leaky": FakeDrafter(answer=lambda b: f"# Net revenue\n\nAs seen: {SAMPLED} 12.5\n"),
               "clean": FakeDrafter(answer=page_text)}[draft]
    scores = [_hidden()] if category == "hidden_from_identity" else []
    recs, refused = run([diag(category, asset, role, step=5 if category == "benchmark_fix" else 4 if "agent" in category else 2)],
                        drafter=drafter, scores=scores)
    assert not refused
    if category in ("vague_context", "conflicting_definitions"):
        assert not recs and (drafter is None or not drafter.calls)
        return
    assert len(recs) == 1
    for r in recs:
        _invariants(r, [SAMPLED, "12.5", QUESTION])


def test_wi_m2_20_only_a_bound_context_judgment_on_one_readable_description_supports_a_comment():
    from . import seeded_defects as sd
    from .test_wi_m2_09_rules import cite

    replay = sd.run_case(sd._VAGUE, faulted=True, answer="wrong")
    qd = replay.case.question
    d, = replay.diagnoses
    asked, = replay.observations
    ctx = LeverContext(metadata=sd._reader(sd._VAGUE.faulted))
    scores = [s for s in replay.scores if s.repeat]

    def check(rows, asks=(asked,), context=ctx):
        return recommend([d], [qd], asks, rows, lever_context=context)

    (rec,), refused = check(scores)
    assert not refused and (rec.action, rec.target_ref, rec.confidence) == ("extend_comment", sd._VAGUE.asset, "Possible")
    assert check(scores, asks=[]) == ([], [])
    assert check(scores, asks=[asked, asked]) == ([], [])
    assert check(scores, context=LeverContext()) == ([], [])
    for check_id in ("source_exists", "context_sufficiency", "citation_match", "rows_match"):
        hit, = [s for s in scores if s.check_id == check_id]
        rest = [s for s in scores if s is not hit]
        assert check(rest) == ([], [])
        assert check([*scores, hit]) == ([], [])
        for delta in ({"outcome": "not_evaluable"}, {"trace_id": "another"}, {"run_id": "other"}, {"repeat": 0},
                      {"turn": 1}, {"persona": "other"}, {"question_id": "another"}):
            assert check([*rest, hit.model_copy(update=delta)]) == ([], [])
    judge, = [s for s in scores if s.check_id == "context_sufficiency"]
    for change in ({"verdict": "pass"}, {"prompt_hash": "other"}, {"prompt": "another"}):
        changed = judge.model_copy(update={"evidence": {**judge.evidence, **change}})
        assert check([s if s is not judge else changed for s in scores]) == ([], [])
    matched, = [s for s in scores if s.check_id == "rows_match"]
    mismatch = matched.model_copy(update={"outcome": "fail", "reason": "rows_differ"})
    assert check([s if s is not matched else mismatch for s in scores]) == ([], [])
    other = cite("table_or_metric_view", "main.finance.ignored")
    for citations in ([other], [*asked.citations, other], [other, *asked.citations]):
        assert check(scores, asks=[asked.model_copy(update={"citations": citations})]) == ([], [])
    assert check(scores, asks=[asked.model_copy(update={"citations": asked.citations * 2})]) == ([rec], [])


# --- AC-WI-M2-20.6: a corpus that can't be built ------------------------------------------------------


@pytest.mark.parametrize("why", ["no_question_text", "unsupported_value_type", "read_failed"])
def test_wi_m2_20_a_corpus_that_cant_be_built_refuses_every_text(why):
    drafter = FakeDrafter(answer=page_text)
    recs, refused = run([diag(), diag("benchmark_fix", None, "question_set_author", step=5)], drafter=drafter,
                        corpus=CorpusUnavailable(why))
    assert recs == [] and drafter.calls == []
    assert [(s.outcome, s.reason, s.evidence) for s in refused] == [("not_evaluable", "leakage", {"firewall": why})] * 2


def test_wi_m2_20_a_corpus_with_a_cell_it_cant_compare_refuses_every_text():
    bad = obs().model_copy(update={"result": [QueryResult(item_id="i1", columns=[Column(name="d")], row_count=1,
                                                          rows_sample=[[{"nested": 1}]], rows_hash="h")]})
    recs, refused = recommend([diag()], [q()], [bad])
    assert recs == [] and refused and all(s.reason == "leakage" for s in refused)


# --- AC-WI-M2-20.10: the trace hook ------------------------------------------------------------------


def test_wi_m2_20_each_draft_attempt_is_traced_once_with_its_outcome():
    calls = []
    run(drafter=FakeDrafter(answer=page_text), trace=lambda **kw: calls.append(kw))
    run(drafter=FakeDrafter(answer=lambda b: SAMPLED), trace=lambda **kw: calls.append(kw))
    assert [(c["status"], c["reason"], c["lever"], c["prompt_ref"]) for c in calls] == [
        ("drafted", "drafted", "page", DRAFT_TEXT.ref), ("template", "gate_refused", "page", DRAFT_TEXT.ref)]
    assert calls[1]["gate_reason"] in ("corpus_text", "corpus_number") and calls[0]["gate_reason"] is None
    assert all(len(c["recommendation_id"]) == 64 for c in calls)


def test_wi_m2_20_no_trace_without_a_draft_attempt():
    calls = []
    run(drafter=None, trace=lambda **kw: calls.append(kw))
    run([diag("hidden_from_identity", owner="platform_admin")], drafter=FakeDrafter(answer=page_text),
        trace=lambda **kw: calls.append(kw))
    assert calls == []


def test_wi_m2_20_a_tracing_failure_never_changes_the_recommendation():
    def broken(**kw):
        raise RuntimeError("the trace store is down")

    expected, _ = run(drafter=FakeDrafter(answer=page_text))
    assert len(expected) == 1
    actual, refused = run(drafter=FakeDrafter(answer=page_text), trace=broken)
    assert refused == [] and actual == expected


# --- the wiring: grade builds the drafter, the domains and the trace ----------------------------------


def test_wi_m2_20_services_build_the_drafter_only_with_an_llm_endpoint_and_the_domain_reader_always():
    from genie_one_eval.recommend.levers.readers import WorkspaceDomains
    from genie_one_eval.scorers.ai import LlmDrafter

    from .test_wi_m1_08_job_phases import _config, _workspace

    try:
        without = pipeline.services_from_workspace(_workspace(), _config())
    except Exception as exc:  # noqa: BLE001 -- building the services must not need an endpoint
        raise AssertionError(f"the services failed to build with no llm_endpoint: {type(exc).__name__}") from None
    assert without.drafter is None and isinstance(without.domains, WorkspaceDomains)
    with_endpoint = pipeline.services_from_workspace(_workspace(), _config(llm_endpoint="synthetic-endpoint",
                                                                           experiment_folder="/Users/g1e/folder"))
    assert isinstance(with_endpoint.drafter, LlmDrafter)
    # mlflow_conventions 1.14 experiment.no_folder: the drafter calls MLflow, so a run with no folder has none.
    no_folder = pipeline.services_from_workspace(_workspace(), _config(llm_endpoint="synthetic-endpoint"))
    assert no_folder.drafter is None


def test_wi_m2_20_grade_hands_recommend_the_levers_drafter_and_trace(monkeypatch):
    import genie_one_eval.attribution.rules as rules
    import genie_one_eval.recommend as rec

    from .test_s004_wiring import RUN_1, _obs, _prepared
    from .test_wi_m1_08_job_phases import _workspace
    from genie_one_eval.scorers.context import SlotContext
    from genie_one_eval.tracing.build import TraceRun

    w = _workspace()
    config, s = _prepared(w)
    s.drafter = FakeDrafter(answer=page_text)
    seen = {}

    def spy(*args, **kwargs):
        seen.update(kwargs)
        return [], []

    monkeypatch.setattr(rec, "recommend", spy)
    monkeypatch.setattr(rules, "diagnose_run", lambda *a, **k: ([], {}))
    question = pipeline._question_from_row(next(r for r in w.engine.table("questions").rows if r["question_id"] == "q13"))
    trace_run = TraceRun(run_id=RUN_1, scope="demo", set_kind="", experiment_id="7", model_id=None)
    pipeline._read_the_run([question], [question], [_obs(agent=False)], [_obs(agent=False)], [],
                           SlotContext(run_id=RUN_1, llm_endpoint="synthetic-endpoint"), s, trace_run=trace_run)
    assert seen["drafter"] is s.drafter and seen["lever_context"].domains is s.domains
    assert seen["lever_context"].questions == {question.id: question} and callable(seen["trace"])
    assert pipeline._draft_trace(None, "x") is None  # no MLflow for the run: no trace hook


def test_wi_m2_20_every_record_still_validates_with_its_draft_outcome():
    for drafter in (None, FakeDrafter(answer=page_text)):
        for r in run(drafter=drafter)[0]:
            Recommendation.model_validate(r.model_dump())
