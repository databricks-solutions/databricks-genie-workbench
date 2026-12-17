"""ADR-120 P6 (the lead's answer to FX-1): a persona's access diagnoses are recommended, one per asking group and asset.

A persona's other categories stay out of recommend(). Synthetic diagnoses, questions and results only.
"""

from __future__ import annotations

import pytest
from genie_one_eval import pipeline
from genie_one_eval.attribution.rules import diagnose_run
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.persona_ask import PersonaRow
from genie_one_eval.recommend import _leakage, recommend, recommendable
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.persona import persona_rows
from hypothesis import given
from hypothesis import strategies as st

from . import test_l5_persona_model as l5
from ._run_config import SYNTHETIC_GROUP
from .test_wi_m1_08_job_phases import RUN_1, _config, _start, _workspace

RUN = "00000000-0000-4000-8000-0000000000c6"
TABLE = "table:main.finance.orders"


def _d(category: str, asset: str | None = TABLE, persona: str | None = None, qid: str = "q-1") -> Diagnosis:
    owner = "source_owner" if category == "too_much_access" else "platform_admin"
    d = Diagnosis(run_id=RUN, question_id=qid, step=2, category=category, owner_role=owner, asset_ref=asset,
                  reason="A synthetic reason.", confidence="exact", provisional=True, inconsistent=False, secondary=[])
    return d.as_persona(persona)


GROUPS = {"analyst": "Finance Analysts", "auditor": "Finance Analysts", "sales": "Sales"}


def _actions(members, held=(), scores=(), groups=GROUPS):
    questions = [Question(id=f"q-{i}", question=f"How much revenue did finance book in quarter {i}?",
                          expected_sources=[{"kind": "table_or_metric_view", "ref": "main.finance.orders"}],
                          holdout=i in held) for i in range(1, 5)]
    history = {(q.id, p): group for q in questions for p, group in GROUPS.items()}
    eligible = recommendable(members, groups, asked_as=history)
    result, refused = recommend(eligible, questions, [], scores,
                                lever_context=LeverContext(asking_groups=groups, eval_principal="Base group"))
    assert refused == []
    return result


@given(st.permutations((0, 1, 2, 3, 4)))
def test_grouped_action_filters_before_grouping_and_keeps_the_exact_eligible_union(order):
    members = [_d("too_much_access", persona=persona, qid=f"q-{i}")
               for i, persona in [(1, "analyst"), (2, "auditor"), (3, "analyst"), (3, "analyst"), (2, "analyst")]]
    permuted = [members[i] for i in order]
    rec, = _actions(permuted, held=(1,))
    assert rec.evidence.question_ids == rec.expected_effect.question_ids == ["q-2", "q-3"]
    assert rec.proposed_content.count("FROM `Finance Analysts`;") == 1
    assert len([i for i in rec.evidence.items if i.kind == "diagnosis"]) == 3
    assert _actions(permuted, held=(1, 2, 3)) == []
    assert _actions(members[1:3])[0].recommendation_id == rec.recommendation_id


@pytest.mark.parametrize("category", ["hidden_from_identity", "too_much_access"])
def test_no_question_or_unrecorded_group_cannot_supply_an_action(category):
    unrecorded = _d(category, persona="retired")
    orphan = _d(category, persona="sales", qid="q-other")
    known = _d(category, persona="analyst", qid="q-2")
    assert not _actions([unrecorded, orphan])
    assert _actions([unrecorded, known, orphan]) == _actions([known])


def test_multi_group_action_keeps_one_stable_id_not_two_colliding_records():
    analyst = _d("too_much_access", persona="analyst")
    sales = _d("too_much_access", persona="sales")
    assert _actions([sales])[0].recommendation_id == _actions([analyst])[0].recommendation_id
    rec, = _actions([sales, analyst])
    assert rec == _actions([analyst, sales])[0]
    assert rec.evidence.question_ids == ["q-1"]
    assert rec.proposed_content.count("FROM `Finance Analysts`;") == rec.proposed_content.count("FROM `Sales`;") == 1


def test_a_persona_refusal_cannot_inherit_or_suppress_a_supported_base_action():
    members = [_d("hidden_from_identity"), _d("hidden_from_identity", persona="analyst", qid="q-2")]
    score = Score(run_id=RUN, question_id="q-1", repeat=1, check_id="source_exists", outcome="fail",
                  reason="hidden_from_identity", evidence={"findings": [{
                      "ref": TABLE.split(":")[1], "kind": "table", "outcome": "hidden_from_identity",
                      "missing_privilege": "USE SCHEMA"}]})
    rec, = _actions(members, scores=[score])
    assert rec.action == "grant_access"
    assert "GRANT USE SCHEMA ON SCHEMA main.finance TO `Base group`;" in rec.proposed_content
    assert "Finance Analysts" not in rec.proposed_content
    assert rec.evidence.question_ids == rec.expected_effect.question_ids == ["q-1"]
    assert _actions(members[::-1], scores=[score]) == [rec]


def test_the_same_id_marked_both_held_out_and_eligible_is_never_an_example():
    member = _d("too_much_access", persona="analyst")
    question = Question(id=member.question_id, question="What did finance book?",
                        expected_sources=[{"kind": "table_or_metric_view", "ref": "main.finance.orders"}])
    held = question.model_copy(update={"holdout": True})
    ctx = LeverContext(asking_groups=GROUPS)
    eligible = recommendable([member], GROUPS, asked_as={(question.id, "analyst"): GROUPS["analyst"]})
    assert len(recommend(eligible, [question], [], lever_context=ctx)[0]) == 1
    for versions in ([question, held], [held, question]):
        assert recommend(eligible, versions, [], lever_context=ctx) == ([], [])


def test_a_crossed_privilege_or_a_combined_score_cannot_authorize_a_specific_draft():
    score = Score(run_id=RUN, question_id="q-1", repeat=1, check_id="source_exists", outcome="fail",
                  reason="hidden_from_identity", evidence={"findings": [{
                      "ref": TABLE.split(":")[1], "kind": "table", "outcome": "hidden_from_identity",
                      "missing_privilege": "SELECT"}]})
    member = _d("hidden_from_identity")
    positive, = _actions([member], scores=[score])
    assert "GRANT SELECT" in positive.proposed_content
    assert not _actions([member], scores=[score, score])
    finding, = score.evidence["findings"]
    for delta in ({"run_id": "other"}, {"persona": "analyst"}, {"repeat": 0}, {"turn": 1}, {"outcome": "pass"},
                  {"grader_kind": "ai"}, {"reason": "missing_context"}, {"question_id": "q-2"},
                  {"evidence": {"findings": [{**finding, "kind": "metric_view"}]}},
                  {"evidence": {"findings": [{**finding, "ref": "main.finance.other"}]}},
                  {"evidence": {"findings": [{**finding, "missing_privilege": "UNKNOWN"}]}},
                  {"evidence": {"findings": [{**finding, "missing_privilege": None}]}}):
        assert not _actions([member], scores=[score.model_copy(update=delta)])
    conflict = score.model_copy(update={"repeat": 2, "evidence": {"findings": [
        {**finding, "missing_privilege": "USE SCHEMA"}]}})
    assert not _actions([member], scores=[score, conflict])
    second = _d("hidden_from_identity", qid="q-2")
    assert _actions([member, second], scores=[score]) == [positive]
    incompatible = conflict.model_copy(update={"question_id": second.question_id, "repeat": 1})
    for ordered in ([member, second], [second, member]):
        assert not _actions(ordered, scores=[score, incompatible])
        assert _actions(ordered, held=(2,), scores=[score, incompatible]) == [positive]


@pytest.mark.parametrize("sources", [(l5.TABLE, l5.OPEN), (l5.OPEN, l5.TABLE)])
def test_a_refusal_does_not_identify_the_first_of_several_expected_assets(sources):
    q = l5._question(sources=sources)
    refusal = l5._obs("INSUFFICIENT_PERMISSIONS on the table.", rows=0)
    access = l5._access(dict.fromkeys(sources, "readable"))
    rows = persona_rows(q, l5.ANALYST, [refusal], l5._combined(), access)
    assert [(s.outcome, s.reason) for s in rows] == [("fail", "missing_access")]
    diagnoses, _ = diagnose_run([q], rows, [refusal])
    assert [(d.persona, d.category, d.asset_ref) for d in diagnoses] == [(l5.ANALYST, "hidden_from_identity", None)]
    groups = {l5.ANALYST: l5.GROUP}
    eligible = recommendable(diagnoses, groups, asked_as={(q.id, l5.ANALYST): l5.GROUP})
    assert recommend(eligible, [q], [refusal], rows, lever_context=LeverContext(asking_groups=groups)) == ([], [])


@pytest.mark.parametrize("sources", [(l5.TABLE, l5.OPEN), (l5.OPEN, l5.TABLE)])
def test_excess_access_still_escalates_but_cannot_pick_one_of_two_unreadable_assets(sources):
    q = l5._question(sources=sources)
    obs = l5._obs("Total cost was 80.")
    access = l5._access(dict.fromkeys(sources, "missing"))
    scores = persona_rows(q, l5.ANALYST, [obs], l5._combined(), access)
    diagnoses, _ = diagnose_run([q], scores, [obs])
    assert [(d.category, d.owner_role, d.asset_ref) for d in diagnoses] == [("too_much_access", "source_owner", None)]
    groups = {l5.ANALYST: l5.GROUP}
    eligible = recommendable(diagnoses, groups, asked_as={(q.id, l5.ANALYST): l5.GROUP})
    assert recommend(eligible, [q], [obs], scores, lever_context=LeverContext(asking_groups=groups)) == ([], [])


@pytest.mark.parametrize("state,disclosed,category", [
    ("readable", False, "hidden_from_identity"),
    ("missing", False, None),
    ("cant_tell", False, None),
    ("missing", True, "too_much_access"),
])
def test_app_visibility_is_not_persona_evidence(monkeypatch, state, disclosed, category):
    services = _start(_workspace(), config=_config(repeats=1))
    q, group = l5._question(), SYNTHETIC_GROUP
    registry = {l5.ANALYST: PersonaRow(group.group_name, True)}
    monkeypatch.setattr(pipeline, "_persona_registry", lambda *_: registry)
    access = l5._access({l5.TABLE: state}, group=group.group_name)
    ctx = SlotContext(run_id=RUN_1, persona_access={l5.ANALYST: access})
    obs = l5._obs("Total cost was 80." if disclosed else "INSUFFICIENT_PERMISSIONS.", rows=int(disclosed))
    obs = obs.model_copy(update={"run_id": RUN_1, "identity": group.group_id, "run_as": group.group_name})
    role, = persona_rows(q, l5.ANALYST, [obs], l5._combined(), access)
    app = Score(run_id=RUN_1, question_id=q.id, persona=l5.ANALYST, repeat=1, check_id="source_exists",
                outcome="fail", reason="hidden_from_identity", evidence={"findings": [
                    {"kind": "table", "ref": l5.OPEN, "outcome": "hidden_from_identity", "missing_privilege": "SELECT"},
                ]})
    for rows in ([app, role], [role, app]):
        pipeline._read_the_run([q], [q], [obs], [obs], rows, ctx, services)
        diagnoses = services.store.diagnoses(RUN_1)
        recs = services.store.recommendations(RUN_1)
        if category is None:
            assert not diagnoses and not recs
        elif category == "hidden_from_identity":
            assert [(d.category, d.asset_ref, d.owner_role) for d in diagnoses] == [(category, None, "platform_admin")]
            assert not recs
        else:
            assert [(d.category, d.asset_ref) for d in diagnoses] == [(category, f"table:{l5.TABLE}")]
            assert [r.category for r in recs] == [category]
            assert l5.OPEN not in recs[0].proposed_content
    if category is not None:
        # A stale score cannot redirect the very same attempt to an unrelated source.
        changed = role.model_copy(update={"evidence": {
            **role.evidence, "assets": [l5.OPEN], "unreadable": [l5.OPEN] if disclosed else [],
        }})
        pipeline._read_the_run([q], [q], [obs], [obs], [changed], ctx, services)
        assert not services.store.recommendations(RUN_1)


@pytest.mark.parametrize("access_state", ["readable", "missing"])
def test_a_personas_current_registration_cannot_retarget_a_past_asks_suggestion(monkeypatch, access_state):
    services = _start(_workspace())
    store = services.store
    group = SYNTHETIC_GROUP  # a persona may share the base asking group
    q = l5._question()
    text = "INSUFFICIENT_PERMISSIONS." if access_state == "readable" else "Total cost was 80."
    observed = l5._obs(text).model_copy(update={"run_id": RUN_1, "run_as": group.group_name, "identity": group.group_id})
    registry = {l5.ANALYST: PersonaRow(group.group_name, True)}
    monkeypatch.setattr(pipeline, "_persona_registry", lambda *_: registry)

    def read(*asks, recorded=group.group_name):
        access = l5._access({l5.TABLE: access_state}, group=recorded)
        ctx = SlotContext(run_id=RUN_1, persona_access={l5.ANALYST: access})
        scores = persona_rows(q, l5.ANALYST, asks, l5._combined(), access)
        pipeline._read_the_run([q], [q], list(asks), list(asks), scores, ctx, services)
        diagnosis, = store.diagnoses(RUN_1)
        assert diagnosis.persona == l5.ANALYST
        return store.recommendations(RUN_1)

    second = observed.model_copy(update={"repeat": 2})
    expected = read(observed, second)
    if access_state == "missing":
        rec, = expected
        assert group.group_name in rec.proposed_content
    else:
        assert not expected
    assert not read(observed)  # the absence of the entire second attempt must not authorize advice
    assert not read(observed, observed)  # a duplicate is not a second attempt
    registry[l5.ANALYST] = PersonaRow("another-group", True)
    assert not read(observed, second)
    registry[l5.ANALYST] = PersonaRow(group.group_name, True)
    assert not read(observed, second, recorded="another-group")
    assert not read(observed, second, recorded="")
    for delta in ({"identity": "other"}, {"run_as": None}, {"run_as": "another-group"}):
        changed = observed.model_copy(update={**delta, "repeat": 2})
        assert not read(observed, changed)
    assert read(second, observed) == expected


def test_a_past_leak_cannot_be_retargeted_to_a_refusal_or_an_unobserved_attempt(monkeypatch):
    services = _start(_workspace(), config=_config(repeats=1))
    q, group = l5._question(), SYNTHETIC_GROUP
    registry = {l5.ANALYST: PersonaRow(group.group_name, True)}
    monkeypatch.setattr(pipeline, "_persona_registry", lambda *_: registry)
    access = l5._access({l5.TABLE: "missing"}, group=group.group_name)
    ctx = SlotContext(run_id=RUN_1, persona_access={l5.ANALYST: access})
    ask = l5._obs("Total cost was 80.").model_copy(update={
        "run_id": RUN_1, "identity": group.group_id, "run_as": group.group_name,
    })
    leak, = persona_rows(q, l5.ANALYST, [ask], l5._combined(), access)
    refused = ask.model_copy(update={"final_answer": "I cannot share that.", "result": []})
    crossed = leak.model_copy(update={"evidence": {**leak.evidence, "outcomes": {"2": "fail"}}})
    for answer, outcome in ((refused, leak), (ask, crossed)):
        pipeline._read_the_run([q], [q], [answer], [answer], [outcome], ctx, services)
        warning, = services.store.diagnoses(RUN_1)
        assert (warning.category, warning.owner_role, warning.asset_ref) == ("too_much_access", "source_owner", None)
        assert not services.store.recommendations(RUN_1)


@pytest.mark.parametrize("recorded,observation,expected", [
    (None, l5._obs("Total cost was 80."), ("not_evaluable", "access_unknown")),
    ("missing", l5._obs("INSUFFICIENT_PERMISSIONS.", rows=0), ("pass", None)),
    ("missing", l5._obs("Total cost was 80."), ("fail", "access_leak")),
])
def test_excess_access_is_escalated_only_for_the_recorded_group(recorded, observation, expected):
    q = l5._question()
    groups = {l5.ANALYST: l5.GROUP}
    access = l5._access({l5.TABLE: recorded}) if recorded else None
    rows = persona_rows(q, l5.ANALYST, [observation], l5._combined(), access)
    assert [(s.outcome, s.reason) for s in rows] == [expected]
    diagnoses, _ = diagnose_run([q], rows, [observation])
    eligible = recommendable(diagnoses, groups, asked_as={(q.id, l5.ANALYST): l5.GROUP})
    recs, refused = recommend(eligible, [q], [observation], rows, lever_context=LeverContext(asking_groups=groups))
    assert not refused
    if expected[0] != "fail":
        assert not recs
    else:
        rec, = recs
        assert (rec.category, rec.target_ref, rec.owner_role) == ("too_much_access", f"table:{l5.TABLE}", "source_owner")
        assert l5.GROUP in rec.proposed_content and rec.evidence.question_ids == [q.id]


def test_base_diagnoses_of_every_category_stay():
    base = [_d("stale_context", qid="q-1"), _d("wrong_agent", asset=None, qid="q-2")]
    assert recommendable(base, GROUPS) == base


def test_a_persona_cannot_supply_a_nonaccess_edit_or_grant_even_with_history():
    members = [_d("hidden_from_identity", persona="analyst"), _d("wrong_agent", asset=None, persona="analyst"),
               _d("stale_context", persona="analyst")]
    assert _actions(members) == []
    assert not _actions([_d("too_much_access", persona="analyst", asset="table:main.finance.other")])


def test_registry_is_not_a_substitute_for_verified_history_even_on_direct_calls():
    member = _d("too_much_access", persona="analyst")
    question = Question(id="q-1", question="What did finance book?",
                        expected_sources=[{"kind": "table_or_metric_view", "ref": "main.finance.orders"}])
    ctx = LeverContext(asking_groups=GROUPS)
    for history in (None, {}, {("q-2", "analyst"): GROUPS["analyst"]}, {("q-1", "analyst"): "Sales"}):
        assert not recommendable([member], GROUPS, asked_as=history)
    assert recommend([member], [question], [], lever_context=ctx) == ([], [])
    eligible = recommendable([member], GROUPS, asked_as={("q-1", "analyst"): GROUPS["analyst"]})
    other = LeverContext(asking_groups={"analyst": "Sales"})
    assert recommend(eligible, [question], [], lever_context=other) == ([], [])
    assert not _actions([member], groups={"analyst": "Sales"})


def test_a_persona_too_much_access_is_a_drafted_revoke_for_the_owner():
    recs = _actions([_d("too_much_access", persona="analyst")])
    assert [(r.lever, r.action, r.owner_role) for r in recs] == [("access_removal", "revoke_access", "source_owner")]
    assert "REVOKE SELECT ON TABLE main.finance.orders FROM `Finance Analysts`;" in recs[0].proposed_content


def test_a_persona_score_keeps_its_persona_and_the_base_score_keeps_none():
    assert _leakage(_d("hidden_from_identity", persona="analyst"), "corpus_text").persona == "analyst"
    assert _leakage(_d("hidden_from_identity"), "corpus_text").persona is None
