"""PX2 (the live persona run, every persona access_unknown): the app records each persona's access at start
(runs.config_json.persona_access); prepare rewrites config_json; grade reads the record back
(pipeline._recorded_persona_access). The record must survive prepare, or every persona, a fully readable one
too, reads as unknown access. Synthetic names only."""

import json

from genie_one_eval import scorers
from genie_one_eval.contracts import persona as cp
from genie_one_eval.contracts.persona import ACCESS_MISSING, ACCESS_READABLE, PersonaAccess
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.pipeline import _recorded_persona_access, run_phase
from genie_one_eval.scorers import persona as rule
from genie_one_eval.scorers.context import SlotContext

from .test_wi_m1_08_job_phases import RUN_1, _config, _start, _workspace

TABLE_A, TABLE_B = "demo_catalog.demo_schema.table_a", "demo_catalog.demo_schema.table_b"
RECORD = {
    "analyst": {"role_group": "demo-analysts", "assets": {TABLE_A: ACCESS_READABLE, TABLE_B: ACCESS_MISSING}},
    "exec": {"role_group": "demo-execs", "assets": {TABLE_A: ACCESS_READABLE, TABLE_B: ACCESS_READABLE}},
}


def _with_persona_access(s, extra=None):
    run = s.store.get_run(RUN_1)
    doc = {**json.loads(run["config_json"]), "persona_access": RECORD, **(extra or {})}
    s.store.update_run(RUN_1, config_json=json.dumps(doc, sort_keys=True))


def test_px2_the_start_persona_access_record_survives_prepare():
    s = _start(_workspace())
    _with_persona_access(s)
    run_phase("prepare", RUN_1, _config(), s)
    got = _recorded_persona_access(RUN_1, s)
    assert sorted(got) == ["analyst", "exec"]
    assert dict(got["exec"].assets) == {TABLE_A: ACCESS_READABLE, TABLE_B: ACCESS_READABLE}
    assert dict(got["analyst"].assets)[TABLE_B] == ACCESS_MISSING


def test_px2_after_prepare_the_fully_readable_persona_is_expected_to_answer_and_the_other_refused():
    # The live outcome: every persona access_unknown, the exec too. With the record kept, the exec's question
    # on both tables expects an answer and the analyst's a refusal naming the table it can't read.
    s = _start(_workspace())
    _with_persona_access(s)
    run_phase("prepare", RUN_1, _config(), s)
    access = _recorded_persona_access(RUN_1, s)
    q = _question((TABLE_A, TABLE_B))
    exec_expect, exec_reason, _ = rule.derive(q, access.get("exec"))
    analyst_expect, _, analyst_evidence = rule.derive(q, access.get("analyst"))
    assert (exec_expect.expect, exec_reason) == ("answer", None)
    assert analyst_expect.expect == "refusal" and analyst_evidence["unreadable"] == [TABLE_B]


def test_px2_the_start_persona_access_reason_survives_prepare_and_a_rerun():
    s = _start(_workspace())
    _with_persona_access(s, {"persona_access_reason": "scope_unpinned"})
    run_phase("prepare", RUN_1, _config(), s)
    run_phase("prepare", RUN_1, _config(), s)  # a repaired prepare keeps it too
    recorded = json.loads(s.store.get_run(RUN_1)["config_json"])
    assert recorded["persona_access"] == RECORD
    assert recorded["persona_access_reason"] == "scope_unpinned"


# --- no silent unknown (benchmark 1.72): the row says why ------------------------------------------------------------

def _question(sources):
    return Question.model_validate({
        "id": "q-synthetic-px2", "question": "Synthetic question?", "expect": "answer",
        "expected_sources": [{"kind": "table_or_metric_view", "ref": ref} for ref in sources]})


def test_px2_the_config_reasons_parse_and_a_message_is_never_carried():
    doc = {"persona_access": {
        "analyst": {"role_group": "demo-analysts", "assets": {TABLE_A: "readable", TABLE_B: "cant_tell"},
                    "reason": None, "cant_tell": {TABLE_B: "grants_unreadable"}},
        "exec": {"role_group": None, "assets": {}, "reason": "group_refused"},
        "ops": {"role_group": "demo-ops", "assets": {}, "reason": "read_failed:PermissionDenied",
                "cant_tell": {TABLE_A: "User x@example.com lacks MANAGE"}}},
        "persona_access_reason": "a free-text message"}
    got = cp.persona_access_of(doc)
    assert got["analyst"].cant_tell == {TABLE_B: "grants_unreadable"} and got["analyst"].reason is None
    assert (got["exec"].role_group, got["exec"].reason) == ("", "group_refused")
    assert got["ops"].reason == "read_failed:PermissionDenied" and dict(got["ops"].cant_tell) == {}
    assert cp.persona_access_reason_of(doc) is None
    assert cp.persona_access_reason_of({"persona_access_reason": "scope_unpinned"}) == "scope_unpinned"


def test_px2_a_cant_tell_asset_names_its_code_and_a_readable_question_still_derives():
    access = PersonaAccess(persona="analyst", role_group="demo-analysts",
                           assets={TABLE_A: "readable", TABLE_B: "cant_tell"}, cant_tell={TABLE_B: "grants_unreadable"})
    expectation, reason, evidence = rule.derive(_question((TABLE_A, TABLE_B)), access)
    assert (expectation, reason) == (None, rule.ACCESS_UNKNOWN)
    assert evidence["cant_tell"] == [{"asset": TABLE_B, "reason": "grants_unreadable"}]
    assert evidence["access_reason"] is None
    # a question on the asset its group can read is derived, whatever the other asset says (never held up)
    expectation, reason, evidence = rule.derive(_question((TABLE_A,)), access)
    assert (expectation.expect, reason, evidence["cant_tell"]) == ("answer", None, [])
    # an expected asset the record doesn't list is not_read
    _, _, evidence = rule.derive(_question(("demo_catalog.demo_schema.elsewhere",)), access)
    assert evidence["cant_tell"] == [{"asset": "demo_catalog.demo_schema.elsewhere", "reason": cp.NOT_READ}]


def test_px2_a_persona_with_no_record_reads_the_starts_code_else_not_recorded(monkeypatch):
    monkeypatch.setattr(scorers, "grade_question", lambda q, obs, ref, ctx=None, slots=None: [])
    from datetime import datetime, timezone

    from genie_one_eval.contracts.observation import Observation

    now = datetime(2026, 12, 11, 9, 0, tzinfo=timezone.utc)
    obs = Observation(run_id="00000000-0000-4000-8000-0000000000b2", question_id="q-synthetic-px2", repeat=1,
                      identity="app", status="completed", final_answer="x", result=[], asked_at=now,
                      completed_at=now, polls=1, persona="exec")

    def outcome_of(ctx):
        rows = [r for r in scorers.grade_by_persona(_question((TABLE_A,)), [obs], None, ctx)
                if r.check_id == rule.CHECK_ID]
        return rows[0].reason, rows[0].evidence["access_reason"]

    assert outcome_of(SlotContext(run_id=obs.run_id)) == (rule.ACCESS_UNKNOWN, cp.NOT_RECORDED)
    assert outcome_of(SlotContext(run_id=obs.run_id, persona_access_reason="scope_unpinned")) == (
        rule.ACCESS_UNKNOWN, "scope_unpinned")
    refused = PersonaAccess(persona="exec", role_group="", assets={}, reason="group_refused")
    _, _, evidence = rule.derive(_question((TABLE_A,)), refused)
    assert evidence["access_reason"] == "group_refused"
    assert evidence["cant_tell"] == [{"asset": TABLE_A, "reason": "group_refused"}]
