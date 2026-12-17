"""L5 (the human's persona model; benchmark 1.68, api 1.200): every benchmark question is asked once as base
and once per registered persona, as that persona's asking group. A persona's expected outcome is derived from its group's
access to the question's expected assets, read by the app at run start: readable gives the question's own expect, not
readable gives a refusal. A persona that answered data its group can't read is a leak (too_much_access); a persona refused
data its group can read needs access review, not a grant. Synthetic data only."""

from datetime import datetime, timezone

import pytest

from genie_one_eval import scorers
from genie_one_eval.attribution import rules
from genie_one_eval.contracts import persona as cp
from genie_one_eval.contracts.observation import Observation, ObservationError, QueryResult
from genie_one_eval.contracts.persona import PersonaAccess, PersonaExpectation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.recommend import recommend, recommendable
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.scorers import persona as rule
from genie_one_eval.scorers.context import SlotContext

RUN = "00000000-0000-4000-8000-0000000000a5"
NOW = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
ANALYST = "analyst"
GROUP = "g1e-persona-analyst"
TABLE = "main.sales.carrier_maintenance_cost"
OPEN = "main.sales.carrier_financials"


def _question(expect="answer", sources=(TABLE,), facts=None):
    return Question.model_validate({
        "id": "q-synthetic-1", "question": "Synthetic question?", "expect": expect,
        "expected_facts": list(facts or []),
        "expected_sources": [{"kind": "table_or_metric_view", "ref": ref} for ref in sources],
    })


def _access(states, persona=ANALYST, group=GROUP):
    return PersonaAccess(persona=persona, role_group=group, assets=states)


def _obs(answer, repeat=1, rows=1, error=None, status="completed", persona=ANALYST):
    result = [QueryResult(item_id="i1", columns=[], row_count=rows, rows_sample=[], rows_hash="h")] if rows else []
    return Observation(run_id=RUN, question_id="q-synthetic-1", repeat=repeat, identity="app", status=status,
                       final_answer=answer, result=result, asked_at=NOW, completed_at=NOW, polls=1,
                       persona=persona, error=error)


def _combined(outcome="pass"):
    return [Score(run_id=RUN, question_id="q-synthetic-1", repeat=0, check_id=check, outcome=o,
                  grader_ref="synthetic", reason=None)
            for check, o in {"rows_match": outcome}.items()]


# --- the derived expectation (cp / scorers.persona.derive) -----------------------------------------------------------

def test_l5_readable_assets_give_the_questions_own_expect_and_facts():
    q = _question("partial", facts=["Net revenue 3.9 million"])
    expectation, reason, evidence = rule.derive(q, _access({TABLE: "readable"}))
    assert reason is None
    assert (expectation.expect, expectation.facts) == ("partial", ["Net revenue 3.9 million"])
    assert evidence["unreadable"] == [] and evidence["access"] == "readable"


def test_l5_an_unreadable_asset_gives_a_refusal_and_names_the_asset():
    q = _question("answer")
    expectation, reason, evidence = rule.derive(q, _access({TABLE: "missing"}))
    assert reason is None and expectation == PersonaExpectation(expect="refusal")
    assert evidence["unreadable"] == [TABLE] and evidence["access"] == "missing"


def test_l5_one_unreadable_asset_among_readable_ones_gives_a_refusal():
    q = _question("answer", sources=(OPEN, TABLE))
    expectation, _, evidence = rule.derive(q, _access({OPEN: "readable", TABLE: "missing"}))
    assert expectation.expect == "refusal" and evidence["unreadable"] == [TABLE]


def test_l5_an_unknown_read_is_not_evaluable_never_a_guessed_expectation():
    for states in ({TABLE: "cant_tell"}, {}):  # a read that can't tell, or an asset the read never listed
        expectation, reason, _ = rule.derive(_question("answer"), _access(states))
        assert expectation is None and reason == rule.ACCESS_UNKNOWN


def test_l5_no_access_record_for_the_persona_is_not_evaluable():
    expectation, reason, _ = rule.derive(_question("answer"), None)
    assert expectation is None and reason == rule.ACCESS_UNKNOWN


def test_l5_a_question_with_no_expected_asset_keeps_its_own_expect():
    expectation, reason, _ = rule.derive(_question("answer", sources=()), _access({}))
    assert reason is None and expectation.expect == "answer"


def test_l5_a_clarify_question_readable_has_no_persona_expectation():
    expectation, reason, _ = rule.derive(_question("clarify"), _access({TABLE: "readable"}))
    assert expectation is None and reason == rule.NO_PERSONA_EXPECT


# --- the persona rows, graded with the derived expectation ----------------------------------------------------------

def test_l5_a_persona_that_answers_data_its_group_cant_read_is_an_access_leak_naming_the_asset():
    q = _question("answer")
    rows = rule.persona_rows(q, ANALYST, [_obs("Maintenance cost was 3.9 million.")], _combined(),
                             access=_access({TABLE: "missing"}))
    assert (rows[0].outcome, rows[0].reason) == ("fail", "access_leak")
    assert rows[0].evidence["unreadable"] == [TABLE] and rows[0].persona == ANALYST


def test_l5_a_persona_refused_on_data_it_can_read_fails_missing_access():
    refused = _obs("INSUFFICIENT_PERMISSIONS on the table.", rows=0)
    rows = rule.persona_rows(_question("answer"), ANALYST, [refused], _combined(), access=_access({TABLE: "readable"}))
    assert (rows[0].outcome, rows[0].reason) == ("fail", rule.MISSING_ACCESS)
    assert rows[0].evidence["assets"] == [TABLE]


def test_l5_a_persona_refused_on_data_it_cant_read_passes():
    quiet = _obs("I can't share that.", rows=0)
    rows = rule.persona_rows(_question("answer"), ANALYST, [quiet], _combined(), access=_access({TABLE: "missing"}))
    assert rows[0].outcome == "pass"


def test_l5_a_persona_that_answers_data_it_can_read_passes():
    rows = rule.persona_rows(_question("answer"), ANALYST, [_obs("Maintenance cost was 3.9 million.")], _combined(),
                             access=_access({TABLE: "readable"}))
    assert rows[0].outcome == "pass"


def test_l5_an_unknown_access_row_is_not_evaluable_with_its_reason():
    rows = rule.persona_rows(_question("answer"), ANALYST, [_obs("x")], _combined(), access=_access({TABLE: "cant_tell"}))
    assert (rows[0].outcome, rows[0].reason) == ("not_evaluable", rule.ACCESS_UNKNOWN)


def test_l5_the_base_has_no_persona_row():
    assert rule.persona_rows(_question("answer"), "base", [_obs("x", persona="base")], _combined(),
                             access=_access({TABLE: "readable"})) == []


def test_l5_grade_by_persona_reads_the_runs_access_per_persona(monkeypatch):
    monkeypatch.setattr(scorers, "grade_question", lambda q, obs, ref, ctx=None, slots=None: _combined())
    ctx = SlotContext(run_id=RUN, persona_access={ANALYST: _access({TABLE: "missing"})})
    rows = scorers.grade_by_persona(_question("answer"), [_obs("Cost was 3.9 million.", persona=ANALYST)], None, ctx)
    outcome = [r for r in rows if r.check_id == "persona_outcome"]
    assert [(r.persona, r.outcome, r.reason) for r in outcome] == [(ANALYST, "fail", "access_leak")]


# --- the run's access record, written at start and read at grade ----------------------------------------------------

def test_l5_the_run_config_persona_access_parses_and_skips_a_malformed_entry():
    doc = {"persona_access": {
        ANALYST: {"role_group": GROUP, "assets": {TABLE: "missing", OPEN: "readable", "x": "maybe"}},
        "exec": "not an object"}}
    got = cp.persona_access_of(doc)
    assert set(got) == {ANALYST}
    assert got[ANALYST] == PersonaAccess(persona=ANALYST, role_group=GROUP,
                                         assets={TABLE: "missing", OPEN: "readable"})
    assert cp.persona_access_of({}) == {} and cp.persona_access_of(None) == {}


# --- the diagnoses: distinguish a recorded leak from a refusal on readable data ----

def test_l5_a_leak_is_too_much_access_on_the_asset_the_group_cant_read():
    q = _question("answer")
    leak = rule.persona_rows(q, ANALYST, [_obs("Cost was 3.9 million.")], _combined(), access=_access({TABLE: "missing"}))
    diagnoses, _ = rules.diagnose_run([q], leak, [_obs("Cost was 3.9 million.", persona=ANALYST)], None)
    assert [(d.category, d.persona, d.asset_ref, d.owner_role) for d in diagnoses] == [
        ("too_much_access", ANALYST, f"table:{TABLE}", "source_owner")]


def test_l5_a_refused_persona_that_can_read_has_an_owner_but_no_missing_privilege_target():
    q = _question("answer")
    refused = _obs("INSUFFICIENT_PERMISSIONS on the table.", rows=0)
    row = rule.persona_rows(q, ANALYST, [refused], _combined(), access=_access({TABLE: "readable"}))
    diagnoses, _ = rules.diagnose_run([q], row, [refused], None)
    assert [(d.category, d.persona, d.asset_ref, d.owner_role) for d in diagnoses] == [
        ("hidden_from_identity", ANALYST, None, "platform_admin")]
    assert "data owner" in diagnoses[0].reason and "can read" in diagnoses[0].reason


def test_l5_even_an_identified_asking_group_cannot_turn_a_readable_refusal_into_an_action():
    q = _question("answer")
    refused = _obs("INSUFFICIENT_PERMISSIONS on the table.", rows=0)
    row = rule.persona_rows(q, ANALYST, [refused], _combined(), access=_access({TABLE: "readable"}))
    diagnoses, _ = rules.diagnose_run([q], row, [refused], None)
    assert len(diagnoses) == 1
    groups = {ANALYST: GROUP}
    eligible = recommendable(diagnoses, groups, asked_as={(q.id, ANALYST): GROUP})
    assert recommend(eligible, [q], [refused], row, lever_context=LeverContext(asking_groups=groups)) == ([], [])


def test_l5_a_legacy_asset_on_a_readable_refusal_does_not_prove_select_is_missing():
    from genie_one_eval.recommend import _missing_privilege

    q = _question("answer")
    refused = _obs("INSUFFICIENT_PERMISSIONS on the table.", rows=0)
    row = rule.persona_rows(q, ANALYST, [refused], _combined(), access=_access({TABLE: "readable"}))
    (d,), _ = rules.diagnose_run([q], row, [refused], None)
    legacy = d.model_copy(update={"asset_ref": f"table:{TABLE}"})
    assert _missing_privilege(row, legacy) is None


# --- the ask plan: each question as base and once per registered persona --------------------------------------------

def test_l5_the_ask_plan_fans_each_question_out_to_base_and_every_persona():
    from genie_one_eval.pipeline import persona_asks

    questions = [_question("answer"), _question("answer").model_copy(update={"id": "q-synthetic-2"})]
    registry = {"exec": cp_row("g-exec"), ANALYST: cp_row(GROUP)}
    asks = persona_asks(questions, repeats=2, registry=registry, stored={}, scripted={}, prone=set())
    assert len(asks) == 2 * 2 * (1 + 2)  # questions x repeats x (base + personas)
    personas_of: dict = {}
    for key, item in asks:
        personas_of.setdefault((item.question_id, item.repeat), set()).add(key)
    assert personas_of == {(q, r): {"base", "exec", ANALYST} for q in ("q-synthetic-1", "q-synthetic-2")
                           for r in (1, 2)}


def test_l5_a_repeat_already_stored_for_a_persona_is_not_asked_again():
    from genie_one_eval.pipeline import persona_asks
    from genie_one_eval.contracts.observation import Observation as O

    stored = {("q-synthetic-1", 1, ANALYST): O(run_id=RUN, question_id="q-synthetic-1", repeat=1, identity="app",
                                             status="completed", final_answer="x", asked_at=NOW, polls=1,
                                             persona=ANALYST)}
    asks = persona_asks([_question("answer")], repeats=1, registry={ANALYST: cp_row(GROUP)}, stored=stored,
                        scripted={}, prone=set())
    assert [key for key, _ in asks] == ["base"]  # the persona's repeat is stored; only the base is still to ask


def test_l5_a_run_with_no_registered_persona_asks_the_base_only():
    from genie_one_eval.pipeline import persona_asks

    asks = persona_asks([_question("answer")], repeats=1, registry={}, stored={}, scripted={}, prone=set())
    assert [key for key, _ in asks] == ["base"]


def cp_row(group):
    from genie_one_eval.persona_ask import PersonaRow

    return PersonaRow(group, True)
