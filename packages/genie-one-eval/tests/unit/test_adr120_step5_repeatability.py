"""ADR-120 step 5: an ambiguous_repeatable cause has a lever, the drafted repeatability note for the agent's
author (FX-1 answer 2). The note is a template with no question text, no SQL and no rows; the app changes nothing.
Synthetic data only.
"""

from __future__ import annotations

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.fix_catalogue import rows_for
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.recommend import proposes_fix, recommend
from genie_one_eval.recommend.levers import repeatability_note

RUN = "00000000-0000-4000-8000-0000000000c8"
AGENT = "01f19f413ccc"
QUESTION = "Which region sold the most in Q3?"


def _d(asset: str | None = f"agent:{AGENT}", qid: str = "q-1") -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=qid, step=4, category="ambiguous_repeatable", owner_role="agent_author",
                     asset_ref=asset, reason="The answer changed across its repeats.", confidence="exact",
                     provisional=True, inconsistent=False, secondary=[])


def test_an_ambiguous_repeat_is_proposed_now_that_it_has_a_lever():
    assert proposes_fix(_d(), Question(id="q-1", question=QUESTION))


def test_the_note_goes_to_the_agent_author_and_names_no_question_text_or_sql():
    recs, refused = recommend([_d()], [Question(id="q-1", question=QUESTION)], [])
    assert refused == []
    assert [(r.lever, r.action, r.owner_role, r.target_ref) for r in recs] == [
        ("repeatability_note", "review_repeatability", "agent_author", f"agent:{AGENT}")]
    text = recs[0].proposed_content
    assert QUESTION not in text
    assert "SELECT" not in text.upper()
    assert repeatability_note.valid(text)


def test_the_note_names_the_agent_and_the_choices_without_drafting():
    recs, _ = recommend([_d()], [Question(id="q-1", question=QUESTION)], [])
    assert f"agent {AGENT}" in recs[0].proposed_content
    assert recs[0].evidence.draft is not None and recs[0].evidence.draft.reason == "not_drafted_lever"


def test_the_catalogue_links_the_cause_to_a_built_repeatability_row():
    rows = [r for r in rows_for("ambiguous_repeatable", "agent") if r.status == "built"]
    assert [(r.id, r.lever, r.action, r.owner_role) for r in rows] == [
        ("repeatability.note", "repeatability_note", "review_repeatability", "agent_author")]
