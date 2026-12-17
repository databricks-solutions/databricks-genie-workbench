"""ADR-120 step 3: the GSO handoff lever, ``gso_handoff``.

A Genie Agent's vague context is its instructions, GSO lever 5. The artefact names the GSO levers and the question's
shape only, for the agent's CAN_MANAGE holder to start. The app never starts a run. Synthetic data only.
"""

from __future__ import annotations

import json

from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.fix_catalogue import rows_for
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.recommend import levers, recommend
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.levers import gso_handoff

RUN = "00000000-0000-4000-8000-0000000000c7"
AGENT = "01f19f413ccc"
QUESTION = "Which region sold the most in Q3?"


def _d(category: str = "vague_context", asset: str | None = f"agent:{AGENT}", qid: str = "q-1") -> Diagnosis:
    return Diagnosis(run_id=RUN, question_id=qid, step=2, category=category, owner_role="agent_author", asset_ref=asset,
                     reason="A synthetic reason.", confidence="exact", provisional=True, inconsistent=False, secondary=[])


def _ctx() -> LeverContext:
    return LeverContext(questions={"q-1": Question(id="q-1", question=QUESTION)})


def test_a_vague_agent_context_is_handed_off_as_gso_lever_five():
    art = levers.build([_d()], None, _ctx())
    assert (art.lever, art.action) == ("gso_handoff", "update_instruction_section")
    doc = json.loads(art.content)
    assert doc == {"agent": AGENT, "gso_levers": [5], "patch_types": ["update_instruction_section"], "shapes": []}
    assert gso_handoff.valid(art.content)
    assert levers.validate("gso_handoff", art.content)


def test_the_artefact_carries_no_question_text_and_no_sql():
    art = levers.build([_d()], None, _ctx())
    assert QUESTION not in art.content
    assert "SELECT" not in art.content.upper()
    assert set(json.loads(art.content)) == gso_handoff.DOC_KEYS


def test_valid_refuses_a_document_with_text_an_extra_key_or_an_unknown_lever():
    good = {"agent": AGENT, "gso_levers": [5], "patch_types": ["update_instruction_section"], "shapes": []}
    assert gso_handoff.valid(json.dumps(good))
    assert not gso_handoff.valid(json.dumps({**good, "question": QUESTION}))
    assert not gso_handoff.valid(json.dumps({**good, "reference_sql": "SELECT 1"}))
    assert not gso_handoff.valid(json.dumps({**good, "gso_levers": [3]}))
    assert not gso_handoff.valid(json.dumps({**good, "patch_types": ["add_table"]}))
    assert not gso_handoff.valid(json.dumps({**good, "agent": ""}))
    assert not gso_handoff.valid("not json")


def test_a_citation_alone_cannot_blame_the_agents_instructions():
    recs, refused = recommend([_d()], [Question(id="q-1", question=QUESTION)], [])
    assert not recs and not refused
    # The authorized handoff remains available at the same destination for its author.
    from genie_one_eval.contracts.recommendation import (
        LEVER_DESTINATION,
        LEVER_OWNER_ROLE,
    )

    art = levers.build([_d()], None, _ctx())
    assert (LEVER_DESTINATION[art.lever], LEVER_OWNER_ROLE[art.lever]) == ("gso_gate", "agent_author")
    assert gso_handoff.valid(art.content)


def test_a_vague_table_context_keeps_its_comment_path():
    art = levers.build([_d(asset="table:main.finance.orders")], None, LeverContext(questions={}))
    assert art.lever != "gso_handoff"


def test_the_catalogue_row_for_an_agent_instruction_is_built_with_the_lever():
    rows = [r for r in rows_for("vague_context", "agent") if r.status == "built"]
    assert [(r.id, r.lever, r.action) for r in rows] == [
        ("agent.update_instructions", "gso_handoff", "update_instruction_section")]
