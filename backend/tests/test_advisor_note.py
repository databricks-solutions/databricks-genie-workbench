"""The Advisor's optional note: the Agent's own one or two sentences beside the server-rendered facts.

A note is kept only when it can't state anything the turn's evidence doesn't: every number is one of the run's own
counts or a cited question's number, every question it names is cited, it names no identifier, code or markup, and no
recorded fact contradicts it. Anything else drops the note and keeps the verified reply. A saved note is checked again
by the same rules on replay.
"""

from __future__ import annotations

import json

import pytest

from backend.models import ReviewChatMessage
from backend.services.genie_one_eval_chat import review
from backend.services.genie_one_eval_chat.review_reply import (
    NOTE_MAX,
    verify_advisor_reply,
)
from backend.tests.test_advisor_verification_and_models import (
    _flight_recommendations,
    _summary_packet,
)


def _summary(note, intent="explain_run_summary"):
    packet = _summary_packet(_flight_recommendations(with_fix=True))
    refs = sorted(h for h in packet.authorized_handles if not h.startswith("ev:fix:"))
    raw = {"intent": intent, "evidence_refs": refs, **({"note": note} if note is not None else {})}
    return packet, verify_advisor_reply(raw_text=json.dumps(raw), turn_id="t1", packet=packet, retrieved_guide_ids=[])


def test_a_note_that_matches_the_evidence_is_kept_beside_the_facts():
    note = "Question 1 and Question 2 both need a closer look before anything in Genie One changes."
    _, reply = _summary(note)
    assert reply.verified and reply.message["note"] == note
    assert note not in reply.message["content"]  # the server's facts stay its own
    ReviewChatMessage.model_validate(reply.message, strict=True)


@pytest.mark.parametrize("note", [
    "3 questions need review.",  # a count the run doesn't have
    "Question 5 failed its source check.",  # a question that isn't cited
    "The trips table in samples.nyctaxi needs a comment.",  # an identifier
    "Check the citation_match result first.",  # a code
    "See **this** first.",  # markup
    "Look at https://example.com for details.",  # a link
    "One. Two. Three.",  # more than two sentences
    "x" * (NOTE_MAX + 1),  # too long
    "",
    42,
])
def test_a_note_that_could_state_something_else_is_dropped_and_the_reply_stands(note):
    _, reply = _summary(note)
    assert reply.verified and "note" not in reply.message


def test_a_note_contradicting_a_recorded_count_is_dropped():
    # The flight fixture has 0 of 1 checked answers correct.
    _, reply = _summary("1 of 1 checked answers were correct.")
    assert reply.verified and "note" not in reply.message


def test_only_explaining_intents_carry_a_note():
    packet = _summary_packet(_flight_recommendations(with_fix=True))
    raw = {"intent": "ask_clarification", "evidence_refs": [f"ev:run:{packet.run_id}"],
           "note": "Question 1 needs a clearer measure."}
    reply = verify_advisor_reply(raw_text=json.dumps(raw), turn_id="t1", packet=packet, retrieved_guide_ids=[])
    assert "note" not in reply.message


def test_only_a_verified_assistant_reply_validates_with_a_note():
    _, reply = _summary("Question 1 needs a closer look.")
    message = dict(reply.message)
    ReviewChatMessage.model_validate(message, strict=True)
    with pytest.raises(ValueError):
        ReviewChatMessage.model_validate({**message, "verified": False}, strict=True)
    with pytest.raises(ValueError):
        ReviewChatMessage.model_validate({**message, "role": "user"}, strict=True)


def test_a_saved_note_is_reproduced_on_replay_and_a_changed_one_is_not():
    packet, reply = _summary("Question 1 and Question 2 both need a closer look.")
    saved = ReviewChatMessage.model_validate(reply.message, strict=True)
    assert review._reproduce(saved, packet, project=False) is None  # proven: replay returns, a mismatch raises
    forged = saved.model_copy(update={"note": "3 questions need review."})
    with pytest.raises(ValueError):
        review._reproduce(forged, packet, project=False)
