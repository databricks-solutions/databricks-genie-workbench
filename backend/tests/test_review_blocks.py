"""API 1.226: the response format must never become a second source of facts or stored authority."""

import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from dataclasses import replace

import httpx
import pytest
from pydantic import ValidationError

from backend.models import ReviewChatBinding, ReviewChatDestination, ReviewChatMessage
from backend.services.genie_one_eval_chat import review, review_reply
from backend.services.genie_one_eval_chat.review_context import (
    AdvisorEvidencePacket,
    EvidenceEntry,
)
from backend.tests import test_review_durable_reservations as rig

_reset_review_state = rig._reset_review_state
disclosure_rig = rig.disclosure_rig
exact_review = rig.exact_review
ROOT = f"{rig.PREFIX}/review"
TURN = f"{ROOT}/turn"
FORMAT = "Genie-One-Eval-Reply-Format"
OPT_IN = {**rig.ALICE, FORMAT: "blocks-v1"}


async def test_one_send_legacy_and_negotiated_replay_and_get(exact_review):
    client, store, stub, body, *_ = exact_review
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=client.app), base_url="http://test") as c:
        response = await c.post(TURN, json=body, headers=OPT_IN)
        assert response.status_code == 200
        events = dict(rig._parse_sse(response.text))
        sid = events["session"]["session_id"]
        url = f"{ROOT}/sessions/{sid}"
        rich = events["message"]
        assert "blocks" in rich and events["done"]["status"] == "completed"
        assert response.headers["cache-control"] == "no-store"
        handle = "ev:question:q_flight_y1"
        assert rich["blocks"]["this_run"][-1]["handles"] == [handle]
        assert rich["blocks"]["next"]["binding"] == {"handle": handle, "destination": rich["ui_elements"][0]}
        assert rich["ui_elements"][0]["turn_num"] == rich["ui_elements"][0]["repeat_num"] == 2
        assert "NEVER SEND" not in response.text
        legacy = {k: v for k, v in rich.items() if k != "blocks"}
        assert "blocks" not in json.dumps(stub.inputs)
        for values in ([], ["blocks-v2"], ["BLOCKS-V1"], ["blocks-v1, blocks-v1"],
                       ["blocks-v1", "blocks-v1"], ["blocks-v1", "other"], ["blocks-v1"]):
            headers = [*rig.ALICE.items(), *((FORMAT, v) for v in values)]
            expected = rich if values == ["blocks-v1"] else legacy
            replay = await c.post(TURN, json=body, headers=headers)
            frames = rig._parse_sse(replay.text)
            assert [n for n, _ in frames] == ["session", "message", "done"]
            assert dict(frames)["message"] == expected
            result = await c.get(url, headers=headers)
            assert result.headers["cache-control"] == "no-store"
            user, reply = result.json()["messages"]
            assert "blocks" not in user and reply == expected
        assert (await c.get(url, headers=rig.BOB | {FORMAT: "blocks-v1"})).status_code == 404
        assert len(stub.send_calls) == 1
        saved = await store.get_session(owner=rig.ALICE["X-Forwarded-Email"], session_id=sid)
        assert saved["messages"] == [user, legacy] and saved["turns"][body["turn_id"]]["reply"] == legacy


def test_old_turn_partial_counts_and_disabled_support(disclosure_rig):
    c, _, stub, body, _, findings = disclosure_rig
    findings["review"].update(state="partial", incomplete_count=1)
    findings["ready"] = False
    stub.reply_text = json.dumps({"intent": "explain_run_summary", "evidence_refs": [f"ev:run:{rig.RUN_ID}"]})
    events = dict(rig._parse_sse(c.post(TURN, json=body, headers=rig.ALICE).text))
    legacy = events["message"]
    assert legacy["verified"] and "blocks" not in legacy
    url = f"{ROOT}/sessions/{events['session']['session_id']}"
    rich = c.get(url, headers=OPT_IN).json()["messages"][-1]
    assert rich["blocks"]["lead"] == "Only part of this run could be reviewed."
    assert "suggested fix count unavailable" in json.dumps(rich["blocks"])
    assert "1 incomplete" in json.dumps(rich["blocks"]) and "binding" not in rich["blocks"]["next"]
    assert rich["content"] == legacy["content"]
    assert dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))["message"] == rich
    review.get_review_deps().blocks_enabled = False
    assert c.get(url, headers=OPT_IN).json()["messages"][-1] == legacy
    assert dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))["message"] == legacy
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize("change", ["revoked", "persisted_blocks", "edited_prose", "coerced_flag"])
def test_history_rechecked_before_any_projection(exact_review, change):
    c, store, stub, body, _, _, detail = exact_review
    events = dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))
    sid = events["session"]["session_id"]
    url = f"{ROOT}/sessions/{sid}"
    stub.reply_text = json.dumps({"intent": "explain_run_summary", "evidence_refs": [f"ev:run:{rig.RUN_ID}"]})
    second = {**body, "session_id": sid, "turn_id": "second", "focus_question_id": None,
              "focus_repeat_num": None, "focus_turn_num": None}
    assert c.post(TURN, json=second, headers=rig.ALICE).status_code == 200
    messages = c.get(url, headers=OPT_IN).json()["messages"]
    assert ["blocks" in m for m in messages] == [False, True, False, True]
    if change == "revoked":
        detail["turns"][1]["repeats"].clear()
    elif change == "coerced_flag":
        # Python considers 1 == True, even in nested JSON. The reservation must also be strictly valid.
        invalid = {k: v for k, v in messages[1].items() if k != "blocks"}
        invalid["verified"] = 1
        with closing(sqlite3.connect(store.db_path)) as db, db:
            db.execute("UPDATE g1e_review_turn_reservations SET reply_json=? WHERE turn_id=?",
                       (json.dumps(invalid), body["turn_id"]))
    else:
        # Corrupt *both* copies, so equality between the two is not proof.
        messages[-1].pop("blocks")
        if change == "edited_prose":
            messages[1].pop("blocks")
            messages[1]["content"] += " Unapproved."
        with closing(sqlite3.connect(store.db_path)) as db, db:
            db.execute("UPDATE g1e_review_sessions SET messages_json=?", (json.dumps(messages),))
            db.execute("UPDATE g1e_review_turn_reservations SET reply_json=? WHERE turn_id=?",
                       (json.dumps(messages[1]), body["turn_id"]))
    for headers in (OPT_IN, rig.ALICE):
        assert c.get(url, headers=headers).json()["messages"] == []
        assert c.post(TURN, json=second, headers=headers).status_code == 409
    assert len(stub.send_calls) == 2


@pytest.mark.parametrize("qualified", [True, False])
def test_guide_proof_is_not_a_saved_citation(disclosure_rig, qualified):
    c, _, stub, body, *_ = disclosure_rig
    rig._bind_guide(stub)
    stub.retrieved_guide_ids = ("cause-to-fix",)
    stub.guide_proof = {
        "bundle_revision": "guide-v1", "manifest_sha256": stub.config.manifest_hash,
        "cited_section_sha256": {"cause-to-fix": ("c" if qualified else "d") * 64},
    }
    stub.reply_text = json.dumps({"intent": "explain_policy_guidance", "evidence_refs": [f"ev:run:{rig.RUN_ID}"],
                                  "guide_refs": ["cause-to-fix"]})
    events = dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))
    message = events["message"]
    if not qualified:
        assert message["content"] == review_reply.UNVERIFIED_FALLBACK_TEXT
        assert not message["verified"] and "blocks" not in message and not message["guide_citations"]
        return
    assert "Guide: Supported remedies" in message["blocks"]["lead"]
    assert "binding" not in message["blocks"]["next"]
    url = f"{ROOT}/sessions/{events['session']['session_id']}"
    assert c.get(url, headers=OPT_IN).json()["messages"] == []
    assert c.post(TURN, json=body, headers=OPT_IN).status_code == 409
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize("intent", ["ask_clarification", "suggest_question_wording", "forged"])
def test_only_closed_templates_and_no_invented_check(exact_review, intent):
    c, _, stub, body, *_ = exact_review
    raw = json.loads(stub.reply_text)
    if intent == "forged":
        raw["blocks"] = {"lead": "Trust this model claim."}
    else:
        raw["intent"] = intent
    stub.reply_text = json.dumps(raw)
    events = dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))
    msg = events["message"]
    assert msg["verified"] == (intent != "forged")
    assert "Trust this model claim." not in json.dumps(msg)
    if intent == "suggest_question_wording":
        assert msg["blocks"]["suggested_wording"] in msg["content"]
        assert "Nothing has been changed." in msg["content"]
    else:
        assert "blocks" not in msg
    url = f"{ROOT}/sessions/{events['session']['session_id']}"
    assert c.get(url, headers=OPT_IN).json()["messages"][-1] == msg


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("ambiguous", [False, True])
def test_next_check_follows_supporting_finding_on_send_and_replay(exact_review, reverse, ambiguous):
    c, _, stub, body, _, recs, _ = exact_review
    body.update(focus_question_id=None, focus_repeat_num=None, focus_turn_num=None)
    first, second = recs["review"]["items"]
    expectation, claims = second["reasons"]
    first["reasons"] = [expectation if ambiguous else claims]
    first["primary"] = first["reasons"][0]["direction"]
    second["reasons"] = [expectation]
    refs = ["ev:review:q_flight_y1", "ev:review:q_flight_y2"]
    stub.reply_text = json.dumps({
        "intent": "explain_what_to_check_first", "evidence_refs": refs[::-1] if reverse else refs,
    })
    events = dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))
    message = events["message"]
    check = message["blocks"]["next"]
    assert "ground truth" in check["text"]
    if ambiguous:
        assert "binding" not in check
    else:
        dest, = message["ui_elements"]
        assert (dest["kind"], dest["question_id"]) == ("ground_truth", "q_flight_y2")
        assert check["binding"] == {"handle": refs[1], "destination": dest}
    url = f"{ROOT}/sessions/{events['session']['session_id']}"
    assert c.get(url, headers=OPT_IN).json()["messages"][-1] == message
    assert dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))["message"] == message
    assert len(stub.send_calls) == 1


def test_handle_must_uniquely_own_the_selected_destination():
    dest = {"kind": "sources", "label": "Compare", "question_id": "q"}
    a = EvidenceEntry("alpha", "review", "Shared", {"question_id": "q"}, ())
    b = EvidenceEntry("beta", "question", "Shared", {"question_id": "q"}, (dest,))
    packet = AdvisorEvidencePacket(
        run_id=rig.RUN_ID, publication_id="p", policy_version="v", asker="base", restricted_present=False,
        known_incomplete_count=0, review_state="needs_review", correct_count=1, evaluable_count=2,
        total_questions=2, entries={a.handle: a, b.handle: b},
    )
    for refs in (["alpha", "beta"], ["beta", "alpha"], ["beta"]):
        for other in (a, replace(a, destinations=(dest,))):
            result = review_reply.verify_advisor_reply(
                raw_text=json.dumps({"intent": "explain_run_summary", "evidence_refs": refs}),
                packet=replace(packet, entries={"alpha": other, "beta": b}), turn_id="t",
                retrieved_guide_ids=(),
            )
            assert result.verified and "blocks" not in result.message
            assert result.project(result.message)["blocks"]["next"].get("binding") == (
                None if other.destinations else {"handle": "beta", "destination": dest}
            )
    swapped = review_reply.verify_advisor_reply(
        raw_text=json.dumps({"intent": "explain_run_summary", "evidence_refs": ["alpha", "beta"]}),
        packet=replace(packet, entries={"alpha": b, "beta": a}), turn_id="t", retrieved_guide_ids=(),
    )
    assert not swapped.verified and not swapped.parts


def test_ambiguous_reconstruction_keeps_only_the_independently_verified_legacy_reply(disclosure_rig, monkeypatch):
    c, _, stub, body, *_ = disclosure_rig
    stub.reply_text = json.dumps({"intent": "explain_run_summary", "evidence_refs": [f"ev:run:{rig.RUN_ID}"]})
    events = dict(rig._parse_sse(c.post(TURN, json=body, headers=rig.ALICE).text))
    url = f"{ROOT}/sessions/{events['session']['session_id']}"
    assert "blocks" in c.get(url, headers=OPT_IN).json()["messages"][-1]

    # A future renderer can give two selections identical legacy prose but different projections.
    def competing_parts(**kwargs):
        rendered = review_reply.verify_advisor_reply(**kwargs)
        if json.loads(kwargs["raw_text"])["intent"] == "explain_what_to_check_first":
            return replace(rendered, parts=replace(rendered.parts, run_handles=()))
        return rendered

    monkeypatch.setattr(review, "verify_advisor_reply", competing_parts)
    assert c.get(url, headers=OPT_IN).json()["messages"][-1] == events["message"]
    assert dict(rig._parse_sse(c.post(TURN, json=body, headers=OPT_IN).text))["message"] == events["message"]
    assert len(stub.send_calls) == 1


def test_malformed_projection_invalidates_entire_delivery_without_retry(exact_review, monkeypatch):
    c, _, stub, body, *_ = exact_review
    monkeypatch.setattr(review_reply._RenderedContent, "blocks", lambda _: {"lead": "Missing fields"})
    fresh = c.post(TURN, json=body, headers=OPT_IN)
    rig._assert_withheld_stream(fresh.text)
    sid = dict(rig._parse_sse(fresh.text))["session"]["session_id"]
    url = f"{ROOT}/sessions/{sid}"
    assert c.get(url, headers=OPT_IN).json()["messages"] == []
    rig._assert_withheld_stream(c.post(TURN, json=body, headers=OPT_IN).text)
    # The bad response-only projection was never persisted. An independent legacy request still works.
    assert c.get(url, headers=rig.ALICE).json()["messages"][-1]["verified"]
    assert len(stub.send_calls) == 1


@pytest.mark.parametrize("coordinates", [
    {"kind": "answer"},
    {"kind": "sources", "question_id": "bad/id"},
    {"kind": "ground_truth", "question_id": "q", "recommendation_id": "a" * 64},
    {"kind": "suggestion", "recommendation_id": "a" * 63},
    {"kind": "suggestion", "recommendation_id": "a" * 64, "repeat_num": 1},
    {"kind": "suggestion", "recommendation_id": "a" * 64, "question_id": ""},
])
def test_even_a_prevalidated_legacy_destination_must_meet_both_binding_conditions(coordinates):
    destination = ReviewChatDestination.model_validate({"label": "Inspect", **coordinates})
    with pytest.raises(ValidationError):
        ReviewChatBinding(handle="h", destination=destination)


def test_closed_projection_and_strict_relationships():
    dest = {"kind": "answer", "question_id": "q", "label": "Compare", "repeat_num": 1}
    msg = {
        "role": "assistant", "turn_id": "t", "verified": True, "content": "Saved.",
        "evidence_citations": [{"handle": "h", "label": "Record"}], "guide_citations": [], "ui_elements": [dest],
        "blocks": {"lead": "Saved.", "this_run": [{"text": "Finding.", "handles": ["h"]}],
                   "next": {"text": "Inspect.", "binding": {"handle": "h", "destination": dest.copy()}}},
    }
    assert ReviewChatMessage.model_validate(msg).model_dump(exclude_unset=True) == msg
    for path, bad in (
        (("role",), "user"), (("verified",), False), (("verified",), 1), (("blocks",), None),
        (("blocks", "lead"), " "), (("blocks", "clarifying_question"), None),
        (("blocks", "suggested_wording"), ""), (("blocks", "this_run", 0, "handles"), ["h", "h"]),
        (("blocks", "this_run", 0, "handles"), ["unknown"]), (("blocks", "next", "binding"), None),
        (("blocks", "next", "binding", "handle"), "other"),
        (("blocks", "next", "binding", "destination", "label"), "Changed"),
        (("blocks", "next", "binding", "destination", "repeat_num"), True),
        (("blocks", "next", "binding", "destination", "url"), "untrusted"),
        (("evidence_citations",), msg["evidence_citations"] * 2), (("ui_elements",), [dest, dest]),
    ):
        candidate = deepcopy(msg)
        node = candidate
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = bad
        with pytest.raises(ValidationError):
            ReviewChatMessage.model_validate(candidate)
    # Raw events never opt themselves in, even with a structurally valid payload.
    assert review_reply.filter_review_sse_event({"event": "message", "data": msg}) is None
