"""The panel's notes (request h2-events, ChatTurnRequest.notes). A note says what a button already did; it never
acts. The turn checks each against the store as the caller before linking the draft's saved version or a run to the
session, tells the agent in one line, and sends run_linked for a linked run."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from backend.models import ChatNote
from backend.services import genie_one_eval_drafts as drafts
from backend.services.genie_one_eval_chat import notes
from backend.services.genie_one_eval_chat.session import ChatSession

DRAFT = "d0" * 16
RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"
REF = "/Volumes/main/g1e/question_sets/chat-draft-r3.yaml"
OWNER = "alice@example.com"


@pytest.fixture
def store(monkeypatch):
    seen = {"read": [], "ref": [], "run": [], "status": "queued", "run_ref": REF}
    draft = SimpleNamespace(draft_id=DRAFT, revision=3, owner=OWNER, benchmark_id=None)
    seen["draft"] = draft

    async def read_draft(settings, draft_id, caller):
        seen["read"].append((draft_id, caller))
        if caller != draft.owner or draft_id != DRAFT:
            raise drafts.DraftNotFound()
        return draft

    monkeypatch.setattr(drafts, "read_draft", read_draft)
    settings = SimpleNamespace(catalog="main", schema="g1e")
    monkeypatch.setattr(notes, "load_settings", lambda: settings)
    monkeypatch.setattr(notes.question_sets, "is_file_ref", lambda s, ref: seen["ref"].append(ref) or ref == REF)
    monkeypatch.setattr(notes.results, "run_progress", lambda s, run_id: seen["run"].append(run_id) or (
        SimpleNamespace(run_id=run_id, status=seen["status"]) if run_id == RUN else None))
    # chat-3ac (lane M18 finding 4): the run's own question set, read to check a run_started note.
    monkeypatch.setattr(notes.results, "run_detail", lambda s, run_id: (
        SimpleNamespace(run=SimpleNamespace(run_id=run_id, question_set_ref=seen["run_ref"])) if run_id == RUN else None))
    return seen


def apply(session, raw: list[dict], token: str = ""):
    return asyncio.run(notes.apply(session, [ChatNote.model_validate(n) for n in raw], user_token=token))


def _session(**over):
    return ChatSession(session_id="c" * 32, owner=OWNER, draft_id=DRAFT, draft_revision=3, **over)


def test_a_saved_draft_is_linked_after_checking_it_as_the_caller(store):
    s = _session()

    out = apply(s, [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": REF}])

    assert store["read"] == [(DRAFT, OWNER)] and store["ref"] == [REF]
    assert (s.saved_revision, s.saved_ref) == (3, REF)
    assert out.lines == ["The user saved revision 3 of the draft as a new version of its benchmark."]
    assert out.events == []


def test_someone_else_s_draft_is_refused_and_nothing_linked(store):
    s = _session()
    s.owner = "bob@example.com"

    with pytest.raises(notes.BadNote) as e:
        apply(s, [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": REF}])

    assert e.value.index == 0
    assert s.saved_ref is None


def test_adr112_a_save_into_a_benchmark_is_linked_by_its_version_s_dataset(store, monkeypatch):
    """Save writes a benchmark version, and its reply's question_set_ref is the version's dataset, not a YAML
    file; the panel's draft_saved note names it, and the turn must still link it."""
    monkeypatch.setattr(notes.question_sets, "is_file_ref", lambda s, ref: False)
    ref = "main.g1e.benchmark_chat_questions__b2"  # mlflow_conventions' benchmark version dataset
    s = _session()

    out = apply(s, [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": ref}])

    assert (s.saved_revision, s.saved_ref) == (3, ref)
    assert len(out.lines) == 1


def test_v_a_draft_the_panel_opened_is_read_as_its_owner_then_adopted(store):
    """Request v: the panel opened a draft (Save into, or a CSV with no draft yet); the session adopts it, so the
    agent's next edit goes to that draft, not a second one."""
    s = ChatSession(session_id="c" * 32, owner=OWNER)

    out = apply(s, [{"kind": "draft_opened", "draft_id": DRAFT}])

    assert store["read"] == [(DRAFT, OWNER)]
    assert (s.draft_id, s.draft_revision) == (DRAFT, 3)
    assert len(out.lines) == 1 and "read_draft" in out.lines[0]


def test_v_a_draft_that_isn_t_the_caller_s_is_refused_and_nothing_adopted(store):
    s = ChatSession(session_id="c" * 32, owner="bob@example.com")

    with pytest.raises(notes.BadNote):
        apply(s, [{"kind": "draft_opened", "draft_id": DRAFT}])

    assert s.draft_id is None


def test_a_ref_that_isn_t_a_question_set_file_is_refused(store):
    s = _session()

    with pytest.raises(notes.BadNote):
        apply(s, [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": "/etc/x"}])

    assert s.saved_ref is None


def test_m18_a_save_into_a_benchmark_names_that_benchmark_s_own_dataset(store, monkeypatch):
    """chat-3ac (lane M18 finding 4): a draft that saves into a benchmark links only that benchmark's dataset."""
    monkeypatch.setattr(notes.question_sets, "is_benchmark_ref", lambda s, ref: ref.startswith("main.g1e.benchmark_"))
    monkeypatch.setattr(notes.question_sets, "benchmark_key_of", lambda ref: ref.split("benchmark_", 1)[1].split("__", 1)[0])
    store["draft"].benchmark_id = "q4_sales"
    s = _session()

    with pytest.raises(notes.BadNote):
        apply(s, [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": "main.g1e.benchmark_other__v2"}])
    assert s.saved_ref is None

    apply(s, [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": "main.g1e.benchmark_q4_sales__v2"}])
    assert s.saved_ref == "main.g1e.benchmark_q4_sales__v2"


def test_m18_a_draft_that_saves_into_a_benchmark_never_links_a_yaml_file(store):
    store["draft"].benchmark_id = "q4_sales"

    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": REF}])


def test_m18_a_started_run_must_ask_the_saved_version(store):
    """chat-3ac (lane M18 finding 4): run_started links a run only if it asks the version the session saved."""
    store["run_ref"] = "main.g1e.benchmark_other__v1"
    s = _session(saved_ref=REF)

    with pytest.raises(notes.BadNote):
        apply(s, [{"kind": "run_started", "run_id": RUN}])
    assert s.run_ids == []


def test_m18_a_started_run_with_nothing_saved_is_refused(store):
    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "run_started", "run_id": RUN}])


def test_m18_a_save_and_its_run_in_one_turn_link_together(store):
    s = _session()

    apply(s, [{"kind": "draft_saved", "draft_id": DRAFT, "revision": 3, "question_set_ref": REF},
              {"kind": "run_started", "run_id": RUN}])

    assert s.saved_ref == REF and s.run_ids == [RUN]


def test_3af_a_confirm_card_edit_is_told_with_its_revision_and_the_agent_reads_before_it_goes_on(store):
    """ADR-113 inc. 4 (api 1.126): draft_edited, the person's own edit from the agent's card; the draft read
    as its owner must have that revision."""
    s = _session()

    out = apply(s, [{"kind": "draft_edited", "draft_id": DRAFT, "revision": 3}])

    assert store["read"] == [(DRAFT, OWNER)]
    assert len(out.lines) == 1 and "read_draft" in out.lines[0] and "3" in out.lines[0]
    assert s.draft_revision == 3  # the agent's next edit names the revision the person's made


def test_3af_a_draft_edited_note_for_a_revision_the_draft_hasn_t_reached_is_refused(store):
    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "draft_edited", "draft_id": DRAFT, "revision": 9}])


def test_3af_a_draft_edited_note_for_someone_else_s_draft_is_refused(store):
    s = _session()
    s.owner = "bob@example.com"

    with pytest.raises(notes.BadNote):
        apply(s, [{"kind": "draft_edited", "draft_id": DRAFT, "revision": 3}])


def test_a_started_run_is_linked_once_and_sends_run_linked(store):
    s = _session(saved_ref=REF)

    out = apply(s, [{"kind": "run_started", "run_id": RUN}, {"kind": "run_started", "run_id": RUN}])

    assert s.run_ids == [RUN]
    assert out.events == [{"event": "run_linked", "data": {"run_id": RUN}}]
    assert len(out.lines) == 1


def test_c3w3_a_started_run_is_named_by_its_run_id_never_left_to_the_newest(store):
    """C3W3: the agent read the newest run, an earlier failed one, before the new run existed."""
    out = apply(_session(saved_ref=REF), [{"kind": "run_started", "run_id": RUN}])

    line = out.lines[0]
    assert RUN in line and "queued" in line
    assert "don't poll" in line.lower() and "run_id" in line


def test_c3w1_a_run_started_again_adds_nothing(store):
    s = _session(saved_ref=REF)
    apply(s, [{"kind": "run_started", "run_id": RUN}])
    store["status"] = "succeeded"

    out = apply(s, [{"kind": "run_started", "run_id": RUN}])

    assert (out.lines, out.events, s.run_ids) == ([], [], [RUN])


# ── api 1.92: the three new kinds, each checked as the caller before the agent is told ─────────

def test_run_finished_says_the_run_ended_naming_it_after_checking_its_status(store):
    store["status"] = "succeeded"

    out = apply(_session(), [{"kind": "run_finished", "run_id": RUN, "status": "succeeded"}])

    assert store["run"] == [RUN]
    assert len(out.lines) == 1 and RUN in out.lines[0] and "succeeded" in out.lines[0] and "run_results" in out.lines[0]
    assert out.events == []


@pytest.mark.parametrize("stored", ["running", "failed"])
def test_run_finished_that_the_store_doesn_t_bear_out_is_refused(store, stored):
    store["status"] = stored

    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "run_finished", "run_id": RUN, "status": "succeeded"}])


def test_run_finished_for_an_unknown_run_is_refused(store):
    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "run_finished", "run_id": "c0ffee00-feed-4ace-8bad-decafbad0009", "status": "failed"}])


ANSWER = f"{RUN}:q1:1"


@pytest.fixture
def verdicts(monkeypatch):
    seen = {"calls": [], "current": "right", "refuse": None}

    def read(settings, user_token, ref):
        seen["calls"].append((user_token, ref))
        if seen["refuse"] is not None:
            raise seen["refuse"]
        return {"ref": ref, "verdict": seen["current"], "assessment_id": "a1", "trace_id": "tr-1"}

    monkeypatch.setattr(notes.live_ask, "read_verdict_for_caller", read)
    return seen


def test_verdict_recorded_is_read_back_as_the_caller_then_told(store, verdicts):
    out = apply(_session(), [{"kind": "verdict_recorded", "observation_ref": ANSWER, "verdict": "right"}], token="tok")

    assert verdicts["calls"] == [("tok", ANSWER)]
    assert len(out.lines) == 1 and "Right" in out.lines[0] and "q1" in out.lines[0]


def test_verdict_recorded_that_isn_t_the_caller_s_current_verdict_is_refused(store, verdicts):
    verdicts["current"] = "wrong"

    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "verdict_recorded", "observation_ref": ANSWER, "verdict": "right"}], token="tok")


def test_verdict_recorded_on_an_answer_the_caller_can_t_see_is_refused(store, verdicts):
    verdicts["refuse"] = notes.live_ask.LiveAskNotFound()

    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "verdict_recorded", "observation_ref": ANSWER, "verdict": "wrong"}], token="tok")


def test_sources_corrected_reads_the_draft_as_its_owner_then_tells(store):
    out = apply(_session(), [{"kind": "sources_corrected", "draft_id": DRAFT, "question_id": "q1", "revision": 3}])

    assert store["read"] == [(DRAFT, OWNER)]
    assert out.lines == ["The user corrected the expected sources of question q1 (revision 3 of the draft)."]


def test_sources_corrected_on_someone_else_s_draft_or_a_later_revision_is_refused(store):
    s = _session()
    s.owner = "bob@example.com"
    with pytest.raises(notes.BadNote):
        apply(s, [{"kind": "sources_corrected", "draft_id": DRAFT, "question_id": "q1", "revision": 3}])
    with pytest.raises(notes.BadNote):
        apply(_session(), [{"kind": "sources_corrected", "draft_id": DRAFT, "question_id": "q1", "revision": 9}])


def test_a_retest_note_is_the_only_one_told_as_a_retest(store, verdicts):
    """Lane V's hazard: a kind notes.py didn't name fell through to "a retest started"."""
    store["status"] = "succeeded"
    out = apply(_session(), [{"kind": "verdict_recorded", "observation_ref": ANSWER, "verdict": "right"},
                             {"kind": "sources_corrected", "draft_id": DRAFT, "question_id": "q1", "revision": 3},
                             {"kind": "run_finished", "run_id": RUN, "status": "succeeded"}], token="tok")

    assert not any("retest" in line for line in out.lines)
    assert len(out.lines) == 3  # each kind has its own line
    assert "judged" in out.lines[0] and "expected sources" in out.lines[1] and "has ended" in out.lines[2]


def test_an_unknown_run_is_refused(store):
    with pytest.raises(notes.BadNote) as e:
        apply(_session(), [{"kind": "fact_confirmed", "draft_id": DRAFT, "question_id": "q1"},
                                 {"kind": "run_started", "run_id": "c0ffee00-feed-4ace-8bad-decafbad0009"}])

    assert e.value.index == 1


def test_the_other_notes_only_tell_the_agent(store):
    s = _session()

    out = apply(s, [{"kind": "fact_confirmed", "draft_id": DRAFT, "question_id": "q1"},
                          {"kind": "fix_marked_applied", "recommendation_id": "ab" * 32},
                          {"kind": "retest_started", "run_id": RUN}])

    assert out.lines == ["The user confirmed an expected fact for question q1.",
                         "The user marked a fix applied.",
                         "The user started a retest of applied fixes."]
    assert out.events == [] and s.run_ids == []


def test_a_note_s_shape_is_the_contract_s():
    from pydantic import ValidationError

    for bad in ({"kind": "saved_everything"}, {"kind": "draft_saved", "draft_id": "not-hex"},
                {"kind": "fact_confirmed", "question_id": "q1", "extra": 1}):
        with pytest.raises(ValidationError):
            ChatNote.model_validate(bad)


def test_no_notes_change_nothing(store):
    s = _session()

    out = apply(s, [])

    assert (out.lines, out.events, s.run_ids, s.saved_ref) == ([], [], [], None)


# ── chat-3ah (the human's walk): the live card's own events, told to the agent ─────────────────────────────────────

@pytest.fixture
def answers(monkeypatch):
    """GET /ask/{ref}'s reader as the caller (the core's one access rule): anyone else's ref, or an unknown one, refused."""
    seen = {"calls": [], "refuse": None}

    def read(settings, user_token, ref, **kw):
        seen["calls"].append((user_token, ref))
        if seen["refuse"] is not None:
            raise seen["refuse"]
        return {"ref": ref, "question_id": "q1", "status": "completed"}

    monkeypatch.setattr(notes.live_ask, "read_answer_for_caller", read)
    return seen


def live(kind: str, **over) -> dict:
    """A live card's note, as api 1.130 names it, checked by the contract (ChatNote)."""
    return {"kind": kind, "question_id": "q1", "observation_ref": ANSWER, **over}


def apply_built(session, raw: list, token: str = ""):
    return apply(session, raw, token=token)


def test_3ai_the_contract_takes_each_live_kind_with_its_own_fields():
    ChatNote.model_validate(live("live_asked"))
    ChatNote.model_validate(live("live_answered", status="completed"))
    with pytest.raises(ValueError):
        ChatNote.model_validate(live("live_answered"))  # its status is required
    with pytest.raises(ValueError):
        ChatNote.model_validate(live("live_answered", status="succeeded"))  # a run's status, not an answer's


def test_3ah_live_asked_is_checked_as_the_caller_and_tells_the_agent_genie_one_is_answering(store, answers):
    out = apply_built(_session(), [live("live_asked")], token="tok")

    assert answers["calls"] == [("tok", ANSWER)]
    assert out.lines == [notes.LIVE_ASKED_LINE.format(question_id="q1")]


def test_3ah_live_answered_tells_the_agent_the_answer_is_shown_and_to_wait_for_the_verdict(store, answers):
    out = apply_built(_session(), [live("live_answered", status="completed")], token="tok")

    assert out.lines == [notes.LIVE_ANSWERED_LINE.format(question_id="q1", status="completed")]


@pytest.mark.parametrize("why", [notes.live_ask.LiveAskNotFound(), notes.live_ask.LiveAskUnauthorized()])
def test_3ah_a_live_note_for_someone_else_s_answer_or_an_unknown_one_is_refused(store, answers, why):
    answers["refuse"] = why

    with pytest.raises(notes.BadNote):
        apply_built(_session(), [live("live_asked")], token="tok")


def test_l3_53_a_right_s_note_asks_for_no_restatement_of_what_the_card_showed(store, verdicts):
    from backend.services.genie_one_eval_chat.prompts import SHOWN_ONCE_RULE

    right = apply(_session(), [{"kind": "verdict_recorded", "observation_ref": ANSWER, "verdict": "right"}], token="tok")

    assert SHOWN_ONCE_RULE in right.lines[0]
    assert "say so" not in right.lines[0]  # the old ask, which had the agent restate the card's "Kept as …"


def test_l3_53_the_prompt_asks_for_no_restatement_after_a_right():
    from backend.services.genie_one_eval_chat.prompts import LIVE_ORDER_RULE, SHOWN_ONCE_RULE, SYSTEM_PROMPT

    assert SHOWN_ONCE_RULE in LIVE_ORDER_RULE and LIVE_ORDER_RULE in SYSTEM_PROMPT
    assert "say so and go on" not in SYSTEM_PROMPT


def test_3ah_the_prompt_orders_the_live_ask_first_and_never_asks_for_an_answer_before_it():
    from backend.services.genie_one_eval_chat.prompts import LIVE_ORDER_RULE, SYSTEM_PROMPT

    assert LIVE_ORDER_RULE in SYSTEM_PROMPT
    assert "if you know it" not in SYSTEM_PROMPT  # the old ask, before the person had seen Genie One's answer
