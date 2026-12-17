"""The agent's draft tools, on the drafts module (``genie_one_eval_drafts``; api 1.86's Draft, DraftEdit and
SavedVersion).

The fake below stands in for the module's four public calls (coroutines, with their exact signatures), raising its
real refusal classes and returning real ``Draft`` models. The agent edits the draft only: it may
create it, add, edit and remove questions, and propose facts for the user to confirm; saving and running are the
panel's buttons, which it asks for. It never sets expected facts itself (C3r: the user confirms each), and it never
checks a fact's kind (the question_set validator does, once, for both faces).
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from backend.models import Draft
from backend.services import genie_one_eval_drafts as drafts
from backend.services.genie_one_eval_chat import draft_tools
from backend.services.genie_one_eval_chat.session import ChatSession

DRAFT = "d0" * 16
OWNER = "alice@example.com"


def _q(qid: str, text: str, **over) -> dict:
    return {"id": qid, "question": text, "expected_answer": over.get("expected_answer"),
            "expected_facts": over.get("expected_facts", []), "expected_sources": over.get("expected_sources", [])}


class FakeDrafts:
    """The module's calls, recording each (edits as the fields they set), over one in-memory draft."""

    def __init__(self):
        self.calls: list[tuple] = []
        self.draft = SimpleNamespace(draft_id=DRAFT, name="Chat questions", owner=OWNER, revision=1, questions=[])
        self.refuse: Exception | None = None

    def _out(self) -> Draft:
        d = self.draft
        return Draft.model_validate({"draft_id": d.draft_id, "name": d.name, "owner": d.owner, "revision": d.revision,
                                     "questions": d.questions, "created_at": "2026-12-02T10:00:00Z",
                                     "updated_at": "2026-12-02T10:05:00Z"})

    def _check(self, caller):
        if self.refuse is not None:
            raise self.refuse
        if caller != self.draft.owner:
            raise drafts.DraftNotFound()

    async def create_draft(self, settings, owner, name):
        self.calls.append(("create_draft", owner, name))
        if self.refuse is not None:
            raise self.refuse
        self.draft.owner, self.draft.name = owner, name
        return self._out()

    async def read_draft(self, settings, draft_id, caller):
        self.calls.append(("read_draft", draft_id, caller))
        self._check(caller)
        return self._out()

    async def edit_draft(self, settings, draft_id, revision, edits, caller):
        sets = [e.model_dump(exclude_unset=True) for e in edits]
        self.calls.append(("edit_draft", draft_id, revision, sets, caller))
        self._check(caller)
        if revision != self.draft.revision:
            raise drafts.StaleRevision()
        for e in sets:
            if e["op"] == "add":
                self.draft.questions.append(_q(e["question_id"], e["question"], expected_answer=e.get("expected_answer")))
            elif e["op"] == "edit":
                q = next(q for q in self.draft.questions if q["id"] == e["question_id"])
                q.update({k: e[k] for k in ("question", "expected_answer") if k in e})
            else:
                self.draft.questions = [q for q in self.draft.questions if q["id"] != e["question_id"]]
        self.draft.revision += 1
        return self._out()

    async def save_draft(self, settings, draft_id, revision, caller):
        raise AssertionError("the agent never saves (D2)")


@pytest.fixture
def fake(monkeypatch):
    f = FakeDrafts()
    for name in ("create_draft", "read_draft", "edit_draft", "save_draft"):
        monkeypatch.setattr(drafts, name, getattr(f, name))
    monkeypatch.setattr(draft_tools, "load_settings", lambda: SimpleNamespace(catalog="main", schema="g1e"))
    return f


def run(name, args, session):
    return asyncio.run(draft_tools.run(name, args, session))


def _session(**over) -> ChatSession:
    return ChatSession(session_id="c" * 32, owner=OWNER, **over)


def test_phase_2a_the_tool_and_the_prompt_say_an_expected_answer_is_graded():
    """ADR-112 2a: the correctness judge grades an expected answer; nothing may tell the agent it's never graded."""
    from backend.services.genie_one_eval_chat.prompts import SYSTEM_PROMPT

    add = next(t for t in draft_tools.TOOL_DEFINITIONS if t["function"]["name"] == "add_questions")
    text = (str(add) + SYSTEM_PROMPT).lower()
    assert "never graded" not in text and "text only" not in text
    assert "graded" in str(add).lower() and "an expected answer is graded" in SYSTEM_PROMPT.lower()


def test_hg1_nothing_tells_the_agent_a_judge_must_be_calibrated_first():
    """Human ground truth decides; the correctness judge's verdict counts with no calibration gate."""
    from backend.services.genie_one_eval_chat.prompts import SYSTEM_PROMPT

    text = (str(draft_tools.TOOL_DEFINITIONS) + SYSTEM_PROMPT).lower()
    assert "calibrat" not in text


def test_the_draft_tools_never_save_run_or_set_facts():
    names = sorted(t["function"]["name"] for t in draft_tools.TOOL_DEFINITIONS)

    assert names == ["add_questions", "ask_to_run", "ask_to_save", "edit_question", "offer_try", "propose_facts",
                     "read_draft", "remove_question", "set_expected_sources", "set_expected_tools"]
    for t in draft_tools.TOOL_DEFINITIONS:
        assert "expected_facts" not in str(t["function"]["parameters"])


def test_with_no_draft_yet_read_says_so_and_calls_nothing(fake):
    assert run("read_draft", {}, _session()) == {"draft": None}
    assert fake.calls == []


def test_the_first_question_creates_the_caller_s_draft(fake):
    s = _session()

    out = run("add_questions", {"questions": [
        {"question": "What was revenue in October?", "expected_answer": "About 4.2 million dollars."}]}, s)

    assert fake.calls[0] == ("create_draft", OWNER, "Chat questions")
    assert fake.calls[1] == ("edit_draft", DRAFT, 1, [{"op": "add", "question_id": "q1",
                                                        "question": "What was revenue in October?",
                                                        "expected_answer": "About 4.2 million dollars."}], OWNER)
    assert out["draft"]["revision"] == 2
    assert out["draft"]["questions"] == [{"id": "q1", "question": "What was revenue in October?",
                                          "expected_answer": "About 4.2 million dollars.", "expected_facts": [],
                                          "expected_sources": []}]
    assert out["changed"] == {"draft_id": DRAFT, "revision": 2}


def test_chat_3t_adding_questions_offers_the_first_new_one_live_at_once(fake):
    """The demo's first step: a typed question streams its live answer next, before any sources search."""
    fake.draft.questions = [_q("q1", "Earlier?")]
    s = _session(draft_id=DRAFT, draft_revision=1)

    out = run("add_questions", {"questions": [{"question": "Revenue last quarter?"}, {"question": "Stores?"}]}, s)

    assert out.get("offered") == {"action": "try_question", "draft_id": DRAFT, "question_id": "q2", "question": "Revenue last quarter?"}


def test_chat_3t_a_refused_add_offers_nothing(fake):
    fake.refuse = drafts.DraftInvalid("edits[0].question", "must not be empty")

    out = run("add_questions", {"questions": [{"question": " "}]}, _session(draft_id=DRAFT, draft_revision=1))

    assert "offered" not in out


def test_more_questions_take_the_next_free_ids_at_the_revision_the_agent_last_saw(fake):
    fake.draft.questions = [_q("q1", "a"), _q("q3", "b")]
    fake.draft.revision = 4
    s = _session(draft_id=DRAFT, draft_revision=4)

    run("add_questions", {"questions": [{"question": "c"}, {"question": "d"}]}, s)

    _, _, revision, edits, _ = fake.calls[-1]
    assert revision == 4
    assert [e["question_id"] for e in edits] == ["q4", "q5"]
    assert all("expected_answer" not in e for e in edits)


def test_reading_and_writing_record_the_revision_the_agent_saw(fake):
    fake.draft.questions = [_q("q1", "a")]
    fake.draft.revision = 6
    s = _session(draft_id=DRAFT, draft_revision=4)

    run("read_draft", {}, s)
    assert s.draft_revision == 6
    run("edit_question", {"question_id": "q1", "question": "b"}, s)  # chat-3ac: a removal is the person's card now
    assert s.draft_revision == 7


def test_a_stale_revision_says_the_user_changed_it_and_never_retries(fake):
    fake.draft.revision = 5
    s = _session(draft_id=DRAFT, draft_revision=4)

    out = run("edit_question", {"question_id": "q1", "question": "x"}, s)

    assert out["error"] == "stale_revision"
    assert [c[0] for c in fake.calls] == ["edit_draft"]


def test_an_edit_names_the_question(fake):
    """chat-3ac (lane M18 finding 2): a removal is offered as the person's card (test_chat_untrusted), never edited here."""
    fake.draft.questions = [_q("q1", "old")]
    s = _session(draft_id=DRAFT, draft_revision=1)

    run("edit_question", {"question_id": "q1", "question": "new", "expected_answer": None}, s)

    assert fake.calls[0][3] == [{"op": "edit", "question_id": "q1", "question": "new", "expected_answer": None}]


def test_an_edit_that_names_nothing_to_change_is_refused_before_any_call(fake):
    out = run("edit_question", {"question_id": "q1"}, _session(draft_id=DRAFT, draft_revision=1))

    assert out["error"] == "nothing_to_change"
    assert fake.calls == []


def test_a_refused_field_is_named(fake):
    fake.refuse = drafts.DraftInvalid("edits[0].question", "must not be empty")

    out = run("edit_question", {"question_id": "q1", "question": " "}, _session(
        draft_id=DRAFT, draft_revision=1))

    assert out == {"error": "invalid", "field": "edits[0].question",
                   "message": "The draft refused edits[0].question."}


def test_without_lakebase_it_says_drafts_aren_t_available(fake):
    fake.refuse = drafts.DraftsUnavailable()

    assert run("add_questions", {"questions": [{"question": "a"}]}, _session())["error"] == "unavailable"


def test_3ak_no_lakebase_is_a_lasting_refusal_the_agent_never_offers_to_retry(fake):
    """The human's walk: on an install without Lakebase the agent offered "Try again later"; waiting never clears it."""
    from backend.services.genie_one_eval_chat.prompts import LASTING_ERROR_RULE, SYSTEM_PROMPT

    fake.refuse = drafts.DraftsUnavailable()

    out = run("add_questions", {"questions": [{"question": "a"}]}, _session())

    assert out["error"] == "unavailable" and out.get("lasting") is True
    assert "Setup and access" in out["message"]
    assert LASTING_ERROR_RULE in SYSTEM_PROMPT


def test_3ak_a_stale_revision_isn_t_lasting(fake):
    fake.draft.revision = 5

    out = run("edit_question", {"question_id": "q1", "question": "x"}, _session(draft_id=DRAFT, draft_revision=4))

    assert out["error"] == "stale_revision" and "lasting" not in out


def test_someone_else_s_draft_is_not_found(fake):
    fake.draft.owner = "bob@example.com"

    out = run("read_draft", {}, _session(draft_id=DRAFT, draft_revision=1))

    assert out["error"] == "not_found"


def test_proposing_facts_writes_nothing_and_leaves_their_kind_to_the_validator(fake):
    fake.draft.questions = [_q("q1", "Revenue in October?")]
    s = _session(draft_id=DRAFT, draft_revision=1)

    out = run("propose_facts", {"question_id": "q1", "facts": ["4.2 million", "roughly a lot"]}, s)

    assert out == {"question_id": "q1", "proposed": ["4.2 million", "roughly a lot"],
                   "message": "Shown to the user, who confirms each fact in the panel."}
    assert [c[0] for c in fake.calls] == ["read_draft"]


def test_proposing_facts_for_a_question_the_draft_doesn_t_hold_is_refused(fake):
    out = run("propose_facts", {"question_id": "q9", "facts": ["1"]}, _session(
        draft_id=DRAFT, draft_revision=1))

    assert out["error"] == "no_such_question"


def test_cd2_picked_sources_are_one_draft_edit_with_the_contract_s_kinds(fake):
    """Request r: a picked asset's kind becomes its expected-source kind through contracts.expected_source_kind."""
    fake.draft.questions = [_q("q1", "Revenue in October?")]
    s = _session(draft_id=DRAFT, draft_revision=1)

    out = run("set_expected_sources", {"question_id": "q1", "sources": [
        {"asset_kind": "table", "ref": "main.sales.orders"}, {"asset_kind": "metric_view", "ref": "main.sales.revenue"},
        {"asset_kind": "genie_agent", "ref": "0123456789abcdef0123456789abcdef"}]}, s)

    edits = [c for c in fake.calls if c[0] == "edit_draft"]
    assert edits == [("edit_draft", DRAFT, 1, [{"op": "edit", "question_id": "q1", "expected_sources": [
        {"kind": "table_or_metric_view", "ref": "main.sales.orders"},
        {"kind": "table_or_metric_view", "ref": "main.sales.revenue"},
        {"kind": "agent", "ref": "0123456789abcdef0123456789abcdef"}]}], OWNER)]
    assert out.get("changed") == {"draft_id": DRAFT, "revision": 2}


def test_b7a_a_picked_source_keeps_its_name_and_the_draft_listing_shows_it(fake):
    """Lane B7a (api 1.108): the asset's name rides along for display; a source given none is as before."""
    fake.draft.questions = [_q("q1", "Revenue in October?")]
    s = _session(draft_id=DRAFT, draft_revision=1)
    agent_id = "01f1eecd" + "0" * 24

    run("set_expected_sources", {"question_id": "q1", "sources": [
        {"asset_kind": "genie_agent", "ref": agent_id, "name": " Sales agent "},
        {"asset_kind": "table", "ref": "main.sales.orders"}]}, s)

    edit = [c for c in fake.calls if c[0] == "edit_draft"][0][3][0]
    assert edit["expected_sources"] == [{"kind": "agent", "ref": agent_id, "name": "Sales agent"},
                                        {"kind": "table_or_metric_view", "ref": "main.sales.orders"}]

    fake.draft.questions = [_q("q1", "a", expected_sources=[{"kind": "agent", "ref": agent_id, "name": "Sales agent"},
                                                            {"kind": "table_or_metric_view", "ref": "main.sales.orders"}])]
    listed = run("read_draft", {}, _session(draft_id=DRAFT, draft_revision=1))["draft"]["questions"][0]["expected_sources"]
    assert listed == [{"kind": "agent", "ref": agent_id, "name": "Sales agent"},
                      {"kind": "table_or_metric_view", "ref": "main.sales.orders"}]


def test_tl1_named_tools_are_one_draft_edit_that_replaces_and_an_empty_list_clears(fake):
    """TL1 (api 1.112): expected_tools, like expected_sources: the list replaces the question's; empty clears it."""
    fake.draft.questions = [_q("q1", "Revenue in October?")]

    out = run("set_expected_tools", {"question_id": "q1", "tools": [
        {"name": "execute_sql", "kind": "tool"}, {"name": "execute_sql", "kind": "tool"},
        {"name": "sales-mcp", "kind": "mcp", "display_name": " Sales MCP "}]}, _session(draft_id=DRAFT, draft_revision=1))
    run("set_expected_tools", {"question_id": "q1", "tools": []}, _session(draft_id=DRAFT, draft_revision=2))

    edits = [c[3][0] for c in fake.calls if c[0] == "edit_draft"]
    assert edits[0]["expected_tools"] == [{"name": "execute_sql", "kind": "tool"},
                                          {"name": "sales-mcp", "kind": "mcp", "display_name": "Sales MCP"}]
    assert edits[1]["expected_tools"] == []
    assert out.get("changed") == {"draft_id": DRAFT, "revision": 2}
    assert "set_expected_tools" in draft_tools.WRITE_TOOLS


def test_tl1_a_tool_with_no_kind_or_a_name_the_contract_refuses_is_named_and_edits_nothing(fake):
    fake.draft.questions = [_q("q1", "a")]

    no_kind = run("set_expected_tools", {"question_id": "q1", "tools": [{"name": "execute_sql", "kind": "function"}]},
                  _session(draft_id=DRAFT, draft_revision=1))
    bad_name = run("set_expected_tools", {"question_id": "q1", "tools": [{"name": "has spaces", "kind": "tool"}]},
                   _session(draft_id=DRAFT, draft_revision=1))

    assert no_kind.get("error") == "not_a_tool"
    assert bad_name.get("error") == "invalid" and "expected_tools" in bad_name.get("field", "")
    assert not [c for c in fake.calls if c[0] == "edit_draft"]


def test_cd2_an_asset_that_can_t_be_expected_is_refused_before_any_call(fake):
    fake.draft.questions = [_q("q1", "a")]

    out = run("set_expected_sources", {"question_id": "q1", "sources": [
        {"asset_kind": "table", "ref": "main.s.t"}, {"asset_kind": "dashboard", "ref": "d1"}]},
        _session(draft_id=DRAFT, draft_revision=1))

    assert out.get("error") == "not_a_source"
    assert "dashboard" in out.get("message", "")
    assert fake.calls == []


def test_cd2_sources_for_a_question_the_draft_doesn_t_hold_are_refused(fake):
    fake.draft.questions = [_q("q1", "a")]

    out = run("set_expected_sources", {"question_id": "q9", "sources": [{"asset_kind": "table", "ref": "main.s.t"}]},
              _session(draft_id=DRAFT, draft_revision=1))

    assert out.get("error") == "no_such_question"
    assert [c[0] for c in fake.calls] == ["read_draft"]


def test_cd2_setting_sources_writes_and_so_tells_the_panel_to_read_again():
    assert "set_expected_sources" in draft_tools.WRITE_TOOLS


def test_offering_a_try_names_the_draft_s_question_and_asks_nothing(fake):
    """The live card for one draft question goes under the agent's message; the user presses Ask."""
    fake.draft.questions = [_q("q1", "Revenue in October?")]

    out = run("offer_try", {"question_id": "q1"}, _session(draft_id=DRAFT, draft_revision=1))

    assert out.get("offered") == {"action": "try_question", "draft_id": DRAFT, "question_id": "q1",
                                  "question": "Revenue in October?"}
    assert "the user presses" in out.get("message", "")
    assert [c[0] for c in fake.calls] == ["read_draft"]


def test_offering_a_try_for_a_question_the_draft_doesn_t_hold_is_refused(fake):
    fake.draft.questions = [_q("q1", "a")]

    out = run("offer_try", {"question_id": "q9"}, _session(draft_id=DRAFT, draft_revision=1))

    assert out.get("error") == "no_such_question"


def test_offering_a_try_with_no_draft_is_refused_and_reads_nothing(fake):
    out = run("offer_try", {"question_id": "q1"}, _session())

    assert out.get("error") == "no_draft"
    assert fake.calls == []


def test_asking_to_save_names_the_draft_and_its_revision_and_saves_nothing(fake):
    fake.draft.questions = [_q("q1", "a")]
    fake.draft.revision = 3

    out = run("ask_to_save", {}, _session(draft_id=DRAFT, draft_revision=3))

    assert out == {"confirm": {"action": "save", "draft_id": DRAFT, "revision": 3, "question_set_ref": None}}


def test_an_empty_draft_can_t_be_saved(fake):
    out = run("ask_to_save", {}, _session(draft_id=DRAFT, draft_revision=1))

    assert out["error"] == "empty"


def test_asking_to_run_needs_a_saved_version(fake):
    assert run("ask_to_run", {}, _session(draft_id=DRAFT)).get("error") == "not_saved"


def test_asking_to_run_names_the_saved_version(fake):
    s = _session(draft_id=DRAFT, draft_revision=3, saved_revision=3, saved_ref="/Volumes/x/question_sets/chat.yaml")

    out = run("ask_to_run", {}, s)

    assert out == {"confirm": {"action": "run", "draft_id": DRAFT, "revision": 3,
                               "question_set_ref": "/Volumes/x/question_sets/chat.yaml"}}


def test_a_saved_version_older_than_the_draft_is_flagged_when_asking_to_run(fake):
    s = _session(draft_id=DRAFT, draft_revision=4, saved_revision=3, saved_ref="/Volumes/x/question_sets/chat.yaml")

    out = run("ask_to_run", {}, s)

    assert out["confirm"]["revision"] == 3
    assert out["note"] == "The draft has changed since it was saved; this runs the saved version."


def test_an_edit_the_contract_refuses_is_named_before_any_call(fake):
    s = _session(draft_id=DRAFT, draft_revision=1)

    out = run("edit_question", {"question_id": "not an id", "question": "x"}, s)

    assert out == {"error": "invalid", "field": "edits[0].question_id",
                   "message": "The draft refused edits[0].question_id."}
    assert fake.calls == []


def test_the_module_s_other_refusals_keep_its_status_and_detail(fake):
    fake.refuse = drafts.DraftUpstream("Saving the draft failed: OSError")

    out = run("read_draft", {}, _session(draft_id=DRAFT, draft_revision=1))

    assert out == {"error": "refused", "status": 502, "message": "Saving the draft failed: OSError"}


def test_any_other_failure_is_reported_by_its_class_only(fake):
    fake.refuse = RuntimeError("/Volumes/secret/path")

    out = run("read_draft", {}, _session(draft_id=DRAFT, draft_revision=1))

    assert out == {"error": "upstream", "message": "The draft call failed: RuntimeError"}


def test_the_agent_hands_the_runtime_a_coroutine_for_a_draft_tool_and_a_function_otherwise():
    import inspect

    from backend.services.genie_one_eval_chat.agent import get_chat_agent

    agent = get_chat_agent()
    s = _session()

    assert inspect.iscoroutinefunction(agent.tool_runner(s, "add_questions", {}, None))
    assert not inspect.iscoroutinefunction(agent.tool_runner(s, "list_runs", {}, None))


def test_reading_the_draft_names_each_expected_source_for_citing_them(fake):
    fake.draft.questions = [_q("q1", "a", expected_sources=[{"kind": "table_or_metric_view", "ref": "main.sales.orders"}])]

    out = run("read_draft", {}, _session(draft_id=DRAFT, draft_revision=1))

    assert out["draft"]["questions"][0]["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.sales.orders"}]
