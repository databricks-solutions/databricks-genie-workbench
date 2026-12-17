"""CH5 (Chat 3): the agent can put an action's button in its message (Open in Screens, Mark applied, Retest)
with ``offer_action``. The tool only offers: it checks the run and the fix through the readers Screens' routes use,
and the user presses the button, which calls the same REST route as the panel's (D2's rule: the agent never acts
where a person decides). Save and Run come from ``ask_to_save`` and ``ask_to_run``, as before."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.models import LeverGroup, OwnerGroup, Recommendation, RunRecommendations
from backend.services.genie_one_eval_chat import action_tools, tools
from backend.services.genie_one_eval_chat.agent import ChatAgent
from backend.services.genie_one_eval_chat.prompts import SYSTEM_PROMPT
from backend.services.genie_one_eval_chat.session import ChatSession

RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"
FIX = "ab" * 32
BENCH = "cd" * 32


@pytest.fixture
def settings(monkeypatch):
    s = SimpleNamespace(catalog="main", schema="genie_one_eval")
    monkeypatch.setattr(tools, "load_settings", lambda: s)
    # These read as an owner, who sees the run whole; redaction for anyone else is test_chat_tools_redaction's.
    monkeypatch.setattr(tools.redaction, "_owner_view", lambda settings, run_id, viewer: (True, False))
    return s


def _rec(**over) -> Recommendation:
    fields = dict(
        recommendation_id=FIX, run_id=RUN, theme_id=None, category="missing_context", lever="comment",
        action="Add a column comment", target_ref="genie_agent:sales-agent", owner_role="agent_author",
        owner_ref="sales-team", proposed_content="Describe `amount` as revenue in USD.", evidence={},
        expected_effect={}, reach="asset", prerequisites={}, confidence="Likely", verification_status="pending",
        rank_score=0.8, artifact=None, open_asset_url=None, fix_state="proposed",
    )
    fields.update(over)
    return Recommendation.model_construct(**fields)


def _recs(*recs: Recommendation) -> RunRecommendations:
    return RunRecommendations.model_construct(
        run_id=RUN, status="succeeded", ready=True, agent_names={},
        groups=[OwnerGroup.model_construct(owner_role="agent_author", owner_ref="sales-team", levers=[
            LeverGroup.model_construct(lever=r.lever, recommendations=[r]) for r in recs])])


def _fixes(monkeypatch, *recs, seen=None):
    def read(s, run_id):
        if seen is not None:
            seen.append(run_id)
        return _recs(*recs)
    monkeypatch.setattr(tools.results, "run_recommendations", read)


def test_offer_action_is_offered_and_names_only_the_user_s_buttons():
    names = [t["function"]["name"] for t in action_tools.TOOL_DEFINITIONS]
    params = action_tools.TOOL_DEFINITIONS[0]["function"]["parameters"]

    assert names == ["offer_action"]
    assert params["properties"]["action"]["enum"] == ["open_run", "mark_applied", "retest"]
    assert "offer_action" in [t["function"]["name"] for t in ChatAgent().tools(ChatSession(session_id="c1"), None)]


def test_the_agent_runs_offer_action_through_its_module(monkeypatch):
    seen = []
    monkeypatch.setattr(action_tools, "run", lambda name, args, viewer: seen.append((name, args, viewer)) or {"ok": True})

    session = ChatSession(session_id="c2")
    session.viewer = object()
    runner = ChatAgent().tool_runner(session, "offer_action", {"action": "open_run"}, None)

    assert runner() == {"ok": True}
    assert seen == [("offer_action", {"action": "open_run"}, session.viewer)]


def test_open_run_checks_the_run_exists(settings, monkeypatch):
    seen = []
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: seen.append((s, run_id)) or SimpleNamespace())

    out = action_tools.run("offer_action", {"action": "open_run", "run_id": RUN})

    assert seen == [(settings, RUN)]
    assert out.get("offered") == {"action": "open_run", "run_id": RUN}
    assert "user" in out.get("message", "")


def test_open_run_of_an_unknown_run_is_refused(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: None)

    assert action_tools.run("offer_action", {"action": "open_run", "run_id": RUN}).get("error") == "not_found"


@pytest.mark.parametrize(("action", "state"), [("mark_applied", "proposed"), ("retest", "applied")])
def test_withheld_changes_are_not_offered_again_in_chat(settings, monkeypatch, action, state):
    _fixes(monkeypatch, _rec(fix_state=state, expected_effect={"question_ids": ["q"]}))
    monkeypatch.setattr(tools.redaction, "_owner_view", lambda *a: (False, False))
    monkeypatch.setattr(tools.results, "run_detail", lambda *_: SimpleNamespace(questions=[]))
    monkeypatch.setattr(tools.redaction.Redactor, "redacted_ids", lambda *_: {"q"})
    out = action_tools.run("offer_action", {"action": action, "run_id": RUN, "fix_id": FIX})
    assert out.get("error") == "no_such_fix" and "offered" not in out


@pytest.mark.parametrize("state", ["proposed", "no_effect", "regressed"])
def test_mark_applied_is_offered_for_a_fix_the_panel_would_let_you_mark(settings, monkeypatch, state):
    seen = []
    _fixes(monkeypatch, _rec(fix_state=state), seen=seen)

    out = action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN, "fix_id": FIX})

    assert seen == [RUN]
    assert out.get("offered") == {"action": "mark_applied", "run_id": RUN, "fix_id": FIX}


@pytest.mark.parametrize("state", ["applied", "not_enough_evidence"])
def test_retest_is_offered_for_a_fix_the_panel_would_let_you_retest(settings, monkeypatch, state):
    _fixes(monkeypatch, _rec(fix_state=state))

    out = action_tools.run("offer_action", {"action": "retest", "run_id": RUN, "fix_id": FIX})

    assert out.get("offered") == {"action": "retest", "run_id": RUN, "fix_id": FIX}


@pytest.mark.parametrize(("action", "state"), [
    ("mark_applied", "applied"), ("mark_applied", "retesting"), ("mark_applied", "verified"),
    ("retest", "proposed"), ("retest", "retesting"), ("retest", "verified"),
])
def test_a_button_the_fix_s_state_doesn_t_allow_is_refused_with_its_state(settings, monkeypatch, action, state):
    _fixes(monkeypatch, _rec(fix_state=state))

    out = action_tools.run("offer_action", {"action": action, "run_id": RUN, "fix_id": FIX})

    assert out.get("error") == "not_now"
    assert state in out.get("message", "")


def test_a_fix_the_run_doesn_t_have_is_refused(settings, monkeypatch):
    _fixes(monkeypatch, _rec())

    out = action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN, "fix_id": "ef" * 32})

    assert out.get("error") == "no_such_fix"


def test_a_benchmark_fix_gets_no_button(settings, monkeypatch):
    """A benchmark fix is the set author's, as a draft edit; it never enters Mark applied or Retest."""
    _fixes(monkeypatch, _rec(), _rec(recommendation_id=BENCH, lever="benchmark_fix"))

    out = action_tools.run("offer_action", {"action": "mark_applied", "run_id": RUN, "fix_id": BENCH})

    assert out.get("error") == "benchmark_fix"


@pytest.mark.parametrize("args", [
    {"action": "mark_applied", "run_id": RUN},
    {"action": "retest", "run_id": RUN, "fix_id": ""},
])
def test_a_fix_button_without_a_fix_is_refused_and_reads_nothing(settings, monkeypatch, args):
    def never(*a, **k):
        raise AssertionError("the reader must not be called")

    monkeypatch.setattr(tools.results, "run_recommendations", never)

    assert action_tools.run("offer_action", args).get("error") == "no_fix"


@pytest.mark.parametrize("args", [{"action": "save", "run_id": RUN}, {"run_id": RUN}, {"action": "retest_all"}])
def test_an_action_that_isn_t_one_is_refused(settings, args):
    assert action_tools.run("offer_action", args)["error"] == "bad_action"


def test_a_malformed_run_id_is_refused(settings):
    assert action_tools.run("offer_action", {"action": "open_run", "run_id": "nope"})["error"] == "bad_run_id"


def test_a_failing_read_names_only_its_class_so_the_loop_stops_on_it(settings, monkeypatch):
    def boom(s, run_id):
        raise RuntimeError("PERMISSION_DENIED for someone@example.com")

    monkeypatch.setattr(tools.results, "run_recommendations", boom)

    out = action_tools.run("offer_action", {"action": "retest", "run_id": RUN, "fix_id": FIX})

    assert out == {"error": "upstream", "message": "Reading the fixes failed: RuntimeError"}
    assert ChatAgent().failed_upstream(out)


def test_an_unknown_tool_is_refused():
    assert action_tools.run("mark_applied", {})["error"] == "unknown_tool"


def test_run_fixes_gives_each_fix_its_id_for_the_button(settings, monkeypatch):
    _fixes(monkeypatch, _rec())

    fix = tools.run("run_fixes", {"run_id": RUN})["owners"][0]["levers"][0]["fixes"][0]

    assert fix.get("fix_id") == FIX


def test_recovered_answers_leave_the_specific_issue_separate_in_chat(settings, monkeypatch):
    from backend.models import DirectEffect, Verification, VerificationDetail

    direct = DirectEffect(schema_version=1, kind="required_citation", recovered=0, still_missing=2,
                          excluded=0, reason=None)
    verification = Verification.model_construct(
        result="verified", improved=2, regressed=0, must_never_break_breaks=[],
        must_never_break="checked", detail=VerificationDetail.model_construct(direct=direct))
    rec = _rec(fix_state="verified", verification=verification)
    _fixes(monkeypatch, rec)
    item = tools.run("run_fixes", {"run_id": RUN})["owners"][0]["levers"][0]["fixes"][0]
    assert item["answer_impact"]["result"] == "verified"
    assert item["direct_check"] == direct.model_dump()
    hidden = rec.model_copy(update={"target_ref": tools.redaction.WITHHELD_ARTIFACT})
    assert "direct_check" not in tools._fix(hidden, {})
    assert "answer_impact" not in tools._fix(rec.model_copy(update={"fix_state": "applied"}), {})


def test_no_tool_of_the_agent_s_judges_an_answer_or_asks_genie_one_live():
    """Right, Wrong, Fix sources and Fix facts are the user's buttons, and the live ask is the user's Ask."""
    names = [t["function"]["name"] for t in ChatAgent().tools(ChatSession(session_id="c9"), None)]
    enums = [str(p.get("enum")) for t in ChatAgent().tools(ChatSession(session_id="c9"), None)
             for p in t["function"]["parameters"].get("properties", {}).values()]

    for word in ("verdict", "right", "wrong", "live", "ask_genie", "judge", "correct"):
        assert not any(word in n for n in names), word
        assert not any(word in e for e in enums), word


def test_3aj_w5_the_card_carries_its_own_history_note_and_the_agent_says_one_short_line_after_it():
    """The lead's walk W5: the card says itself what asking as the user means; the agent never repeats it, never says
    the card is under its message (it's above), and says one short line."""
    from backend.services.genie_one_eval_chat.prompts import CARD_LINE_RULE

    assert CARD_LINE_RULE in SYSTEM_PROMPT
    assert "Before you offer the first card" not in SYSTEM_PROMPT and "possibly influenced" not in SYSTEM_PROMPT
    for words in ("offer_try", "never ask Genie One yourself", "never judge its answer"):
        assert words in SYSTEM_PROMPT, words


def test_the_prompt_says_the_buttons_are_the_user_s_and_shown_in_the_message():
    for words in ("offer_action", "fix_id", "the user presses", "never say"):
        assert words in SYSTEM_PROMPT
