"""CW6 (the human's walk) and CD2: the agent never ends a turn on a bare question; it offers choices the user can click
(free text is always open), and it asks which assets should answer each question, with suggestions read as the caller
through the scope picker's reader (genie_one_eval_scopes.list_assets_by_kind). Recording a picked source waits for the
core's public mapping, so the sources-first part is off until then (prompts.SOURCES_FIRST)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.models import ScopeAssetOption
from backend.services.genie_one_eval_chat import ask_tools, prompts
from backend.services.genie_one_eval_chat.agent import ChatAgent
from backend.services.genie_one_eval_chat.session import ChatSession

OWNER = "alice@example.com"


def _session() -> ChatSession:
    return ChatSession(session_id="c" * 32, owner=OWNER)


@pytest.fixture
def settings(monkeypatch):
    s = SimpleNamespace(catalog="main", schema="genie_one_eval")
    monkeypatch.setattr(ask_tools, "load_settings", lambda: s)
    return s


# ── offer_choices ────────────────────────────────────────────────────────────────────────────────────────────────────

def test_offering_choices_returns_them_cleaned_once_each_and_capped():
    out = ask_tools.run("offer_choices", {"options": [" Yes ", "No", "yes", "", "Not sure", "a", "b", "c", "d"]}, _session())

    assert out == {"offered": ["Yes", "No", "Not sure", "a", "b", "c"]}


def test_a_long_choice_is_cut_and_too_few_are_refused():
    long = "x" * 200

    assert ask_tools.run("offer_choices", {"options": [long, "No"]}, _session())["offered"][0] == "x" * (ask_tools.MAX_CHOICE_CHARS - 1) + "…"
    assert ask_tools.run("offer_choices", {"options": ["Only one"]}, _session()).get("error") == "too_few_choices"


def test_offering_choices_ends_the_turn_so_the_user_answers():
    assert "offer_choices" in ChatAgent.stop_tools


def test_chat_3n_choices_carry_one_line_saying_what_the_user_is_choosing():
    """The human's walk: choices with no line saying why felt stuck; the tool asks for it and the panel shows it."""
    schema = ask_tools.OFFER_CHOICES["function"]["parameters"]
    out = ask_tools.run("offer_choices", {"question": "  Which Genie Agent should answer this?\n I found 3. ",
                                          "options": ["Sales agent", "Finance agent"]}, _session())

    assert "question" in schema["required"]
    assert out["question"] == "Which Genie Agent should answer this? I found 3."
    assert "question" not in ask_tools.run("offer_choices", {"options": ["Yes", "No"]}, _session())
    long = ask_tools.run("offer_choices", {"question": "x" * 500, "options": ["Yes", "No"]}, _session())["question"]
    assert len(long) == ask_tools.MAX_QUESTION_CHARS


def test_chat_3n_the_agent_searches_for_sources_at_most_twice_a_turn():
    assert ChatAgent().max_calls_per_tool.get("suggest_sources") == 2


# ── suggest_sources ──────────────────────────────────────────────────────────────────────────────────────────────────

def test_suggesting_sources_reads_the_picker_s_reader_as_the_caller(settings, monkeypatch):
    seen = []

    def list_assets(s, kind, q, limit, under=None, caller=None):
        seen.append((s, kind, q, limit, under, caller))
        return SimpleNamespace(options=[
            ScopeAssetOption.model_construct(kind="table", ref="main.sales.orders", name="orders"),
            ScopeAssetOption.model_construct(kind="genie_agent", ref="0123456789abcdef0123456789abcdef", name="Sales agent"),
            ScopeAssetOption.model_construct(kind="dashboard", ref="d1", name="Sales dashboard"),
        ], unlisted=["dashboard"])

    monkeypatch.setattr(ask_tools.scopes, "list_assets_by_kind", list_assets)

    out = ask_tools.run("suggest_sources", {"q": "revenue orders", "kind": "table"}, _session())

    assert seen == [(settings, "table", "revenue orders", ask_tools.MAX_SUGGESTIONS, None, OWNER)]
    # Only an asset a question can expect is suggested, each with the expected-source kind it becomes
    # (contracts.expected_source_kind); a dashboard can't be one.
    assert out == {"assets": [{"kind": "table", "ref": "main.sales.orders", "name": "orders", "source_kind": "table_or_metric_view"},
                              {"kind": "genie_agent", "ref": "0123456789abcdef0123456789abcdef", "name": "Sales agent",
                               "source_kind": "agent"}],
                   "unlisted": ["dashboard"]}


# ── CW7 (the human's walk): a name the user typed, passed as typed ──────────────────────────────────────────────────

def _reader(monkeypatch, options):
    seen = []

    def list_assets(s, kind, q, limit, under=None, caller=None):
        seen.append({"kind": kind, "q": q, "under": under, "caller": caller})
        return SimpleNamespace(options=options, unlisted=[])

    monkeypatch.setattr(ask_tools.scopes, "list_assets_by_kind", list_assets)
    return seen


def test_cw7_a_catalog_lists_its_schemas_to_look_into_never_as_expected_sources(settings, monkeypatch):
    seen = _reader(monkeypatch, [ScopeAssetOption.model_construct(kind="schema", ref="main.sales", name="sales")])

    out = ask_tools.run("suggest_sources", {"ref": "main"}, _session())

    assert seen == [{"kind": None, "q": None, "under": "main", "caller": OWNER}]
    assert [s["ref"] for s in out.get("schemas", [])] == ["main.sales"]
    assert out.get("assets", []) == []


def test_cw7_a_schema_lists_its_data_assets_as_expected_sources(settings, monkeypatch):
    seen = _reader(monkeypatch, [
        ScopeAssetOption.model_construct(kind="table", ref="main.sales.orders", name="orders"),
        ScopeAssetOption.model_construct(kind="metric_view", ref="main.sales.revenue", name="revenue"),
    ])

    out = ask_tools.run("suggest_sources", {"ref": "main.sales"}, _session())

    assert seen == [{"kind": None, "q": None, "under": "main.sales", "caller": OWNER}]
    assert [(a["ref"], a["source_kind"]) for a in out.get("assets", [])] == [
        ("main.sales.orders", "table_or_metric_view"), ("main.sales.revenue", "table_or_metric_view")]


def test_cw7_an_asset_s_full_ref_finds_that_asset(settings, monkeypatch):
    seen = _reader(monkeypatch, [ScopeAssetOption.model_construct(kind="table", ref="main.sales.orders", name="orders")])

    out = ask_tools.run("suggest_sources", {"ref": "main.sales.orders"}, _session())

    assert seen == [{"kind": None, "q": "main.sales.orders", "under": None, "caller": OWNER}]
    assert [a["ref"] for a in out.get("assets", [])] == ["main.sales.orders"]


def test_cw7_a_ref_is_passed_as_typed_never_split_into_words(settings, monkeypatch):
    seen = _reader(monkeypatch, [])

    ask_tools.run("suggest_sources", {"ref": " `main`.`sales` "}, _session())

    assert seen[0]["under"] == "main.sales"
    assert seen[0]["q"] is None


def test_cw7_words_still_search_names(settings, monkeypatch):
    seen = _reader(monkeypatch, [ScopeAssetOption.model_construct(kind="table", ref="main.sales.orders", name="orders")])

    out = ask_tools.run("suggest_sources", {"q": "revenue orders"}, _session())

    assert seen == [{"kind": None, "q": "revenue orders", "under": None, "caller": OWNER}]
    assert [a["ref"] for a in out.get("assets", [])] == ["main.sales.orders"]


@pytest.mark.parametrize("ref", ["a.b.c.d", "main..sales", "main sales", "."])
def test_cw7_a_ref_that_isn_t_one_is_refused_before_reading(settings, monkeypatch, ref):
    monkeypatch.setattr(ask_tools.scopes, "list_assets_by_kind", lambda *a, **k: pytest.fail("read"))

    assert ask_tools.run("suggest_sources", {"ref": ref}, _session()).get("error") == "bad_ref"


def test_a_kind_the_picker_doesn_t_know_is_refused_before_reading(settings, monkeypatch):
    monkeypatch.setattr(ask_tools.scopes, "list_assets_by_kind", lambda *a, **k: pytest.fail("read"))

    assert ask_tools.run("suggest_sources", {"q": "x", "kind": "catalog"}, _session())["error"] == "bad_kind"
    assert ask_tools.run("suggest_sources", {"q": "  "}, _session())["error"] == "nothing_to_search"


def test_a_failed_read_is_an_upstream_refusal_by_class_only_so_the_loop_stops_retrying(settings, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("/Volumes/secret/path refused")

    monkeypatch.setattr(ask_tools.scopes, "list_assets_by_kind", boom)

    out = ask_tools.run("suggest_sources", {"q": "revenue"}, _session())

    assert out == {"error": "upstream", "message": "Suggesting sources failed: RuntimeError"}
    assert ChatAgent().failed_upstream(out)


def test_the_tools_offered_depend_on_the_sources_first_switch():
    names = lambda on: sorted(t["function"]["name"] for t in ask_tools.definitions(sources_first=on))  # noqa: E731

    assert names(False) == ["offer_choices"]
    assert names(True) == ["offer_choices", "suggest_sources"]


# ── the prompt ───────────────────────────────────────────────────────────────────────────────────────────────────────

def test_the_prompt_never_ends_on_a_bare_question_and_makes_the_answer_optional():
    text = prompts.system_prompt(sources_first=False)

    assert "offer_choices" in text.lower()
    assert "never end your turn on a bare question" in text.lower()
    # chat-3ah: the expected answer is still optional, but it's never asked for before the live answer is seen.
    assert prompts.LIVE_ORDER_RULE in text


def test_sources_first_asks_for_the_assets_and_suggests_them_only_when_switched_on():
    on, off = prompts.system_prompt(sources_first=True), prompts.system_prompt(sources_first=False)

    assert "suggest_sources" in on and "which assets" in on.lower()
    assert "set_expected_sources" in on  # a pick is recorded as one draft edit
    assert "suggest_sources" not in off
    assert prompts.SOURCES_FIRST is True  # on: request r's public mapping lets a pick be recorded
    assert prompts.SYSTEM_PROMPT == prompts.system_prompt(prompts.SOURCES_FIRST)
