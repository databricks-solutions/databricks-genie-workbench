"""Chat 2: the agent's read-only fix tools. Each calls one public core reader (genie_one_eval_results), the one
Screens' routes call, and hands the LLM a compact view; none writes. Mark applied and retest are the panel's
buttons on the REST routes (D2's rule: the agent never acts where a person decides)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.models import ChangeSummary, LeverGroup, OwnerGroup, Recommendation, RunChanges, RunRecommendations, RunSummary
from backend.services.genie_one_eval_chat import tools

RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"
OTHER = "c0ffee00-feed-4ace-8bad-decafbad0002"


@pytest.fixture
def settings(monkeypatch):
    s = SimpleNamespace(catalog="main", schema="genie_one_eval")
    monkeypatch.setattr(tools, "load_settings", lambda: s)
    # These read as an owner, who sees the run whole; redaction for anyone else is test_chat_tools_redaction's.
    monkeypatch.setattr(tools.redaction, "_owner_view", lambda settings, run_id, viewer: (True, False))
    return s


def _rec(**over) -> Recommendation:
    fields = dict(
        recommendation_id="ab" * 32, run_id=RUN, theme_id=None, category="missing_context", lever="comment",
        action="Add a column comment", target_ref="genie_agent:sales-agent", owner_role="agent_author",
        owner_ref="sales-team", proposed_content="Describe `amount` as revenue in USD.",
        evidence={"items": [{"detail": "3 questions asked for revenue and got amount."}]},
        expected_effect={"questions": 3}, reach="asset", prerequisites={}, confidence="Likely",
        verification_status="pending", rank_score=0.8, artifact=None, open_asset_url=None, fix_state="proposed",
    )
    fields.update(over)
    return Recommendation.model_construct(**fields)


def _recs(*recs: Recommendation, names=None) -> RunRecommendations:
    groups: dict[tuple[str, str], dict[str, list]] = {}
    for r in recs:
        groups.setdefault((r.owner_role, r.owner_ref), {}).setdefault(r.lever, []).append(r)
    return RunRecommendations.model_construct(
        run_id=RUN, status="succeeded", ready=True, agent_names=names or {},
        groups=[OwnerGroup.model_construct(owner_role=role, owner_ref=ref, levers=[
            LeverGroup.model_construct(lever=lever, recommendations=rs) for lever, rs in levers.items()])
            for (role, ref), levers in groups.items()])


def test_the_tools_offered_are_read_only():
    names = sorted(t["function"]["name"] for t in tools.TOOL_DEFINITIONS)

    assert names == ["list_runs", "run_changes", "run_fixes", "run_results"]
    assert not any(w in n for n in names for w in ("mark", "apply", "retest", "save", "start", "edit"))


def test_run_fixes_reads_the_core_reader_and_groups_by_owner_then_lever(settings, monkeypatch):
    seen = []
    monkeypatch.setattr(tools.results, "run_recommendations",
                        lambda s, run_id: seen.append((s, run_id)) or _recs(
                            _rec(), names={"genie_agent:sales-agent": "Sales agent"}))

    out = tools.run("run_fixes", {"run_id": RUN})

    assert seen == [(settings, RUN)]
    assert out["ready"] is True
    owner = out["owners"][0]
    assert (owner["owner_role"], owner["owner"]) == ("agent_author", "sales-team")
    fix = owner["levers"][0]["fixes"][0]
    assert owner["levers"][0]["lever"] == "comment"
    assert fix == {"fix_id": "ab" * 32, "action": "Add a column comment", "target": "Sales agent", "confidence": "Likely",
                   "state": "proposed", "proposed_content": "Describe `amount` as revenue in USD.",
                   "evidence": ["3 questions asked for revenue and got amount."], "expected_effect": {"questions": 3}}
    assert out["benchmark_fixes"] == []


def test_a_benchmark_fix_is_shown_apart_and_read_only(settings, monkeypatch):
    bench = _rec(recommendation_id="cd" * 32, lever="benchmark_fix", action="The expected answer looks wrong",
                 owner_role="set_author")
    monkeypatch.setattr(tools.results, "run_recommendations", lambda s, run_id: _recs(_rec(), bench))

    out = tools.run("run_fixes", {"run_id": RUN})

    assert [lv["lever"] for o in out["owners"] for lv in o["levers"]] == ["comment"]
    assert out["benchmark_fixes"] == [{"action": "The expected answer looks wrong",
                                      "proposed_content": bench.proposed_content, "read_only": True}]


def test_long_proposed_content_is_cut_and_says_so(settings, monkeypatch):
    long = "x" * (tools.CONTENT_CHARS + 50)
    monkeypatch.setattr(tools.results, "run_recommendations", lambda s, run_id: _recs(_rec(proposed_content=long)))

    fix = tools.run("run_fixes", {"run_id": RUN})["owners"][0]["levers"][0]["fixes"][0]

    assert fix["proposed_content"] == "x" * tools.CONTENT_CHARS + "…"
    assert fix["proposed_content_cut"] is True


def test_run_changes_reads_the_core_reader_with_the_other_run(settings, monkeypatch):
    seen = []
    summary = ChangeSummary.model_construct(
        with_run_id=OTHER, comparable=True, reason=None, versions_differ=False, shared_questions=40,
        evaluable_in_both=37, improved=3, regressed=1, unchanged=33, delta_pts=5.4)
    monkeypatch.setattr(tools.results, "run_changes", lambda s, run_id, with_run_id: seen.append(
        (run_id, with_run_id)) or RunChanges.model_construct(
        run_id=RUN, baseline=None, summary=summary, improved_ids=["q1", "q2", "q3"], regressed_ids=["q4"],
        unchanged_ids=[], new_ids=[], retired_ids=[]))

    out = tools.run("run_changes", {"run_id": RUN, "with_run_id": OTHER})

    assert seen == [(RUN, OTHER)]
    assert out == {"run_id": RUN, "with_run_id": OTHER, "comparable": True, "reason": None,
                   "versions_differ": False, "evaluable_in_both": 37, "improved": 3, "regressed": 1,
                   "unchanged": 33, "delta_pts": 5.4}


def test_run_changes_without_another_run_compares_with_the_baseline(settings, monkeypatch):
    seen = []
    monkeypatch.setattr(tools.results, "run_changes", lambda s, run_id, with_run_id: seen.append(with_run_id))

    tools.run("run_changes", {"run_id": RUN})

    assert seen == [None]


def test_list_runs_is_newest_first_and_compact(settings, monkeypatch):
    seen = []
    run = RunSummary.model_construct(
        run_id=RUN, status="succeeded", question_set_name="finance", question_set_ref="/x/finance.yaml",
        started_at="2026-11-30T10:00:00Z", finished_at="2026-11-30T10:20:00Z", headline=SimpleNamespace(
            right=26, evaluable=37, total=40), vs_baseline=None, fixes_waiting={"curator": 2}, retest_of=None)
    monkeypatch.setattr(tools.results, "list_runs", lambda s, limit, ref=None, scope=None: seen.append(
        (limit, ref)) or [run])

    out = tools.run("list_runs", {"limit": 5})

    assert seen == [(5, None)]
    assert out == {"runs": [{"run_id": RUN, "set": "finance", "status": "succeeded",
                             "started_at": "2026-11-30T10:00:00Z", "finished_at": "2026-11-30T10:20:00Z",
                             "right": 26, "evaluable": 37, "total": 40, "fixes_waiting": {"curator": 2},
                             "is_retest": False}]}


def test_list_runs_caps_the_limit(settings, monkeypatch):
    seen = []
    monkeypatch.setattr(tools.results, "list_runs", lambda s, limit, ref=None, scope=None: seen.append(limit) or [])

    tools.run("list_runs", {"limit": 500})

    assert seen == [tools.MAX_RUNS]


@pytest.mark.parametrize("args", [{"run_id": "not-a-run"}, {}, {"run_id": RUN, "with_run_id": "x"}])
def test_a_malformed_run_id_never_reaches_the_reader(settings, monkeypatch, args):
    def never(*a, **k):
        raise AssertionError("the reader must not be called")

    monkeypatch.setattr(tools.results, "run_changes", never)

    assert tools.run("run_changes", args)["error"] == "bad_run_id"


def test_an_unknown_run_says_not_found(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_recommendations", lambda s, run_id: None)

    assert tools.run("run_fixes", {"run_id": RUN})["error"] == "not_found"


def test_an_unconfigured_feature_says_so_and_reads_nothing(monkeypatch):
    monkeypatch.setattr(tools, "load_settings", lambda: SimpleNamespace(catalog=None, schema=None))

    def never(*a, **k):
        raise AssertionError("the reader must not be called")

    monkeypatch.setattr(tools.results, "run_recommendations", never)

    assert tools.run("run_fixes", {"run_id": RUN})["error"] == "not_configured"


def test_a_failing_read_names_only_the_failure_s_class(settings, monkeypatch):
    def boom(s, run_id):
        raise RuntimeError("PERMISSION_DENIED on main.genie_one_eval.recommendations for someone@example.com")

    monkeypatch.setattr(tools.results, "run_recommendations", boom)

    out = tools.run("run_fixes", {"run_id": RUN})

    assert out == {"error": "upstream", "message": "Reading the fixes failed: RuntimeError"}


def test_an_unknown_tool_is_refused():
    assert tools.run("mark_applied", {"recommendation_id": "ab" * 32})["error"] == "unknown_tool"
