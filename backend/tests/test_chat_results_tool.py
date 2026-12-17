"""The agent reads a run's per-question results (``run_results``) through the reader Screens' GET /runs/{run_id}
calls (``genie_one_eval_results.run_detail``), so the chat says what Screens shows. Each question carries its checks'
outcomes and the sources Genie One cited, so the agent can cite them; it never claims a source no tool gave."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from backend.models import (
    CheckOutcome, Citation, ObservationView, QuestionDetail, QuestionGroundTruth, QuestionResult, QuestionSources,
    RepeatResult, RepeatSources, RunDetail, RunPersona, RunSummary, SourceItem,
)
from backend.services.genie_one_eval_chat import tools

RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"


@pytest.fixture
def settings(monkeypatch):
    s = SimpleNamespace(catalog="main", schema="genie_one_eval")
    monkeypatch.setattr(tools, "load_settings", lambda: s)
    monkeypatch.setattr(tools.results, "question_detail", lambda s, run_id, qid: None)  # no detail unless a test gives one
    # These read as an owner, who sees the run whole; redaction for anyone else is test_chat_tools_redaction's.
    monkeypatch.setattr(tools.redaction, "_owner_view", lambda settings, run_id, viewer: (True, False))
    return s


def _cite(kind, label, ref):
    return Citation.model_construct(kind=kind, ref=ref, label=label, url="")


def _q(qid, rows="pass", cites=((), ()), redaction=None, **over):
    fields = dict(
        question_id=qid, question=f"Question {qid}?", kind="target", outcome="pass" if rows == "pass" else "fail",
        inconsistent=False, repeats_errored=0,
        checks=[CheckOutcome.model_construct(check_id="rows_match", outcome=rows, reason=None),
                CheckOutcome.model_construct(check_id="citation_match", outcome="fail", reason="missing_source")],
        repeats=[RepeatResult.model_construct(repeat=i, status="completed", error_code=None, deep_link=None,
                                              citations=list(c)) for i, c in enumerate(cites)],
        redaction=redaction)
    fields.update(over)
    return QuestionResult.model_construct(**fields)


def _detail(*questions, status="succeeded", personas=()):
    return RunDetail.model_construct(run=RunSummary.model_construct(run_id=RUN, status=status, personas=list(personas)),
                                     error=None,
                                     job_run_url=None, asks_failed=0, questions=list(questions))


def test_run_results_reads_screens_reader_and_gives_each_question_s_checks_and_cited_sources(settings, monkeypatch):
    seen = []
    table = _cite("table_or_metric_view", "sales.orders", "main.sales.orders")
    page = _cite("page", "Revenue glossary", "https://example.com/glossary")
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: seen.append((s, run_id)) or _detail(
        _q("q1", cites=((table,), (table, page)))))

    out = tools.run("run_results", {"run_id": RUN})

    assert seen == [(settings, RUN)]
    out.pop("quoted_data")  # chat-3ac: which fields are quoted data (test_chat_untrusted)
    assert out == {"run_id": RUN, "status": "succeeded", "questions": [{
        "question_id": "q1", "question": "Question q1?", "inconsistent": False,
        "checks": {"rows_match": "pass", "citation_match": "fail"},
        "check_reasons": {"citation_match": "missing_source"},
        "cited": [{"kind": "table_or_metric_view", "label": "sales.orders", "ref": "main.sales.orders"},
                  {"kind": "page", "label": "Revenue glossary", "ref": "https://example.com/glossary"}],
    }]}


def test_a_redacted_question_shows_no_text_and_no_sources(settings, monkeypatch):
    hidden = SimpleNamespace(reason="cites_unreadable_asset", owner_check_incomplete=False)
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(
        _q("q1", cites=((_cite("table_or_metric_view", "x", "a.b.c"),),), redaction=hidden)))

    q = tools.run("run_results", {"run_id": RUN})["questions"][0]

    assert q == {"question_id": "q1", "redacted": "cites_unreadable_asset"}


def test_one_question_can_be_asked_for(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1"), _q("q2", rows="fail")))

    out = tools.run("run_results", {"run_id": RUN, "question_id": "q2"})

    assert [q["question_id"] for q in out["questions"]] == ["q2"]
    assert out["questions"][0]["checks"]["rows_match"] == "fail"


def test_a_long_run_is_capped_and_says_so(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(
        *[_q(f"q{i}") for i in range(tools.MAX_QUESTIONS + 5)]))

    out = tools.run("run_results", {"run_id": RUN})

    assert len(out["questions"]) == tools.MAX_QUESTIONS
    assert out["more"] == 5


def test_an_unknown_run_is_not_found(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: None)

    assert tools.run("run_results", {"run_id": RUN})["error"] == "not_found"


def test_the_prompt_says_to_cite_only_what_a_tool_gave():
    from backend.services.genie_one_eval_chat.prompts import SYSTEM_PROMPT

    assert "run_results" in SYSTEM_PROMPT
    assert "cite" in SYSTEM_PROMPT.lower()
    assert "never name a source" in SYSTEM_PROMPT.lower()
    assert "answer_outcome" in SYSTEM_PROMPT and "review_step" in SYSTEM_PROMPT
    assert "direct_check" in SYSTEM_PROMPT and "answer_impact" in SYSTEM_PROMPT
    assert "Right when its rows_match" not in SYSTEM_PROMPT


def test_course_of_action_does_not_regrade_a_disputed_answer(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1", rows="fail")))
    detail = _question_detail().model_copy(update={"review_step": "clarify_question", "answer_outcome": "fail"})
    monkeypatch.setattr(tools.results, "question_detail", lambda *a: detail)
    row, = tools.run("run_results", {"run_id": RUN})["questions"]
    assert row["answer_outcome"] == "fail" and row["review_step"] == "clarify_question"


def test_only_citations_that_name_a_source_are_listed(settings, monkeypatch):
    """genie_one_eval.rules.citations.names_a_source is the one rule (the panel's namesASource is its port): a query
    result, an earlier conversation and an unknown link are Genie One's own steps, not sources. A snippet names a source
    ."""
    cites = [_cite("table_or_metric_view", "sales.orders", "main.sales.orders"), _cite("query_result", "Query", "r1"),
             _cite("snippet", "Snippet", "s1"), _cite("conversation", "Earlier", "c1"), _cite("unknown", "?", "u1"),
             _cite("web", "Docs", "https://example.com/docs")]
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1", cites=(cites,))))

    cited = tools.run("run_results", {"run_id": RUN})["questions"][0]["cited"]

    assert [c["kind"] for c in cited] == ["table_or_metric_view", "snippet", "web"]


def test_a_run_with_personas_names_them_and_keeps_every_verdict_base(settings, monkeypatch):
    """5.2: a persona's verdict is its own and never a base figure. run_detail's checks are base-only; no reader gives
    a persona's per-question verdict yet, so the tool names who else asked and says so."""
    fin = RunPersona.model_construct(persona_id="finance", name="Finance analyst", role_group="g", status="ok")
    ops = RunPersona.model_construct(persona_id="ops", name="Store manager", role_group="g", status="ok")
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1"), personas=(fin, ops)))

    out = tools.run("run_results", {"run_id": RUN})

    assert out.get("personas") == [{"persona": "finance", "name": "Finance analyst"}, {"persona": "ops", "name": "Store manager"}]
    assert out.get("persona_results") == "not_available"
    assert out["questions"][0]["checks"]["rows_match"] == "pass"


def test_a_run_without_personas_says_nothing_of_them(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1")))

    out = tools.run("run_results", {"run_id": RUN})

    assert "personas" not in out and "persona_results" not in out


# ── CW9 : what Genie One answered, and the sources check's own lists ──────────────────────────────

def _item(label, ref):
    return SourceItem.model_construct(kind="table_or_metric_view", ref=ref, label=label)


def _question_detail(final_answer="About 1.38 million flights.", reference=None, ground_truth=None):
    other = _item("travel.flights", "other.travel.flights")
    expected = _item("sales.flights", "main.sales.flights")
    return QuestionDetail.model_construct(
        question_id="q1", not_evaluable_reason=None, reference=reference, ground_truth=ground_truth,
        repeats=[ObservationView.model_construct(repeat=1, status="completed", final_answer=final_answer)],
        sources=QuestionSources.model_construct(
            outcome="fail", answer_status="checked", repeat=1, expected=[expected], cited=[other], missing=[expected],
            extra=[other], per_repeat=[RepeatSources.model_construct(repeat=1, outcome="fail", expected=[expected],
                                                                     cited=[other], missing=[expected], extra=[other])]))


def test_cw9_each_question_carries_what_genie_one_answered_and_its_sources_lists(settings, monkeypatch):
    seen = []
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1", rows="fail")))
    monkeypatch.setattr(tools.results, "question_detail",
                        lambda s, run_id, qid: seen.append((run_id, qid)) or _question_detail(
                            ground_truth=QuestionGroundTruth.model_construct(expected_answer=None, expected_facts=["25000"])))

    q = tools.run("run_results", {"run_id": RUN})["questions"][0]

    assert seen == [(RUN, "q1")]
    assert q.get("answers") == [{"repeat": 1, "status": "completed", "answer": "About 1.38 million flights."}]
    sources = q.get("sources", {})
    assert sources.get("missing") == ["sales.flights"] and sources.get("extra") == ["travel.flights"]
    assert sources.get("cited") == ["travel.flights"]
    assert q.get("expected_facts") == ["25000"]


def test_cw9_a_question_without_a_reference_query_says_so_as_the_expected_side(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1")))
    monkeypatch.setattr(tools.results, "question_detail", lambda s, run_id, qid: _question_detail(reference=None))

    q = tools.run("run_results", {"run_id": RUN})["questions"][0]

    assert q.get("has_reference_query") is False


def test_cw9_a_long_answer_is_cut_and_says_so(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1")))
    monkeypatch.setattr(tools.results, "question_detail", lambda s, run_id, qid: _question_detail(final_answer="x" * 50_000))

    answer = tools.run("run_results", {"run_id": RUN})["questions"][0]["answers"][0]

    assert len(answer["answer"]) < 50_000 and answer.get("answer_cut") is True


def test_cw9_a_question_whose_detail_can_t_be_read_keeps_its_checks_and_says_its_answer_wasn_t_read(settings, monkeypatch):
    def boom(s, run_id, qid):
        raise RuntimeError("PERMISSION_DENIED for someone@example.com")

    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(_q("q1")))
    monkeypatch.setattr(tools.results, "question_detail", boom)

    q = tools.run("run_results", {"run_id": RUN})["questions"][0]

    assert q["checks"]["rows_match"] == "pass"
    assert q.get("answers_unread") is True
    assert "someone@example.com" not in str(q)


def test_cw9_a_redacted_question_reads_no_detail(settings, monkeypatch):
    monkeypatch.setattr(tools.results, "run_detail", lambda s, run_id: _detail(
        _q("q1", redaction=SimpleNamespace(reason="no_access"))))
    monkeypatch.setattr(tools.results, "question_detail", lambda *a: pytest.fail("read"))

    assert "answers" not in tools.run("run_results", {"run_id": RUN})["questions"][0]


def test_cw9_the_prompt_reports_the_results_own_words_and_never_a_cause_they_don_t_state():
    from backend.services.genie_one_eval_chat.prompts import SYSTEM_PROMPT

    text = SYSTEM_PROMPT.lower()
    for words in ("say what genie one answered", "never state a cause the results don't",
                  "has_reference_query", "not that genie one wrote none"):
        assert words in text, words


def test_the_prompt_keeps_persona_answers_out_of_base_verdicts():
    from backend.services.genie_one_eval_chat.prompts import SYSTEM_PROMPT

    assert "persona" in SYSTEM_PROMPT.lower()
    assert "never present a persona's answer as the base one" in SYSTEM_PROMPT.lower()
    assert "never count it in a total" in SYSTEM_PROMPT.lower()
