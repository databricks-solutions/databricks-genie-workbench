"""Walk 3 L3-36 (request ac): Genie One cuts a cited agent's name at its first "]": its link holds only the
bracket tag ("[[dev team](#source-…) Airline Commercial Revenue]") and its source block reads "\\[dev team". No parse
of that text recovers the name, so a cited Genie Agent (or dashboard) is named by its title read by its ref: the run's
own listing (uc 1.33, the title the estate map reads), else the caller's own read; the citation's text only when no
title can be read. The raw shape below is dev's, with a synthetic tag and IDs."""

from __future__ import annotations

import json
from types import SimpleNamespace

from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_titles as titles
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 (the fixture)
from backend.tests._g1e_m2_fixtures import insert_run
from genie_one_eval.contracts.observation import parse_citations

SPACE = "01f05a1e5a1e00000000000000000002"
TITLE = "[dev team] Airline Commercial Revenue"
ANCHOR = "source-5a1e5a1e-0000-4000-8000-000000000001-0-2"
RAW = (f"Revenue is reported in Schedule P-1.2 filings. Query Result [[dev team](#{ANCHOR}) Airline Commercial Revenue]"
       f"\n\n<a id=\"{ANCHOR}\"></a> **Source 1: \\[dev team**\nGENIE_SPACE: {SPACE}\n")


def test_l3_36_genie_ones_text_names_the_agent_only_by_its_cut_tag():
    # The shape itself: the parse can't do better than the text's own words.
    (cited,) = parse_citations(RAW, "workspace.example.com")
    assert (cited.kind, cited.ref, cited.label) == ("agent", SPACE, "[dev team")


def _seed(g1e, *, listed: bool):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    wh.insert("questions", run_id=RUN_A, question_id="q1", kind="target", question="Where is revenue reported?",
              persona="default", expectations_json=json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}))
    doc = {"schema_version": 1, "run_id": RUN_A, "question_id": "q1", "repeat": 1, "status": "completed",
           "final_answer": RAW,
           "citations": [{"kind": "agent", "ref": SPACE, "label": "[dev team", "url": f"#{ANCHOR}"}],
           "path": [{"seq": 1, "kind": "citation", "ref": f"agent:{SPACE}", "label": "[dev team", "at": None}]}
    wh.insert("observations", run_id=RUN_A, question_id="q1", repeat=1, status="completed", latency_ms=900,
              observation=json.dumps(doc), created_at="2026-12-06T10:00:00+00:00", persona="base")
    if listed:
        wh.insert("eval_identity_snapshots", snapshot_id="s-1", principal="eval-sp", recorded_by="prepare",
                  run_ref=RUN_A, recorded_at="2026-12-06T09:00:00+00:00", complete=1, error_class=None)
        wh.insert("eval_identity_assets", snapshot_id="s-1", kind="genie_agent", ref=SPACE, title=TITLE)


def test_l3_36_a_runs_question_names_the_cited_agent_by_the_runs_listing(g1e, monkeypatch):  # noqa: F811
    _seed(g1e, listed=True)
    monkeypatch.setattr(titles, "caller_titles", lambda keys: (_ for _ in ()).throw(AssertionError("no caller read")))
    (repeat,) = results.question_detail(load_settings(), RUN_A, "q1").repeats
    assert [c.label for c in repeat.citations] == [TITLE]
    assert [e.label for e in repeat.path] == [TITLE]


def test_l3_36_with_no_listing_the_callers_own_read_names_it_else_the_citations_text(g1e, monkeypatch):  # noqa: F811
    _seed(g1e, listed=False)
    monkeypatch.setattr(titles, "caller_titles", lambda keys: {("agent", SPACE): TITLE})
    assert [c.label for c in results.question_detail(load_settings(), RUN_A, "q1").repeats[0].citations] == [TITLE]
    monkeypatch.setattr(titles, "caller_titles", lambda keys: {})
    assert [c.label for c in results.question_detail(load_settings(), RUN_A, "q1").repeats[0].citations] == ["[dev team"]


def test_l3_36_the_callers_read_is_its_own_client_by_ref_and_a_refused_one_names_nothing(monkeypatch):
    from databricks.sdk.errors import PermissionDenied

    def get_space(ref):
        if ref == SPACE:
            return SimpleNamespace(title=TITLE)
        raise PermissionDenied("no")

    ws = SimpleNamespace(genie=SimpleNamespace(get_space=get_space),
                         lakeview=SimpleNamespace(get=lambda ref: SimpleNamespace(display_name="Ops board")))
    monkeypatch.setattr(titles, "_caller_client", lambda: ws)
    got = titles.caller_titles([("agent", SPACE), ("agent", "f" * 32), ("dashboard", "d" * 32), ("table_or_metric_view", "a.b.c")])
    assert got == {("agent", SPACE): TITLE, ("dashboard", "d" * 32): "Ops board"}


def test_l3_36_a_stored_live_answer_is_read_with_the_agent_named_by_its_title(monkeypatch):
    # Chat's answer read, accept_answer's expected_sources and a conversation's turns all read through this one reader.
    from backend.services import genie_one_eval_store as store

    doc = {"schema_version": 1, "run_id": RUN_A, "question_id": "q1", "repeat": 1, "identity": "caller",
           "status": "completed", "asked_at": "2026-12-06T10:00:00+00:00", "completed_at": "2026-12-06T10:00:05+00:00",
           "polls": 1, "final_answer": RAW, "run_as": "user", "persona": "base",
           "citations": [{"kind": "agent", "ref": SPACE, "label": "[dev team", "url": f"#{ANCHOR}"}]}
    monkeypatch.setattr(store, "question_observations", lambda settings, run_id, qid: [
        {"repeat": 1, "persona": "base", "observation": json.dumps(doc)}])
    monkeypatch.setattr(titles, "run_titles", lambda settings, run_id: {})
    monkeypatch.setattr(titles, "caller_titles", lambda keys: {("agent", SPACE): TITLE})
    obs = live._observation_reader(load_settings())(RUN_A, "q1", 1)
    assert [c.label for c in obs.citations] == [TITLE]
    assert obs.final_answer == RAW  # the answer's own text is kept as Genie One wrote it


def test_l3_36_the_streamed_citation_names_the_agent_by_its_title():
    events = [("final_answer", {"text": RAW}),
              ("citation", {"kind": "agent", "ref": SPACE, "label": "[dev team", "url": f"#{ANCHOR}", "names_a_source": True}),
              ("citation", {"kind": "page", "ref": "p-1", "label": "Guide", "url": "u", "names_a_source": True})]
    named = list(live.titled_events(iter(events), lambda kind, ref: TITLE if (kind, ref) == ("agent", SPACE) else None))
    assert [p.get("label") for _, p in named] == [None, TITLE, "Guide"]
