"""(question-workspace-notes.md section 4): every node on a run's map carries its real
name. A Genie Agent or dashboard the run only handed off to or expected is named from the evaluation identity's
listing that the run's prepare recorded (uc 1.33); a node nothing named says why in ``meta.unnamed`` instead of
leaving its opaque ID to be read as a name.

Synthetic data only: every ID and title below is made up.
"""

from __future__ import annotations

from datetime import UTC, datetime

from genie_one_eval import eval_identity_snapshot as snap
from genie_one_eval.contracts.observation import Observation, PathEvent
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.map.graph import build_run_map, node_of, run_asset_titles
from genie_one_eval.store import Store
from genie_one_eval.store.fake import FakeSqlEngine

from .test_wi_f104_identity_snapshot import APP_ID, FakeClient

RUN = "00000000-0000-4000-8000-00000000c0de"
OTHER_RUN = "00000000-0000-4000-8000-00000000c0df"
NOW = datetime(2026, 12, 4, 9, 0, tzinfo=UTC)
AGENT, LOST_AGENT = "a1" * 16, "b2" * 16
DASH = "01ef" + "3" * 28
PAGE = "00000000-0000-4000-8000-00000000beef"
TABLE = "cat_syn.sch_syn.tbl_orders"


def _question() -> Question:
    return Question(id="q-1", question="Synthetic question?", expected_sources=[
        {"kind": "dashboard", "ref": DASH}, {"kind": "page", "ref": PAGE}, {"kind": "agent", "ref": LOST_AGENT},
        {"kind": "table_or_metric_view", "ref": TABLE}])


def _observation() -> Observation:
    path = [PathEvent(seq=1, kind="handoff", ref=f"agent:{AGENT}", label="Genie Agent"),
            PathEvent(seq=2, kind="sql_table", ref=f"table:{TABLE}", label=TABLE)]
    return Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=NOW,
                       completed_at=NOW, polls=1, final_answer="Synthetic.", citations=[], path=path, missing=[])


def _nodes(titles) -> dict[str, dict]:
    built = build_run_map(RUN, [_question()], [_observation()], None, now=NOW, titles=titles)
    return {n["id"]: n for n in built["graph"]["assets"]["nodes"]}


def _store() -> Store:
    store = Store(FakeSqlEngine(), "main", "genie_one_eval")
    store.ensure_tables()
    return store


def _record(store, client, run_ref=RUN):
    snap.record(store, client=client, principal=APP_ID, recorded_by="prepare", run_ref=run_ref, now=lambda: NOW)


AGENT_ID, LOST_ID, DASH_ID, PAGE_ID = (node_of(r)[0] for r in (f"agent:{AGENT}", f"agent:{LOST_AGENT}",
                                                               f"dashboard:{DASH}", f"page:{PAGE}"))


def test_an_agent_and_a_dashboard_take_their_titles_from_the_runs_listing():
    store = _store()
    _record(store, FakeClient(pages={None: ([(AGENT, "Synthetic sales agent")], None)},
                              dashboards=[(DASH, "Synthetic revenue board")]))
    nodes = _nodes(run_asset_titles(store, RUN))
    assert nodes[AGENT_ID]["label"] == "Synthetic sales agent"  # the hand-off's own label is generic, never a name
    assert nodes[DASH_ID]["label"] == "Synthetic revenue board"  # only expected: no path event named it
    assert "unnamed" not in (nodes[AGENT_ID].get("meta") or {})
    assert "unnamed" not in (nodes[DASH_ID].get("meta") or {})


def test_a_node_with_no_title_says_why_and_a_data_asset_is_never_unnamed():
    store = _store()
    _record(store, FakeClient(pages={None: ([(AGENT, None)], None)}, dashboards=[]))
    nodes = _nodes(run_asset_titles(store, RUN))
    reasons = {i: (nodes[i].get("meta") or {}).get("unnamed") for i in (AGENT_ID, LOST_ID, DASH_ID, PAGE_ID)}
    assert reasons == {AGENT_ID: "untitled", LOST_ID: "not_listed", DASH_ID: "not_listed", PAGE_ID: "no_title_source"}
    table = nodes[node_of(f"table:{TABLE}")[0]]
    assert "unnamed" not in (table.get("meta") or {})


def test_with_no_complete_listing_for_the_run_an_agent_is_unnamed_because_it_was_unread():
    store = _store()
    _record(store, FakeClient(fail={"spaces": TimeoutError("cut")}))  # this run's listing: incomplete
    _record(store, FakeClient(pages={None: ([(AGENT, "Another run's agent")], None)}), run_ref=OTHER_RUN)
    titles = run_asset_titles(store, RUN)
    assert titles is None  # neither an incomplete listing nor another run's is this run's view
    assert (_nodes(titles)[AGENT_ID].get("meta") or {}).get("unnamed") == "listing_unread"


def test_l3_36_the_listings_title_names_an_agent_before_a_citations_cut_label():
    # Genie One cuts a bracketed name at its first "]" ("[dev team"); the title read by the
    # ref is the one name, the citation's text only where the listing has none.
    store = _store()
    _record(store, FakeClient(pages={None: ([(AGENT, "[dev team] Listed title")], None)}, dashboards=[]))
    obs = _observation().model_copy(update={"path": [PathEvent(seq=1, kind="citation", ref=f"agent:{AGENT}",
                                                               label="[dev team")]})
    built = build_run_map(RUN, [_question()], [obs], None, now=NOW, titles=run_asset_titles(store, RUN))
    agent = next(n for n in built["graph"]["assets"]["nodes"] if n["id"] == AGENT_ID)
    assert agent["label"] == "[dev team] Listed title" and "unnamed" not in (agent.get("meta") or {})
    # With no listing, the citation's label still names it.
    built = build_run_map(RUN, [_question()], [obs], None, now=NOW, titles=None)
    agent = next(n for n in built["graph"]["assets"]["nodes"] if n["id"] == AGENT_ID)
    assert agent["label"] == "[dev team"


def test_a_failed_listing_read_is_unread_never_a_failure():
    class Broken:
        def select(self, *a, **k):
            raise OSError("down")

    assert run_asset_titles(Broken(), RUN) is None


def test_an_expected_agent_no_path_or_listing_named_takes_the_benchmarks_saved_name():
    # question_set 1.108: the expected source's name. The answer never reached the agent and the run's listing
    # doesn't hold it, so the saved name is the one name, never "Unnamed Genie Agent".
    question = Question(id="q-1", question="Synthetic question?", expected_sources=[
        {"kind": "agent", "ref": LOST_AGENT, "name": "Synthetic operations agent"}])
    built = build_run_map(RUN, [question], [_observation()], None, now=NOW, titles={})
    agent = next(n for n in built["graph"]["assets"]["nodes"] if n["id"] == LOST_ID)
    assert agent["label"] == "Synthetic operations agent" and "unnamed" not in (agent.get("meta") or {})
    # A listing title still comes first (api 1.150).
    built = build_run_map(RUN, [question], [_observation()], None, now=NOW, titles={LOST_ID: "Listed title"})
    agent = next(n for n in built["graph"]["assets"]["nodes"] if n["id"] == LOST_ID)
    assert agent["label"] == "Listed title"
