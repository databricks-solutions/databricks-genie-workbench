"""GET /benchmarks took 9-11 s on a cold read with three benchmarks.

The cost was never the item count: each phase of the list is one batch, so the count is constant in the benchmarks
(PF1 pinned 20, with the by-level reads faked out). The cost was the chain. The phases ran one after another, and
the same runs were read again:

- the benchmarks' rows, the generated benchmarks' item counts, the scopes' heads, their benchmark versions and the
  volume's question sets were read one after another, though none needs another's answer;
- the latest versions' newest runs, the earlier versions' newest runs and the trends' runs were three reads in turn;
- the latest runs and the trend runs (mostly the same runs) were each summarised by their own ``_run_summaries``
  (seven statements, three steps deep, each time);
- the by-level figures (``scorecard.level_strengths``, four statements) were read five times for the same runs: twice
  in each _run_summaries (the baselines', then the rows', one after the other), once for the latest runs' headlines
  and once more for the trends.

Here that is 44 statements in a chain 16 deep; at about half a second a statement on a SQL warehouse, the 9-11 s the
sandbox measured. These tests pin the statement count, the by-level reads, the chain's depth (each statement held for
a fixed time: a statement's depth is one more than the deepest that ended before it started), and that the response
is what it was. The world: a resolved scope with two generated runs, three authored benchmarks (one whose latest
version never ran, so it shows an earlier run), one with no version, and one imported question set with a run.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import UTC, datetime

import pytest

from backend.models import QuestionSetInfo
from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_question_sets as question_sets
from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture
from backend.tests._g1e_scorecard_rig import item_row
from backend.tests.test_q27h_benchmarks_latest_run import _card, _run

VOLUME_FILE = "/Volumes/main/genie_one_eval/question_sets/orders_target.yaml"
RUNS = [  # (run_id, the ref it ran, started_at, scope)
    ("00000000-0000-4000-8000-0000000000a1", "finance_checks", 1, "2026-12-01T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000a2", "finance_checks", 2, "2026-12-02T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000a3", "finance_checks", 2, "2026-12-03T09:00:00+00:00"),
    ("00000000-0000-4000-8000-0000000000a4", "ops_checks", 1, "2026-12-04T09:00:00+00:00"),  # v2 never ran
    ("00000000-0000-4000-8000-0000000000a5", "sales_checks", 1, "2026-12-05T09:00:00+00:00"),
]
GENERATED_RUNS = [("00000000-0000-4000-8000-0000000000b1", "2026-12-06T09:00:00+00:00"),
                  ("00000000-0000-4000-8000-0000000000b2", "2026-12-07T09:00:00+00:00")]
IMPORTED_RUN = ("00000000-0000-4000-8000-0000000000c9", "2026-12-08T09:00:00+00:00")
AUTHORED = [  # (key, name, latest_version, created_at)
    ("finance_checks", "Finance checks", 2, "2026-11-21T09:00:00+00:00"),
    ("ops_checks", "Ops checks", 2, "2026-11-22T09:00:00+00:00"),
    ("sales_checks", "Sales checks", 1, "2026-11-23T09:00:00+00:00"),
    ("empty_checks", "Empty checks", None, "2026-11-24T09:00:00+00:00"),
]

# The cold read's cost in this world, the by-level reads read for real. Before PF2 (d37d119b4): 44 statements, five
# by-level reads (20 of the 44: two per _run_summaries, one for the latest runs, one for the trends), a chain 16 deep.
# Now: 17 statements, one by-level read, a chain 4 deep (one step of slack in MAX_DEPTH for a slow machine).
STATEMENTS = 17
LEVEL_READS = 1
MAX_DEPTH = 5
HOLD_S = 0.15  # each statement's (and the volume listing's) time on the fake warehouse, for the depth


def _ref(key: str, n: int) -> str:
    return f"main.genie_one_eval.benchmark_{key}__b{n}"


@pytest.fixture(autouse=True)
def _fresh_caches():
    read_cache.clear_all()
    yield
    read_cache.clear_all()


@pytest.fixture
def world(rig, monkeypatch):  # noqa: F811
    rig.resolved(SCOPE)
    # A whole item (the scorecard rig's), so the real by-level read can read it.
    rig.warehouse.insert("benchmark_items", **{**item_row("g-1", "certified"), "scope_id": SCOPE, "scope_version": 1,
                                               "benchmark_version": 1, "created_at": "2026-11-20T09:00:00+00:00"})
    rig.warehouse.create_contract_tables("benchmarks")
    for key, name, latest, created in AUTHORED:
        rig.warehouse.insert(
            "benchmarks", benchmark_id=key, name=name, owner=ADMIN["X-Forwarded-Email"], source="authored",
            latest_version=latest, created_at=created, updated_at=created if latest else None,
            origin_counts_json=json.dumps({"chat": 2, "csv": 0, "generated": 0, "corrected": 0}) if latest else None)
    for run_id, key, n, started in RUNS:
        _run(rig, run_id, _ref(key, n), started_at=started)
    for run_id, started in GENERATED_RUNS:
        _run(rig, run_id, _ref("finance_revenue", 1), started_at=started, scope_id=SCOPE)
    _run(rig, IMPORTED_RUN[0], VOLUME_FILE, started_at=IMPORTED_RUN[1], config={})
    monkeypatch.setattr(store, "warehouse_starting", lambda settings: False)
    files = [QuestionSetInfo(ref=VOLUME_FILE, name="orders_target", scope="orders", kind="target", question_count=3,
                             version="ab" * 32, error=None)]
    monkeypatch.setattr(question_sets, "_list_files", lambda settings: list(files))
    return rig


@pytest.fixture
def carded(world, monkeypatch):  # noqa: F811
    """The world with every ready run's by-level figures read as 0.9 (the synthetic runs have no scored items)."""
    monkeypatch.setattr(scorecard, "level_strengths", lambda settings, run_ids: {r: _card(0.9) for r in run_ids})
    return world


class _Chain:
    """Every statement sent, and the depth of the chain they form: a statement's depth is one more than the deepest
    statement that had ended before it started. Each is held HOLD_S, so reads sent at once overlap and reads that wait
    on another's answer don't."""

    def __init__(self):
        self.lock = threading.Lock()
        self.ended: list[tuple[float, int]] = []
        self.sent: list[str] = []
        self.depth = 0

    def hold(self, what: str, call):
        start = time.monotonic()
        with self.lock:
            level = 1 + max((lv for end, lv in self.ended if end <= start), default=0)
            self.sent.append(what)
        time.sleep(HOLD_S)
        try:
            return call()
        finally:
            with self.lock:
                self.ended.append((time.monotonic(), level))
                self.depth = max(self.depth, level)


def _measured(world, monkeypatch, path="/benchmarks", *, held=False):  # noqa: F811
    read_cache.clear_all()  # every measure is a cold read
    chain = _Chain()
    real_execute, real_files = store.execute, question_sets._list_files

    def execute(settings, sql, params=None):
        if not held:
            chain.sent.append(sql)
            return real_execute(settings, sql, params)
        return chain.hold(sql, lambda: real_execute(settings, sql, params))

    monkeypatch.setattr(store, "execute", execute)
    if held:
        monkeypatch.setattr(question_sets, "_list_files", lambda settings: chain.hold("volume", lambda: real_files(settings)))
    try:
        response = world.get(path, headers=ADMIN)
    finally:
        monkeypatch.setattr(store, "execute", real_execute)
        monkeypatch.setattr(question_sets, "_list_files", real_files)
    assert response.status_code == 200, response.text
    return response.json(), chain



def _shown(chain) -> list[str]:
    return [" ".join(s.split())[:90] for s in chain.sent]


def test_pf2_the_list_sends_the_pinned_statements(world, monkeypatch):  # noqa: F811
    _, chain = _measured(world, monkeypatch)
    assert len(chain.sent) == STATEMENTS, _shown(chain)


def test_pf2_the_latest_and_trend_runs_are_summarised_once(world, monkeypatch):  # noqa: F811
    """One _run_summaries for both: its per-run reads (the questions' summaries, the scores, the baselines) once."""
    _, chain = _measured(world, monkeypatch)
    summaries = [s for s in chain.sent if "MAX(kind) AS max_kind" in s]
    scores = [s for s in chain.sent if "s.run_id, s.question_id, s.check_id" in s]
    assert (len(summaries), len(scores)) == (1, 1), _shown(chain)


def test_pf2_a_runs_by_level_figures_are_read_once_in_the_list(world, monkeypatch):  # noqa: F811
    """The summaries' by-level read (results.run_strengths), the latest runs' headlines (scopes.summary_runs) and the
    trends' figures were each their own scorecard.level_strengths (four statements each); a run is now read once."""
    _, chain = _measured(world, monkeypatch)
    assert sum("AS of_run" in s for s in chain.sent) == LEVEL_READS, _shown(chain)


def test_pf2_the_reads_that_need_no_other_go_at_once(world, monkeypatch):  # noqa: F811
    _, chain = _measured(world, monkeypatch, held=True)
    assert chain.depth <= MAX_DEPTH, (chain.depth, _shown(chain))


def test_pf2_the_first_paint_reads_its_sources_at_once(world, monkeypatch):  # noqa: F811
    """runs=false: the rows, the generated benchmarks' counts, the scopes' heads and their benchmark versions, and the
    volume, side by side."""
    _, chain = _measured(world, monkeypatch, "/benchmarks?runs=false", held=True)
    assert len(chain.sent) == 5 and chain.depth == 1, (chain.depth, _shown(chain))


def test_pf2_a_figure_read_once_is_not_read_again_and_nothing_outlives_the_block():
    """scorecard.one_read_per_run: inside it a run's figures (or that it has none) are read once; outside it, and in
    the next block, every call reads."""
    calls: list[list[str]] = []

    def read(settings, ids):
        calls.append(list(ids))
        return {r: f"figure of {r}" for r in ids if r != "none"}

    real = scorecard._read_level_strengths
    scorecard._read_level_strengths = read
    try:
        with scorecard.one_read_per_run():
            assert scorecard.level_strengths(None, ["a", "none"]) == {"a": "figure of a"}
            assert scorecard.level_strengths(None, ["a", "b", "none"]) == {"a": "figure of a", "b": "figure of b"}
        assert calls == [["a", "none"], ["b"]]
        assert scorecard.level_strengths(None, ["a"]) == {"a": "figure of a"}
        with scorecard.one_read_per_run():
            scorecard.level_strengths(None, ["a"])
        assert calls[2:] == [["a"], ["a"]]
    finally:
        scorecard._read_level_strengths = real


# --- the response is what it was --------------------------------------------------------------------------------------


def _z(stamp: str) -> str:
    return datetime.fromisoformat(stamp).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_pf2_the_response_reads_as_the_rules_say(carded, monkeypatch):  # noqa: F811
    listed, _ = _measured(carded, monkeypatch)
    assert [b["benchmark_id"] for b in listed] == [
        "finance_revenue", "empty_checks", "sales_checks", "ops_checks", "finance_checks", "set_78af5a6e16fa"]
    got = {b["benchmark_id"]: b for b in listed}
    fin, ops, sales, empty = got["finance_checks"], got["ops_checks"], got["sales_checks"], got["empty_checks"]
    # An authored benchmark's latest run is its newest over every version, its trend every version's finished runs.
    assert fin["latest_run"]["run_id"] == RUNS[2][0] and fin["earlier_run"] is None
    assert [p["run_id"] for p in fin["trend"]] == [RUNS[0][0], RUNS[1][0], RUNS[2][0]]
    assert fin["question_set_ref"] == _ref("finance_checks", 2) and fin["latest_version"] == 2
    # Its latest version never ran: the earlier version's run is its earlier_run.
    assert ops["latest_run"]["run_id"] == RUNS[3][0]
    assert ops["earlier_run"] == {"version": 1, "run_id": RUNS[3][0], "started_at": _z(RUNS[3][3])}
    assert sales["latest_run"]["run_id"] == RUNS[4][0] and sales["earlier_run"] is None
    assert (empty["latest_run"], empty["earlier_run"], empty["trend"], empty["question_set_ref"]) == (None, None, [], None)
    generated = got["finance_revenue"]
    by_level = {"evaluable": 4, "total": 4, "value": 0.9}
    assert generated["latest_run"] == {
        "certified": by_level, "change_pts": 0.0, "defined": by_level, "error": None,
        "finished_at": _z(GENERATED_RUNS[1][1]), "fixes_waiting": 0,
        "headline": {"evaluable": 20, "total": 23, "value": 0.9}, "run_id": GENERATED_RUNS[1][0],
        "started_at": _z(GENERATED_RUNS[1][1]), "status": "succeeded", "triggered_by": ADMIN["X-Forwarded-Email"]}
    assert generated["trend"] == [{"run_id": r, "started_at": _z(s), "value": 0.9} for r, s in GENERATED_RUNS]
    imported = got["set_78af5a6e16fa"]
    assert imported["question_set_ref"] == VOLUME_FILE and imported["latest_run"]["run_id"] == IMPORTED_RUN[0]


def test_pf2_the_response_is_the_one_before_pf2(carded, monkeypatch):  # noqa: F811
    """The whole response, field by field, as the list gave it on d37d119b4 (SNAPSHOT_JSON; the scope's created_at is
    the test's own time)."""
    listed, _ = _measured(carded, monkeypatch)
    expected = json.loads(SNAPSHOT_JSON)
    expected[0]["created_at"] = listed[0]["created_at"]
    assert listed == expected


SNAPSHOT_JSON = (
    '[{"benchmark_id":"finance_revenue","created_at":"<the scope is created at the test>","earlier_run":null,'
    '"kind":null,"latest_run":{"certified":{"evaluable":4,"total":4,"value":0.9},"change_pts":0.0,"defined":{'
    '"evaluable":4,"total":4,"value":0.9},"error":null,"finished_at":"2026-12-07T09:00:00Z","fixes_waiting":0'
    ',"headline":{"evaluable":20,"total":23,"value":0.9},"run_id":"00000000-0000-4000-8000-0000000000b2","sta'
    'rted_at":"2026-12-07T09:00:00Z","status":"succeeded","triggered_by":"admin@example.com"},"latest_version'
    '":1,"name":"Finance revenue","origin":"generated","origin_counts":{"chat":0,"corrected":0,"csv":0,"gener'
    'ated":1},"owner":"admin@example.com","question_set_ref":"main.genie_one_eval.benchmark_finance_revenue__'
    'b1","saved_at":"2026-11-20T09:00:00Z","scope_id":"finance-revenue","source":"generated","trend":[{"run_i'
    'd":"00000000-0000-4000-8000-0000000000b1","started_at":"2026-12-06T09:00:00Z","value":0.9},{"run_id":"00'
    '000000-0000-4000-8000-0000000000b2","started_at":"2026-12-07T09:00:00Z","value":0.9}]},{"benchmark_id":"'
    'empty_checks","created_at":"2026-11-24T09:00:00Z","earlier_run":null,"kind":null,"latest_run":null,"late'
    'st_version":null,"name":"Empty checks","origin":"chat","origin_counts":null,"owner":"admin@example.com",'
    '"question_set_ref":null,"saved_at":null,"scope_id":null,"source":"authored","trend":[]},{"benchmark_id":'
    '"sales_checks","created_at":"2026-11-23T09:00:00Z","earlier_run":null,"kind":null,"latest_run":{"certifi'
    'ed":{"evaluable":4,"total":4,"value":0.9},"change_pts":null,"defined":{"evaluable":4,"total":4,"value":0'
    '.9},"error":null,"finished_at":"2026-12-05T09:00:00Z","fixes_waiting":0,"headline":{"evaluable":20,"tota'
    'l":23,"value":0.9},"run_id":"00000000-0000-4000-8000-0000000000a5","started_at":"2026-12-05T09:00:00Z","'
    'status":"succeeded","triggered_by":"admin@example.com"},"latest_version":1,"name":"Sales checks","origin'
    '":"chat","origin_counts":{"chat":2,"corrected":0,"csv":0,"generated":0},"owner":"admin@example.com","que'
    'stion_set_ref":"main.genie_one_eval.benchmark_sales_checks__b1","saved_at":"2026-11-23T09:00:00Z","scope'
    '_id":null,"source":"authored","trend":[{"run_id":"00000000-0000-4000-8000-0000000000a5","started_at":"20'
    '26-12-05T09:00:00Z","value":0.9}]},{"benchmark_id":"ops_checks","created_at":"2026-11-22T09:00:00Z","ear'
    'lier_run":{"run_id":"00000000-0000-4000-8000-0000000000a4","started_at":"2026-12-04T09:00:00Z","version"'
    ':1},"kind":null,"latest_run":{"certified":{"evaluable":4,"total":4,"value":0.9},"change_pts":null,"defin'
    'ed":{"evaluable":4,"total":4,"value":0.9},"error":null,"finished_at":"2026-12-04T09:00:00Z","fixes_waiti'
    'ng":0,"headline":{"evaluable":20,"total":23,"value":0.9},"run_id":"00000000-0000-4000-8000-0000000000a4"'
    ',"started_at":"2026-12-04T09:00:00Z","status":"succeeded","triggered_by":"admin@example.com"},"latest_ve'
    'rsion":2,"name":"Ops checks","origin":"chat","origin_counts":{"chat":2,"corrected":0,"csv":0,"generated"'
    ':0},"owner":"admin@example.com","question_set_ref":"main.genie_one_eval.benchmark_ops_checks__b2","saved'
    '_at":"2026-11-22T09:00:00Z","scope_id":null,"source":"authored","trend":[{"run_id":"00000000-0000-4000-8'
    '000-0000000000a4","started_at":"2026-12-04T09:00:00Z","value":0.9}]},{"benchmark_id":"finance_checks","c'
    'reated_at":"2026-11-21T09:00:00Z","earlier_run":null,"kind":null,"latest_run":{"certified":{"evaluable":'
    '4,"total":4,"value":0.9},"change_pts":null,"defined":{"evaluable":4,"total":4,"value":0.9},"error":null,'
    '"finished_at":"2026-12-03T09:00:00Z","fixes_waiting":0,"headline":{"evaluable":20,"total":23,"value":0.9'
    '},"run_id":"00000000-0000-4000-8000-0000000000a3","started_at":"2026-12-03T09:00:00Z","status":"succeede'
    'd","triggered_by":"admin@example.com"},"latest_version":2,"name":"Finance checks","origin":"chat","origi'
    'n_counts":{"chat":2,"corrected":0,"csv":0,"generated":0},"owner":"admin@example.com","question_set_ref":'
    '"main.genie_one_eval.benchmark_finance_checks__b2","saved_at":"2026-11-21T09:00:00Z","scope_id":null,"so'
    'urce":"authored","trend":[{"run_id":"00000000-0000-4000-8000-0000000000a1","started_at":"2026-12-01T09:0'
    '0:00Z","value":0.9},{"run_id":"00000000-0000-4000-8000-0000000000a2","started_at":"2026-12-02T09:00:00Z"'
    ',"value":0.9},{"run_id":"00000000-0000-4000-8000-0000000000a3","started_at":"2026-12-03T09:00:00Z","valu'
    'e":0.9}]},{"benchmark_id":"set_78af5a6e16fa","created_at":"1970-01-01T00:00:00Z","earlier_run":null,"kin'
    'd":"target","latest_run":{"certified":null,"change_pts":null,"defined":null,"error":null,"finished_at":"'
    '2026-12-08T09:00:00Z","fixes_waiting":0,"headline":{"evaluable":0,"total":1,"value":null},"run_id":"0000'
    '0000-0000-4000-8000-0000000000c9","started_at":"2026-12-08T09:00:00Z","status":"succeeded","triggered_by'
    '":"admin@example.com"},"latest_version":1,"name":"orders_target","origin":"imported","origin_counts":nul'
    'l,"owner":"","question_set_ref":"/Volumes/main/genie_one_eval/question_sets/orders_target.yaml","saved_a'
    't":null,"scope_id":null,"source":"imported","trend":[]}]'
)
