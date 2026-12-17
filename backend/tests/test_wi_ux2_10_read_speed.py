"""The reads under the screens run their independent statements at once.

holds a skeleton to 1 second and content to 2.5 on dev. Each warehouse statement
takes about half a second there, so a read made of ten statements one after another can't meet
it. These tests hold each read's statements to a few waves, and its answer to the same one the
statements give one at a time.
"""

from __future__ import annotations

import contextvars
import threading
import time

import pytest

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import RUN_A, RUN_B, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_m2_fixtures import seed_run_a, seed_run_b

DELAY_S = 0.1
WAVE_S = 0.5  # long beside a thread's start under a loaded parallel run, so a late start isn't a wave


class Slow:
    """Each fake warehouse statement or volume download taking DELAY_S, counting them and the
    most in flight at once."""

    def __init__(self, inner):
        self.inner, self.count, self.in_flight, self.most = inner, 0, 0, 0
        self.lock = threading.Lock()

    def __call__(self, settings, sql, params=None):
        return self.slowly(self.inner, settings, sql, params)

    def slowly(self, call, *args):
        with self.lock:
            self.count += 1
            self.in_flight += 1
            self.most = max(self.most, self.in_flight)
        try:
            time.sleep(DELAY_S)
            return call(*args)
        finally:
            with self.lock:
                self.in_flight -= 1


def _one_at_a_time(*calls):
    return tuple(call() for call in calls)


@pytest.fixture
def reads(g1e):
    wh = g1e.warehouse
    wh.create_contract_tables()
    recs = seed_run_a(wh)
    seed_run_b(wh)
    wh.insert("fix_applications", recommendation_id=recs["q3"], applied_by="admin@example.com",
              applied_at="2026-10-31T10:00:00+00:00", before_run_id=RUN_A)
    g1e.ws.files_content = {
        f"/Volumes/q/sets/set_{n}.yaml": f"scope: s{n}\nquestions: []\n".encode() for n in range(4)}
    g1e.slow = Slow(wh)
    g1e.monkeypatch.setattr(store, "execute", g1e.slow)
    download = g1e.ws._files_download
    g1e.download = download
    g1e.ws._files_download = lambda path: g1e.slow.slowly(download, path)
    return g1e


def _timed(rig, path: str) -> tuple[dict | list, float]:
    rig.slow.count = 0
    start = time.monotonic()
    response = rig.get(path)
    assert response.status_code == 200, response.text
    return response.json(), time.monotonic() - start


@pytest.mark.parametrize("path", [
    "/runs?limit=100",
    "/runs?limit=1",  # RUN_A's baseline, RUN_B, isn't on the page: read in further waves
    f"/runs/{RUN_A}",
    f"/runs/{RUN_A}/scorecard",
    f"/runs/{RUN_A}/recommendations",
    f"/runs/{RUN_A}/changes",
    f"/runs/{RUN_A}/progress",
    f"/runs/{RUN_A}/questions/q3",
    "/question-sets",
])
def test_wi_ux2_10_a_read_runs_its_statements_at_once_and_answers_the_same(reads, path):
    """Its statements run in at most 0.6 waves per statement, counted, not timed: a wall-clock bound
    also counted the fake warehouse's own work, about 67 ms a wave, and failed on a busy machine
    with the reads still in 3 waves."""
    with reads.monkeypatch.context() as m:
        m.setattr(store, "together", _one_at_a_time)
        expected, _ = _timed(reads, path)
    statements = reads.slow.count

    # A warm volume list downloads no file (pinned in test_q27j_one_reader); this read is cold again, so its
    # downloads are counted as the first read's were.
    from backend.services import genie_one_eval_question_sets as question_sets
    question_sets.clear_described_cache()
    read_cache.clear_all()  # A list read is kept per caller; this one is cold again, as the first was
    counter = Waves(reads.warehouse)
    reads.monkeypatch.setattr(store, "execute", counter)
    reads.ws._files_download = lambda p: counter.slowly(reads.download, p)
    body, _ = _timed(reads, path)

    assert body == expected
    assert counter.count == statements, f"{path}: {counter.count} statements, {statements} one at a time"
    assert counter.widest() > 1, f"{path}: one statement at a time"
    assert counter.most() <= 0.6 * statements, (
        f"{path}: {counter.most()} waves for {statements} statements",
        sorted((round(s, 2), w) for s, _, w in counter.spans))


def test_wi_ux2_10_together_answers_in_call_order_with_every_call_at_once():
    def after(seconds, value):
        def call():
            time.sleep(seconds)
            return value
        return call

    start = time.monotonic()
    result = store.together(after(0.3, "a"), after(0.1, "b"), after(0.2, "c"))

    assert result == ("a", "b", "c")
    assert time.monotonic() - start < 0.5


def test_wi_ux2_10_together_raises_the_first_failure_by_call_order_after_every_call_ends():
    ended = []

    def fails(seconds, exc):
        def call():
            time.sleep(seconds)
            ended.append(exc)
            raise exc
        return call

    first, second = store.StatementError("first"), store.StatementError("second")
    with pytest.raises(store.StatementError) as raised:
        store.together(fails(0.2, first), fails(0.0, second), lambda: ended.append("ok"))

    assert raised.value is first
    assert len(ended) == 3


def test_wi_ux2_10_together_runs_each_call_in_the_callers_context():
    var = contextvars.ContextVar("caller", default="none")
    var.set("request-1")

    assert store.together(var.get, var.get) == ("request-1", "request-1")


def test_wi_ux2_10_together_nested_inside_together_finishes():
    def inner():
        return store.together(lambda: 1, lambda: 2)

    assert store.together(inner, inner, inner) == ((1, 2), (1, 2), (1, 2))


def test_wi_ux2_10_the_seed_holds_what_the_reads_need(reads):
    """The parametrized reads cover a baseline off the page and a fix with an application."""
    rows = {r["run_id"]: r for r in reads.get("/runs?limit=1").json()}
    assert list(rows) == [RUN_A]
    assert rows[RUN_A]["baseline"]["run_id"] == RUN_B
    recs = reads.get(f"/runs/{RUN_A}/recommendations").json()
    states = [r["fix_state"] for g in recs["groups"] for lv in g["levers"] for r in lv["recommendations"]]
    assert "applied" in states


class Waves:
    """Each statement's wave: one more than the latest wave of a statement that ended before
    it started. Statements that start together are one wave."""

    def __init__(self, inner):
        self.inner, self.spans = inner, []
        self.lock = threading.Lock()

    def __call__(self, settings, sql, params=None):
        return self.slowly(self.inner, settings, sql, params)

    def slowly(self, call, *args):
        start = time.monotonic()
        with self.lock:
            wave = 1 + max((w for _, end, w in self.spans if end <= start), default=0)
        time.sleep(WAVE_S)
        try:
            return call(*args)
        finally:
            with self.lock:
                self.spans.append((start, time.monotonic(), wave))

    @property
    def count(self) -> int:
        return len(self.spans)

    def most(self) -> int:
        return max((w for *_, w in self.spans), default=0)

    def widest(self) -> int:
        """The most statements in one wave."""
        waves = [w for *_, w in self.spans]
        return max((waves.count(w) for w in set(waves)), default=0)


@pytest.mark.parametrize("path, waves", [
    (f"/runs/{RUN_A}", 1),                # the baseline's facts read with the run, by candidate
    ("/runs?limit=100", 2),               # the page, then what its rows need
    ("/runs?limit=1", 3),                 # and the baseline off the page
    (f"/runs/{RUN_A}/recommendations", 1),  # the fixes and their state, keyed by the run
    ("/question-sets", 1),                # the datasets' counts read with the runs that used them
])
def test_wi_ux2_10_a_read_takes_at_most_its_waves(reads, path, waves):
    counter = Waves(reads.warehouse)
    reads.monkeypatch.setattr(store, "execute", counter)

    assert reads.get(path).status_code == 200

    assert counter.most() <= waves, sorted((round(s, 2), w) for s, _, w in counter.spans)


@pytest.mark.parametrize("scope", ["finance-q3", "finance_q3", None, ""])
def test_wi_ux2_10_a_runs_baselines_read_by_run_are_its_scope_keys(g1e, scope):
    from backend.services import genie_one_eval_results as results
    from backend.services.genie_one_eval_settings import load_settings

    wh = g1e.warehouse
    wh.create_contract_tables()
    seed_run_a(wh)
    seed_run_b(wh)
    assert g1e.post(f"/runs/{RUN_B}/baseline").status_code == 200
    with wh.lock:
        wh.db.execute("UPDATE runs SET scope = ? WHERE run_id = ?", (scope, RUN_A))
        wh.db.commit()
    settings = load_settings()
    row = store.get_run(settings, RUN_A)

    by_keys = results.baseline_index(settings, results._scope_keys([row]))
    by_run = results.baseline_index(settings, [], of_run=RUN_A)

    assert by_run == by_keys


def test_wi_ux2_10_a_runs_fix_state_read_by_run_is_its_fixes(reads):
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    ids = sorted(r["recommendation_id"] for r in store.recommendations(settings, RUN_A))
    assert ids

    assert store.newest_fix_applications(settings, [], of_run=RUN_A) == store.newest_fix_applications(settings, ids)
    assert store.newest_fix_applications(settings, ids)
    assert store.newest_verifications(settings, [], of_run=RUN_A) == store.newest_verifications(settings, ids)


def test_wi_ux2_10_the_dataset_runs_summaries_read_at_once_are_theirs(reads):
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    ids = [r["run_id"] for r in store.dataset_runs(settings)]
    assert ids

    assert store.dataset_run_summaries(settings) == store.question_summaries(settings, ids)


def test_wi_ux2_10_a_runs_detail_reads_at_most_12_statements(reads):
    """Dev's warehouse runs a screen's statements in turn, so each one the detail drops is time."""
    _, _ = _timed(reads, f"/runs/{RUN_A}")
    reads.slow.count = 0
    _timed(reads, f"/runs/{RUN_A}")

    assert reads.slow.count <= 12


def test_wi_ux2_10_the_questions_read_once_gives_their_ids_and_summaries(reads):
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    run_ids = [RUN_A, RUN_B, "no-such-run"]

    assert store.question_ids_and_summaries(settings, run_ids) == (
        store.question_ids(settings, run_ids), store.question_summaries(settings, run_ids))
    assert store.question_ids_and_summaries(settings, []) == ({}, {})


def test_wi_ux2_10_the_history_read_is_this_runs_row_and_every_other_in_order(reads):
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    own, others = store.history_runs(settings, RUN_A)

    assert own["run_id"] == RUN_A and {"status", "started_at", "finished_at", "config_json"} <= set(own)
    assert [r["run_id"] for r in others] == [r["run_id"] for r in sorted(
        (r for r in store.runs_by_id(settings, [RUN_B]) if r["run_id"] != RUN_A),
        key=lambda r: (str(r["started_at"]), r["run_id"]))]
    assert store.history_runs(settings, "no-such-run") == (None, [])


def test_wi_ux2_10_the_baseline_candidates_read_with_the_run_hold_the_baseline_it_chooses(reads):
    from backend.services import genie_one_eval_results as results
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    chosen = {b.run_id for b in results.baseline_index(settings, [], of_run=RUN_A).values()}
    rows, (ids, summaries), scores = results.baseline_candidate_reads(settings, RUN_A)

    assert chosen and chosen <= {r["run_id"] for r in rows}
    assert chosen <= set(ids) and chosen <= set(summaries)
    assert chosen <= {s["run_id"] for s in scores}


def test_wi_ux2_10_a_runs_detail_is_the_same_with_its_baseline_read_by_candidate_or_on_demand(reads):
    from backend.services import genie_one_eval_results as results

    by_candidate, _ = _timed(reads, f"/runs/{RUN_A}")
    reads.monkeypatch.setattr(results, "baseline_candidate_reads", lambda settings, run_id: ([], ({}, {}), []))
    on_demand, _ = _timed(reads, f"/runs/{RUN_A}")

    assert by_candidate["baseline_run"] is not None
    assert by_candidate == on_demand


def test_wi_ux2_10_a_runs_row_is_one_statement_for_every_screen_read_that_wants_it(reads):
    """The summary screen's detail, scorecard and recommendations each read the run's row at once;
    one statement then serves all three (store.execute shares an identical SELECT in flight)."""
    from backend.services.genie_one_eval_settings import load_settings

    settings = load_settings()
    seen = []
    inner = reads.slow.inner
    reads.monkeypatch.setattr(store, "execute", lambda s, sql, params=None: seen.append((sql, params)) or inner(s, sql, params))

    row, with_cost = store.get_run(settings, RUN_A), store.run_row(settings, RUN_A)

    assert seen[0] == seen[1]
    assert row == {k: v for k, v in with_cost.items() if k != "cost_json"}
    assert store.get_run(settings, "no-such-run") is None
