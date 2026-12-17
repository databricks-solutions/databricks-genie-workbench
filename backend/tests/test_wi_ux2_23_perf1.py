"""WI-UX2-23, AC-WI-UX2-23.5 and 23.6.

23.5: the Benchmarks cards' runs come from one read of every question set's newest runs (GET /runs?per_set=true), in a
constant number of statements; a card's run row is the same RunSummary the list gives for that run.
23.6: GET /config's grant probes run at once, each bounded; a probe past its bound is unknown with reason
probe_timed_out, never ok; the SQL warehouse row's probe runs first, since the table probes read its result.
"""

from __future__ import annotations

import dataclasses
import json
import time
from types import SimpleNamespace

import pytest

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import EvalSettings
from backend.tests._g1e_fakes import MEMBER, g1e  # noqa: F401 - g1e is a fixture
from backend.tests.test_g1e_benchmarks import rig  # noqa: F401 - rig is a fixture
from backend.tests.test_q27h_benchmarks_latest_run import _run  # noqa: F401

# --- AC-WI-UX2-23.5: the Benchmarks cards' runs in one read ---------------------------------------------------------

REF_A = "/Volumes/main/genie_one_eval/question_sets/finance.yaml"
REF_B = "/Volumes/main/genie_one_eval/question_sets/sales.yaml"
RETEST = {"recommendation_ids": ["ab" * 32]}  # a readable retest record: its IDs are 64 hex characters


def _ids(rows) -> list[str]:
    return [r["run_id"] for r in rows]


def _seed(rig, *, depth_runs: int = 0, scope_id: str | None = None):  # noqa: F811
    """Set A: one run per day, the newest failed, and one retest; set B: one running. ``depth_runs`` extra finished
    runs of A, older than the rest, for the depth cut; ``scope_id`` gives A's runs their scope (a baseline is per scope)."""
    for n in range(depth_runs):
        _run(rig, f"00000000-0000-4000-8000-00000000{n:04x}", REF_A, started_at=f"2026-09-01T00:{n:02d}:00+00:00",
             config={"dataset_ref": REF_A}, scope_id=scope_id)
    _run(rig, "00000000-0000-4000-8000-0000000a0001", REF_A, started_at="2026-11-01T09:00:00+00:00", config={}, scope_id=scope_id)
    _run(rig, "00000000-0000-4000-8000-0000000a0002", REF_A, started_at="2026-11-02T09:00:00+00:00", config={}, scope_id=scope_id)
    _run(rig, "00000000-0000-4000-8000-0000000a0003", REF_A, status="failed", started_at="2026-11-03T09:00:00+00:00", config={},
         scope_id=scope_id)
    _run(rig, "00000000-0000-4000-8000-0000000a0004", REF_A, started_at="2026-11-04T09:00:00+00:00",
         config={"retest": RETEST}, scope_id=scope_id)
    _run(rig, "00000000-0000-4000-8000-0000000b0001", REF_B, status="running", started_at="2026-11-04T10:00:00+00:00", config={})


def _count_statements(monkeypatch):
    inner = store.execute
    calls: list[str] = []

    def counted(settings, sql, params=None):
        calls.append(sql)
        return inner(settings, sql, params)

    monkeypatch.setattr(store, "execute", counted)
    return calls


def test_wi_ux2_23_5_per_set_gives_each_sets_newest_run_and_its_newest_finished_runs(rig):  # noqa: F811
    _seed(rig)
    body = rig.get("/runs?per_set=true", headers=MEMBER)
    assert body.status_code == 200, body.text
    rows = body.json()
    a = [r for r in rows if r["question_set_ref"] == REF_A]
    b = [r for r in rows if r["question_set_ref"] == REF_B]
    # A's newest run (the one failed run is newest of any status): a finished one is wanted too, the newest of those
    # And the retest is never a set's run for the card.
    assert "00000000-0000-4000-8000-0000000a0003" in _ids(a)
    assert "00000000-0000-4000-8000-0000000a0002" in _ids(a)
    assert "00000000-0000-4000-8000-0000000a0004" not in _ids(a)
    assert _ids(b) == ["00000000-0000-4000-8000-0000000b0001"]
    # Newest first, as the list lists them.
    started = [r["started_at"] for r in rows]
    assert started == sorted(started, reverse=True)


def test_wi_ux2_23_5_per_set_cuts_the_finished_runs_at_the_depth(rig, monkeypatch):  # noqa: F811
    _seed(rig, depth_runs=store.PER_SET_DEPTH + 3, scope_id="finance")
    everything = rig.get("/runs?limit=100", headers=MEMBER).json()
    rows = [r for r in rig.get("/runs?per_set=true", headers=MEMBER).json() if r["question_set_ref"] == REF_A]
    finished = [r for r in rows if r["status"] in ("succeeded", "partial")]
    # The newest 40 finished runs (0002, 0001 and 38 of the older ones), plus A's newest of any status (the failed 0003).
    # The shown run's baseline, the set's first finished run, is outside the window and comes in beside them: 41 finished.
    assert len(finished) == store.PER_SET_DEPTH + 1
    assert "00000000-0000-4000-8000-0000000a0003" in _ids(rows)
    shown = next(r for r in rows if r["status"] in ("succeeded", "partial"))
    assert shown["baseline"] is not None
    baseline = next(r for r in rows if r["run_id"] == shown["baseline"]["run_id"])
    assert baseline == next(r for r in everything if r["run_id"] == baseline["run_id"])
    assert baseline["started_at"] < min(r["started_at"] for r in finished if r["run_id"] != baseline["run_id"])


def test_wi_ux2_23_5_per_set_rows_are_the_list_rows(rig, monkeypatch):  # noqa: F811
    """Parity: a run's row is the same RunSummary the list gives it, and the rows hold every run the card reads for a set:
    its newest (any status), its shown run (the newest finished, not a retest) and that run's baseline."""
    _seed(rig)
    listed = rig.get("/runs?limit=100", headers=MEMBER).json()
    per_set = rig.get("/runs?per_set=true", headers=MEMBER).json()
    by_id = {r["run_id"]: r for r in per_set}
    for row in per_set:
        assert row == next(r for r in listed if r["run_id"] == row["run_id"])
    for ref in (REF_A, REF_B):
        of_set = [r for r in listed if r["question_set_ref"] == ref and not r.get("retest_of")]
        newest = of_set[0]
        assert newest["run_id"] in by_id
        shown = next((r for r in of_set if r["status"] in ("succeeded", "partial")), None)
        if shown is None:  # B has only its running run: nothing shown, so no baseline is read for it
            continue
        assert shown["run_id"] in by_id
        if shown.get("baseline"):
            assert shown["baseline"]["run_id"] in by_id


def test_wi_ux2_23_5_the_per_set_read_is_a_constant_number_of_statements(rig, monkeypatch):  # noqa: F811
    _seed(rig)
    calls = _count_statements(monkeypatch)
    assert rig.get("/runs?per_set=true", headers=MEMBER).status_code == 200
    few = len(calls)
    for n in range(4):  # four more sets, each with runs
        ref = f"/Volumes/main/genie_one_eval/question_sets/extra_{n}.yaml"
        _run(rig, f"00000000-0000-4000-8000-0000000c000{n}", ref, started_at="2026-11-06T09:00:00+00:00", config={})
    calls.clear()
    read_cache.clear_all()  # The runs were written straight to the warehouse, as a job writes them; read them again
    assert rig.get("/runs?per_set=true", headers=MEMBER).status_code == 200
    many = len(calls)
    assert many == few
    # Pinned (the fixture's six statements): the window read, the baseline index's reads, the baseline runs not in the
    # window, then the summaries' reads. The same count however many sets are listed.
    assert few == 6, calls


def test_wi_ux2_23_5_the_statement_counts_before_and_after(rig, monkeypatch, capsys):  # noqa: F811
    """Measure for the lead: the same data read by the old list (limit 100) and by per_set; the counts print with -s."""
    _seed(rig)
    calls = _count_statements(monkeypatch)
    old = rig.get("/runs?limit=100", headers=MEMBER)
    assert old.status_code == 200
    before_calls = list(calls)
    calls.clear()
    new = rig.get("/runs?per_set=true", headers=MEMBER)
    assert new.status_code == 200
    after_calls = list(calls)
    print(f"\nPERF-1 rows: GET /runs?limit=100 = {len(old.json())} rows, {len(old.content)} bytes; "
          f"GET /runs?per_set=true = {len(new.json())} rows, {len(new.content)} bytes")
    print(f"PERF-1 statements: GET /runs?limit=100 = {len(before_calls)}, GET /runs?per_set=true = {len(after_calls)}")
    for label, chain in (("limit=100", before_calls), ("per_set", after_calls)):
        print(label, [" ".join(sql.split())[:70] for sql in chain])  # the statement chain, in call order
    assert len(after_calls) <= len(before_calls) + 4


def test_wi_ux2_23_5_per_set_takes_no_other_filter(rig):  # noqa: F811
    assert rig.get(f"/runs?per_set=true&question_set_ref={REF_A}", headers=MEMBER).status_code == 422
    assert rig.get("/runs?per_set=true&scope_id=finance", headers=MEMBER).status_code == 422


def test_wi_ux2_23_5_the_list_without_per_set_is_unchanged(rig):  # noqa: F811
    _seed(rig)
    rows = rig.get("/runs?limit=2", headers=MEMBER).json()
    assert len(rows) == 2
    assert rows[0]["started_at"] >= rows[1]["started_at"]


# --- AC-WI-UX2-23.6: GET /config's probes ---------------------------------------------------------------------------

WAREHOUSE = "app_sp.sql_warehouse.can_use"
APP = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"


def _probe_settings() -> EvalSettings:
    return EvalSettings(enabled=True, group="", catalog="c", schema="s", job_id=None, warehouse_id="w")


def _spec(grant_id: str, probe):
    return grants.GrantSpec(
        id=grant_id, identity="app_sp", privilege="X", required=True, needed_for=("x",),
        object=lambda settings: grant_id, grant_sql=lambda settings, app_id: "GRANT", probe=probe,
        securable=("catalog", ""), table="App service principal")


@pytest.fixture
def probes(monkeypatch):
    monkeypatch.setattr(grants, "get_service_principal_client", lambda: SimpleNamespace(config=SimpleNamespace(client_id=APP)))
    monkeypatch.setattr(grants, "PROBE_TIMEOUT_S", 0.5)

    def use(*specs):
        monkeypatch.setattr(grants, "GRANTS", tuple(specs))
        return grants.probe_with_install_state(_probe_settings())
    return use


def test_wi_ux2_23_6_a_probe_past_its_bound_is_unknown_with_a_reason_never_ok(probes):
    def slow(ctx):
        time.sleep(1.5)
        return grants.OK

    started = time.monotonic()
    checklist, _ = probes(_spec("app_sp.slow", slow), _spec("app_sp.quick", lambda ctx: grants.OK))
    assert time.monotonic() - started < 1.2  # the answer doesn't wait for the slow probe's 1.5 s
    by_id = {g.id: g for g in checklist}
    assert by_id["app_sp.slow"].status == grants.UNKNOWN
    assert by_id["app_sp.slow"].reason == grants.PROBE_TIMED_OUT
    assert by_id["app_sp.quick"].status == grants.OK
    assert by_id["app_sp.quick"].reason is None
    assert grants.missing_required(checklist) == []  # unknown never blocks Start


def test_wi_ux2_23_6_probes_run_at_once_and_the_checklist_keeps_the_rows_order(probes, monkeypatch):
    def napping(ctx):
        time.sleep(0.3)
        return grants.OK

    monkeypatch.setattr(grants, "PROBE_TIMEOUT_S", 5.0)  # the bound is not what this test measures
    specs = [_spec(f"app_sp.row_{n}", napping) for n in range(4)]
    started = time.monotonic()
    checklist, _ = probes(*specs)
    assert time.monotonic() - started < 1.0  # four 0.3 s probes: 1.2 s one after another
    assert [g.id for g in checklist] == [f"app_sp.row_{n}" for n in range(4)]
    assert all(g.status == grants.OK for g in checklist)


def test_wi_ux2_23_6_the_table_probes_read_the_warehouse_row_after_it_answers(probes):
    seen: list[str | None] = []

    def warehouse(ctx):
        time.sleep(0.2)
        return grants.OK

    def table(ctx):
        seen.append(ctx.results.get(WAREHOUSE))
        return grants.OK if ctx.results.get(WAREHOUSE) == grants.OK else grants.UNKNOWN

    checklist, _ = probes(_spec("app_sp.table", table), _spec(WAREHOUSE, warehouse))
    assert seen == [grants.OK]
    assert {g.id: g.status for g in checklist} == {"app_sp.table": grants.OK, WAREHOUSE: grants.OK}
    assert [g.id for g in checklist] == ["app_sp.table", WAREHOUSE]  # the rows' order, not the probes' order


def test_wi_ux2_23_6_a_timed_out_warehouse_row_leaves_the_table_probes_unknown(probes):
    def stuck(ctx):
        time.sleep(1.5)
        return grants.OK

    def table(ctx):
        return grants.OK if ctx.results.get(WAREHOUSE) == grants.OK else grants.UNKNOWN

    checklist, _ = probes(_spec(WAREHOUSE, stuck), _spec("app_sp.table", table))
    by_id = {g.id: g for g in checklist}
    assert by_id[WAREHOUSE].reason == grants.PROBE_TIMED_OUT
    assert by_id["app_sp.table"].status == grants.UNKNOWN


# --- W69 (api 1.189, pending P1-7): a row's probe is bounded by its own bound ------------------------------------------


def test_w69_a_row_with_its_own_bound_is_waited_for_to_it_not_cut_at_the_checklists(probes):
    """The trace store row read probe_timed_out on dev and the sandbox: its probe (write, flush, read back through the
    SQL warehouse) took 6 to 17 s, and the checklist cut it at 10 s, under its own 20 s (api 1.134)."""
    def slower_than_the_checklist(ctx):
        time.sleep(1.0)  # past PROBE_TIMEOUT_S (0.5 here), inside the row's own bound
        return grants.OK

    own = dataclasses.replace(_spec("app_sp.own_bound", slower_than_the_checklist), bound=lambda: 2.0)
    checklist, _ = probes(own, _spec("app_sp.quick", lambda ctx: grants.OK))
    by_id = {g.id: g for g in checklist}
    assert (by_id["app_sp.own_bound"].status, by_id["app_sp.own_bound"].reason) == (grants.OK, None)


def test_w69_a_row_that_starts_first_runs_beside_the_warehouse_probe(probes):
    """It reads no other row's status, so its bound runs from the start: a fresh check answers within its own bound."""
    at: dict[str, float] = {}

    def warehouse(ctx):
        time.sleep(0.4)
        at["warehouse_end"] = time.monotonic()
        return grants.OK

    def table(ctx):
        at["table_start"] = time.monotonic()
        return grants.OK if ctx.results.get(WAREHOUSE) == grants.OK else grants.UNKNOWN

    def early(ctx):
        at["early_start"] = time.monotonic()
        time.sleep(0.8)
        return grants.OK

    first = dataclasses.replace(_spec("app_sp.early", early), bound=lambda: 2.0, starts_first=True)
    checklist, _ = probes(_spec(WAREHOUSE, warehouse), _spec("app_sp.table", table), first)
    assert {g.id: g.status for g in checklist} == {WAREHOUSE: grants.OK, "app_sp.table": grants.OK,
                                                   "app_sp.early": grants.OK}
    # W80 (timing under a loaded machine): the claim itself, by order, not by a wall-clock total: the early row's probe
    # started before the warehouse row's answered, and the table row's after it (it reads the warehouse's status).
    assert at["early_start"] < at["warehouse_end"] <= at["table_start"], at


def test_w69_the_trace_store_row_is_bounded_by_its_probes_own_bound_and_starts_first():
    from backend.services import genie_one_eval_live_ask as live_ask

    [spec] = [s for s in grants.GRANTS if s.id == "app_sp.trace_store.write"]
    assert spec.bound is not None and spec.bound() == live_ask.TRACE_STORE_PROBE_SECONDS == 20.0
    assert spec.starts_first
    assert grants.bound_of(spec) == 20.0
    assert grants.bound_of(_spec("app_sp.other", lambda ctx: grants.OK)) == grants.PROBE_TIMEOUT_S
