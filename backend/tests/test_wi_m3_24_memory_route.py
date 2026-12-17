"""GET /runs/{run_id}/memory reads the run's memory_results rows as the memory report, reported and
never scored: isolation, recall and carry-over per persona, with the questions that broke isolation and why
recall wasn't evaluable read from the row. Synthetic data only."""

from __future__ import annotations

from backend.tests._g1e_fakes import ADMIN, g1e  # noqa: F401 - g1e is a fixture

RUN = "00000000-0000-4000-8000-0000000000e1"
UNKNOWN = "00000000-0000-4000-8000-0000000000e9"


def _seed(rig, status="succeeded", rows=True):
    w = rig.warehouse
    w.create_runs_table()
    w.create_contract_tables("memory_results")
    w.insert("runs", run_id=RUN, question_set_ref="ref", question_set_version="e3b0" * 16, status=status,
             phase="publish", triggered_by="admin@example.com", eval_identity="app", repeats=1,
             started_at="2026-12-05T09:00:00+00:00")
    if rows:
        w.insert("memory_results", run_id=RUN, persona="analyst", scenario_id="-", isolation_ok=False,
                 cross_role_citations=1, isolation_question_ids_json='["q2"]', carry_over_changed=2,
                 carry_over_cited_earlier=1, cleared=False)
        w.insert("memory_results", run_id=RUN, persona="analyst", scenario_id="q-memory-1", isolation_ok=False,
                 cross_role_citations=1, isolation_question_ids_json='["q2"]', recall_rate=None,
                 recall_reason="probe_errored", cleared=False)
        w.insert("memory_results", run_id=RUN, persona="base", scenario_id="-", isolation_ok=True,
                 cross_role_citations=0, cleared=True)  # a row from before the two columns: [] and null


def test_wi_m3_24_the_report_reads_each_row_reported_and_never_scored(g1e):
    _seed(g1e)
    response = g1e.client.get(f"/api/genie-one-eval/runs/{RUN}/memory", headers=ADMIN)
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["run_id"], body["ready"], body["scored"]) == (RUN, True, False)
    by_key = {(r["persona"], r["scenario_id"]): r for r in body["results"]}
    assert by_key[("analyst", "-")]["isolation_question_ids"] == ["q2"]
    assert (by_key[("analyst", "-")]["carry_over_changed"], by_key[("analyst", "-")]["carry_over_cited_earlier"]) == (2, 1)
    assert (by_key[("analyst", "q-memory-1")]["recall_rate"], by_key[("analyst", "q-memory-1")]["recall_reason"]) == (
        None, "probe_errored")
    assert (by_key[("base", "-")]["isolation_question_ids"], by_key[("base", "-")]["recall_reason"]) == ([], None)


def test_wi_m3_24_a_run_still_going_is_not_ready_and_has_no_results(g1e):
    _seed(g1e, status="running", rows=False)
    body = g1e.client.get(f"/api/genie-one-eval/runs/{RUN}/memory", headers=ADMIN).json()
    assert (body["ready"], body["results"]) == (False, [])


def test_wi_m3_24_a_finished_run_with_no_memory_rows_is_ready_and_empty(g1e):
    _seed(g1e, rows=False)
    body = g1e.client.get(f"/api/genie-one-eval/runs/{RUN}/memory", headers=ADMIN).json()
    assert (body["ready"], body["results"]) == (True, [])


def test_wi_m3_24_an_unknown_run_is_404(g1e):
    _seed(g1e)
    assert g1e.client.get(f"/api/genie-one-eval/runs/{UNKNOWN}/memory", headers=ADMIN).status_code == 404
