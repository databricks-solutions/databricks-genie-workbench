""", api 1.27: a run's detail carries its baseline run's run_id, started_at and headline.

The run's screens read the baseline run's whole detail for these three, one read after the run's own,
which kept the summary over 's 2.5 s on dev. The detail gives them from what comparing
already reads, and they must be the values GET /runs/{baseline} gives, or the change shown is wrong.
"""

from __future__ import annotations

from backend.tests._g1e_fakes import RUN_A, RUN_B, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_m2_fixtures import seed_run_a, seed_run_b


def _detail(rig, run_id: str) -> dict:
    response = rig.get(f"/runs/{run_id}")
    assert response.status_code == 200, response.text
    return response.json()


def _holds(detail: dict) -> None:
    """Non-null exactly when run.baseline names another run, and then that run."""
    baseline = detail["run"]["baseline"]
    names_another = baseline is not None and baseline["run_id"] != detail["run"]["run_id"]
    assert (detail["baseline_run"] is not None) == names_another
    if names_another:
        assert detail["baseline_run"]["run_id"] == baseline["run_id"]


def test_wi_ux2_10_the_detail_gives_its_baseline_runs_own_values(g1e):
    g1e.warehouse.create_contract_tables()
    seed_run_a(g1e.warehouse)
    seed_run_b(g1e.warehouse)

    detail = _detail(g1e, RUN_A)
    baseline = _detail(g1e, RUN_B)["run"]

    _holds(detail)
    assert detail["run"]["baseline"]["run_id"] == RUN_B
    assert detail["baseline_run"] == {
        "run_id": RUN_B, "started_at": baseline["started_at"], "headline": baseline["headline"]}
    assert baseline["headline"] is not None


def test_wi_ux2_10_the_baseline_itself_gives_none(g1e):
    g1e.warehouse.create_contract_tables()
    seed_run_a(g1e.warehouse)
    seed_run_b(g1e.warehouse)

    detail = _detail(g1e, RUN_B)

    _holds(detail)
    assert detail["run"]["baseline"]["run_id"] == RUN_B
    assert detail["baseline_run"] is None


def test_wi_ux2_10_a_run_alone_gives_none(g1e):
    g1e.warehouse.create_contract_tables()
    seed_run_a(g1e.warehouse)

    detail = _detail(g1e, RUN_A)

    _holds(detail)
    assert detail["baseline_run"] is None


def test_wi_ux2_10_a_baseline_whose_row_is_gone_gives_none(g1e):
    g1e.warehouse.create_contract_tables()
    seed_run_a(g1e.warehouse)
    seed_run_b(g1e.warehouse)
    assert g1e.post(f"/runs/{RUN_B}/baseline").status_code == 200  # named by a baselines row
    wh = g1e.warehouse
    with wh.lock:
        wh.db.execute("DELETE FROM runs WHERE run_id = ?", (RUN_B,))
        wh.db.commit()

    detail = _detail(g1e, RUN_A)

    _holds(detail)
    assert detail["baseline_run"] is None
