""" at 5.2, restated by the human's L15.3: no per-persona job mode exists, so a start writes no persona_mode
into the run's config and sends none as a job parameter. Personas run one at a time inside the one run.
"""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import g1e  # noqa: F401 - the fixture
from backend.tests.test_wi_m1_13_genie_one_eval_router import START


def test_wi_m3_05_5_a_start_writes_no_persona_mode_into_the_runs_config(g1e):  # noqa: F811
    response = g1e.post("/runs", json=START)

    assert response.status_code == 200, response.text
    [row] = g1e.warehouse.rows("runs")
    assert "persona_mode" not in json.loads(row["config_json"])


def test_wi_m3_05_5_persona_mode_is_not_sent_as_a_job_parameter(g1e):  # noqa: F811
    g1e.post("/runs", json=START)

    [call] = g1e.ws.run_now_calls
    assert "persona_mode" not in call["job_parameters"]  # job_params 1.5 declares no such key
