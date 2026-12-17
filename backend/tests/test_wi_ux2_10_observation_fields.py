"""The run detail reads four fields of each observation, not the whole document.

An observation carries the ask's response, its query results and their sample rows; the run detail
shows only each repeat's status, error code, deep link and citations. Reading the documents whole kept
GET /runs/{run_id} over 's bar on dev. The repeats must come out as they do from the
whole document, for every shape a stored document can take.
"""

from __future__ import annotations

import json
import re

import pytest

from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_m2_fixtures import seed_run_a

TABLE = {"kind": "table", "ref": "main.finance.orders", "label": "orders", "url": "https://x/t"}

SHAPES = [
    ("completed", {"status": "completed", "deep_link": "https://x/c/1", "citations": [TABLE],
                   "response": {"text": "x" * 5000}, "query_results": [{"rows": [[1, 2]] * 50}]}),
    ("", {"status": "completed", "deep_link": "https://x/c/2"}),
    ("", {"status": "weird"}),
    ("error", {"error": {"code": "TIMEOUT", "message": "late"}}),
    ("error", {"error": {"message": "no code"}}),
    ("error", {"error": "boom"}),
    ("failed", {"error": {"code": None}}),
    ("completed", {"citations": "not a list"}),
    ("completed", {"citations": [1, "x", {"kind": "nonsense"}, TABLE, {"kind": "table"}]}),
    ("completed", {"citations": [], "deep_link": None}),
    ("completed", "not json"),
    ("incomplete", ""),
    ("", ""),
    ("completed", "[1, 2]"),
    ("completed", {"status": "completed", "nested": {"deep_link": "https://wrong"}}),
]


@pytest.fixture
def run(g1e):
    wh = g1e.warehouse
    wh.create_contract_tables()
    seed_run_a(wh)
    for n, (status, doc) in enumerate(SHAPES, start=3):
        wh.insert("observations", run_id=RUN_A, question_id="q3", repeat=n, status=status, latency_ms=1,
                  observation=doc if isinstance(doc, str) else json.dumps(doc),
                  created_at=f"2026-10-30T11:{n:02d}:00+00:00")
    return g1e


def test_wi_ux2_10_repeats_read_the_same_from_four_fields(run):
    whole = [r for r in run.warehouse.rows("observations") if r["run_id"] == RUN_A]
    expected = sorted((results._repeat(r).model_dump() for r in whole), key=lambda r: r["repeat"])

    response = run.get(f"/runs/{RUN_A}")

    assert response.status_code == 200, response.text
    got = sorted((r for q in response.json()["questions"] for r in q["repeats"]), key=lambda r: r["repeat"])
    assert got == expected
    assert len(got) == len(SHAPES) + 2


def test_wi_ux2_10_the_detail_never_selects_the_whole_document(run):
    run.warehouse.statements.clear()

    assert run.get(f"/runs/{RUN_A}").status_code == 200

    reads = [s for s in run.warehouse.statements if "observations" in s]
    assert reads, "the detail reads observations"
    for sql in reads:
        assert re.search(r"(SELECT|,)\s*(\w+\.)?observation\s*(,|FROM\b|AS\b)", sql) is None, sql


def test_wi_ux2_10_store_observations_gives_status_and_a_reduced_document(run):
    rows = store.observations(load_settings(), RUN_A)

    assert {"question_id", "repeat", "status", "observation"} <= set(rows[0])
    first = next(r for r in rows if r["repeat"] == 3)
    assert set(first["observation"]) <= {"status", "error", "deep_link", "citations", "target"}  # Target too
    assert "response" not in first["observation"]
