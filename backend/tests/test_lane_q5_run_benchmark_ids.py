"""A run names its benchmark and the version's dataset, and the drafts list names each draft's benchmark and
base version, so the question workspace parses no dataset name and reads no draft one by one. Behaviour only.
Synthetic data only."""

from __future__ import annotations

import asyncio

import pytest

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_results as results
from backend.tests._g1e_fakes import MEMBER, contract, validate_against
from backend.tests.test_genie_one_eval_drafts import _create, evaluators, g1e  # noqa: F401 - the draft tests' rig
from backend.tests.test_wi_m2_13_genie_one_eval_m2_routes import RUN_A, _ok, m2  # noqa: F401 - fixtures
from backend.tests.test_wi_r_p6_drafts_list import ListingStore

AUTHORED = "main.demo.benchmark_finance_checks__b2"


# --- the run's benchmark -------------------------------------------------------------------------------------------


def test_an_authored_runs_benchmark_and_dataset_are_named_from_the_dataset_it_pinned():
    assert results.run_benchmark({"question_set_ref": AUTHORED, "dataset_ref": AUTHORED}) == ("finance_checks", AUTHORED)


def test_the_question_set_ref_names_them_when_prepare_has_not_recorded_the_dataset_yet():
    assert results.run_benchmark({"question_set_ref": AUTHORED, "dataset_ref": None}) == ("finance_checks", AUTHORED)


def test_a_generated_runs_benchmark_is_its_scope_key():
    ref = "main.demo.benchmark_scope_sales__b3"
    assert results.run_benchmark({"question_set_ref": ref, "dataset_ref": ref, "scope_id": "scope-sales"}) == ("scope_sales", ref)


def test_a_question_set_run_names_no_benchmark():
    row = {"question_set_ref": "/Volumes/main/demo/question_sets/finance.yaml", "dataset_ref": "main.demo.questions_finance__v1"}
    assert results.run_benchmark(row) is None


def test_the_runs_route_carries_both_fields_and_matches_the_contract(m2):  # noqa: F811
    body = _ok(m2, f"/runs/{RUN_A}", "RunDetail")
    assert body["run"]["benchmark_id"] is None and body["run"]["dataset_ref"] is None  # the seeded run is curated


# --- the drafts list ---------------------------------------------------------------------------------------------------


class TargetListingStore(ListingStore):
    """The store's list_for as 1.104 has it: each summary also carries the draft's benchmark and base version."""

    async def list_for(self, owner: str, limit: int) -> list[dict]:
        rows = await super().list_for(owner, limit)
        for row in rows:
            stored = self.rows[row["draft_id"]]
            row.update(benchmark_id=stored.get("benchmark_id"), base_version=stored.get("base_version"))
        return rows


@pytest.fixture
def target_listing(monkeypatch) -> TargetListingStore:
    fake = TargetListingStore()
    monkeypatch.setattr(drafts, "_lakebase_store", lambda: fake)
    return fake


def test_a_draft_summary_names_its_benchmark_and_base_version(evaluators, target_listing):  # noqa: F811
    draft = _create(evaluators, headers=MEMBER, name="finance checks")
    target_listing.rows[draft["draft_id"]].update(benchmark_id="finance_checks", base_version=3)
    response = evaluators.get("/question-sets/drafts", headers=MEMBER)
    assert response.status_code == 200, response.text
    [summary] = response.json()
    assert (summary["benchmark_id"], summary["base_version"]) == ("finance_checks", 3)
    validate_against(contract("api/openapi.yaml"), "DraftSummary", summary)


def test_a_draft_with_no_target_yet_lists_them_as_null(evaluators, target_listing):  # noqa: F811
    _create(evaluators, headers=MEMBER, name="a new one")
    [summary] = evaluators.get("/question-sets/drafts", headers=MEMBER).json()
    assert summary["benchmark_id"] is None


class _Conn:
    """A Lakebase connection that answers a SELECT with the columns it names, so the read shows what it selects."""

    def __init__(self, row: dict):
        self.row = row

    async def fetch(self, sql: str, *args):
        listed = sql.split("SELECT", 1)[1].split(" FROM ", 1)[0]
        names = [part.strip().split(" AS ")[-1].strip() for part in listed.split(",")]
        return [{name: self.row.get(name) for name in names}]


class _Pool:
    def __init__(self, row: dict):
        self.conn = _Conn(row)

    def acquire(self):
        conn = self.conn

        class _Ctx:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        return _Ctx()


def test_the_lakebase_list_reads_each_drafts_benchmark_and_base_version():
    store = drafts.LakebaseDraftStore(_Pool({"draft_id": "d", "name": "n", "revision": 1, "question_count": 0,
                                             "updated_at": None, "benchmark_id": "finance_checks", "base_version": 3}))
    [row] = asyncio.run(store.list_for("me", 20))
    assert (row["benchmark_id"], row["base_version"]) == ("finance_checks", 3)
