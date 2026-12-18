"""GET /benchmarks/<key>/versions/<n>/items took 9-10 s on
every call, for an authored benchmark with one item and a generated one with eight alike: the chain, not the items.

What the route waited on, one after another (PF2's harness: each statement, MLflow read and identity read held a fixed
time; a read's depth is one more than the deepest that ended before it started):

- ``benchmarks.read`` read the authored row first, and only then, for a key with no row, every scope's head, every
  scope's benchmark version and every scope's item counts (``_generated``, the whole Benchmarks list's read) to find
  the one benchmark;
- then the scope's owner row, then the version's records from MLflow, then the scope's corrections;
- then, when an item has a grader, the caller's user id (``live.principal_id``).

Before PF3 (197f928df): authored items 1 statement and 2 remote reads in a chain 3 deep (row, records, the caller's
id); generated items 6 statements and the records, 5 deep; an imported key 4 statements, 2 deep; generated
versions 7 statements, 5 deep. After: 1 in 1, 6 in 3, 4 in 2 (generated versions keep 7 in 5: scopes.list_benchmarks'
own three reads in turn are left, PF3's notes). These tests pin the depth, that the records and the caller's id never
wait on the benchmark's read, that the benchmark is read by its key (no statement reads every scope or every item),
and that each response is what it was (SNAPSHOTS, taken on 197f928df before the change).

Not in these fakes: the records read is MLflow's (mlflow_uc.benchmark_records: get_dataset, then to_df), which on
Databricks is itself several requests in turn; it is now read at once with the benchmark, not after it.
"""

from __future__ import annotations

import json
import threading
import time

import pytest

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_live_ask as live
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import ADMIN, CATALOG, MEMBER, SCHEMA, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import definition_input
from backend.tests.test_g1e_benchmarks import NOW, rig  # noqa: F401 - rig is a fixture
from genie_one_eval.datasets import mlflow_uc

OWNER = {"X-Forwarded-Groups": "users, genie-evaluators", "X-Forwarded-Email": "owner@example.com"}
OWNER_ADMIN = {**ADMIN, "X-Forwarded-Email": "owner@example.com"}
SCOPES = ("finance-revenue", "ops-costs", "sales-pipeline")
AUTHORED, GENERATED, IMPORTED = "finance_checks", "finance_revenue", "set_78af5a6e16fa"
HOLD_S = 0.1  # each statement's, MLflow read's and identity read's time on the fakes, for the depth

AUTHORED_ITEMS = f"/benchmarks/{AUTHORED}/versions/1/items"
GENERATED_ITEMS = f"/benchmarks/{GENERATED}/versions/1/items"
IMPORTED_ITEMS = f"/benchmarks/{IMPORTED}/versions/1/items"


def _name(key: str, n: int) -> str:
    return f"{CATALOG}.{SCHEMA}.benchmark_{key}__b{n}"


def _record(item_id: str, question: str, **tags) -> dict:
    return {"inputs": {"question": question, "question_id": item_id},
            "expectations": {"reference_sql": "SELECT 1"},
            "tags": {"item_kind": "keyed", "review": "auto_qualified", **tags}}


@pytest.fixture(autouse=True)
def _fresh_caches():
    read_cache.clear_all()
    yield
    read_cache.clear_all()


@pytest.fixture
def world(rig):  # noqa: F811
    """Three generated scopes of eight items each (finance-revenue's version 1 has a dataset, one item corrected), an
    authored benchmark with one graded item (graded by user 42, the caller), and no imported benchmark's items."""
    rig.warehouse.create_contract_tables("scopes", "benchmark_items", "generate_runs", "benchmarks")
    for scope_id in SCOPES:
        created = rig.post("/scopes", headers=OWNER_ADMIN,
                           json={"scope_id": scope_id, "definition": definition_input(name=scope_id)})
        assert created.status_code == 201, created.text
        for i in range(8):
            rig.warehouse.insert(
                "benchmark_items", item_id=f"g-{scope_id}-{i}", scope_id=scope_id, scope_version=1, benchmark_version=1,
                question="How many orders?", restatement="orders", item_kind="keyed", expect="answer",
                key_strength="governed", provenance="{}", pattern_id="orders:count", holdout=False,
                review="auto_qualified", qualification_json='{"state": "qualified"}', created_at=NOW.isoformat(),
                correction_json=json.dumps({"corrected_at": "2026-12-04T09:00:00Z", "corrected_by": "owner@example.com",
                                            "expected_answer": "Twelve orders.", "expected_facts": [],
                                            "expected_sources": None}) if (scope_id, i) == (SCOPES[0], 0)
                else None)
    rig.datasets.by_name[_name(GENERATED, 1)] = [_record(f"g-finance-revenue-{i}", f"Q{i}?") for i in range(8)]
    rig.warehouse.insert("benchmarks", benchmark_id=AUTHORED, name="Finance checks", owner="owner@example.com",
                         source="authored", latest_version=1, created_at=NOW.isoformat(), updated_at=NOW.isoformat(),
                         origin_counts_json=json.dumps({"chat": 1, "csv": 0, "generated": 0, "corrected": 0}))
    rig.datasets.by_name[_name(AUTHORED, 1)] = [_record(
        "q-1", "What was net revenue?", origin="chat", graded_by="42", verdict_trace_id="tr-syn-1",
        verdict_assessment_id="a-syn-1")]
    return rig


class _Chain:
    """Every read sent (its text and parameters), and the depth of the chain they form (PF2's measure)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.ended: list[tuple[float, int]] = []
        self.sent: list[tuple[str, dict]] = []
        self.levels: list[int] = []  # each read's depth, in the order sent
        self.depth = 0

    def hold(self, what: str, call, params: dict | None = None):
        start = time.monotonic()
        with self.lock:
            level = 1 + max((lv for end, lv in self.ended if end <= start), default=0)
            self.sent.append((what, dict(params or {})))
            self.levels.append(level)
        time.sleep(HOLD_S)
        try:
            return call()
        finally:
            with self.lock:
                self.ended.append((time.monotonic(), level))
                self.depth = max(self.depth, level)

    def statements(self) -> list[tuple[str, dict]]:
        return [(sql, p) for sql, p in self.sent if sql.lstrip()[:6].upper() == "SELECT"]


def _measured(world, monkeypatch, path, headers=MEMBER):
    read_cache.clear_all()  # every measure is a cold read
    chain = _Chain()
    real_execute, real_records, real_exists = store.execute, mlflow_uc.benchmark_records, mlflow_uc.benchmark_exists
    monkeypatch.setattr(store, "execute",
                        lambda settings, sql, params=None: chain.hold(sql, lambda: real_execute(settings, sql, params),
                                                                      params))
    monkeypatch.setattr(mlflow_uc, "benchmark_records",
                        lambda name, timings=None: chain.hold("mlflow records", lambda: real_records(name)))
    monkeypatch.setattr(mlflow_uc, "benchmark_exists", lambda name: chain.hold("mlflow exists", lambda: real_exists(name)))
    monkeypatch.setattr(live, "principal_id", lambda token: chain.hold("the caller's user id", lambda: "42"))
    try:
        response = world.get(path, headers=headers)
    finally:
        monkeypatch.setattr(store, "execute", real_execute)
    return response, chain


def _shown(chain) -> list[str]:
    return [" ".join(s.split())[:110] + (f" {p}" if p else "") for s, p in chain.sent]


# --- the chain ----------------------------------------------------------------------------------------------------------

# (path, headers, status, the deepest chain now). Before 197f928df: 3, 5, 2. A generated benchmark's is the row, then its
# scope's keyed heads and counts, then its owner check and corrections; its records and the caller's id go beside.
ITEMS = [(AUTHORED_ITEMS, MEMBER, 200, 1), (GENERATED_ITEMS, OWNER, 200, 3), (IMPORTED_ITEMS, MEMBER, 404, 2)]


@pytest.mark.parametrize("path,headers,status,depth", ITEMS, ids=["authored", "generated", "imported"])
def test_pf3_a_versions_items_read_their_sources_at_once(world, monkeypatch, path, headers, status, depth):
    """The benchmark (by key), the version's records and the caller's id need nothing of each other; a generated
    benchmark's owner check and corrections need only its scope."""
    response, chain = _measured(world, monkeypatch, path, headers)
    assert response.status_code == status, response.text
    assert chain.depth <= depth, (chain.depth, _shown(chain))


def test_pf3_the_records_and_the_callers_id_are_read_at_once_with_the_benchmark(world, monkeypatch):
    """Neither waits on the benchmark's read: each starts first in the chain (depth 1), for a generated benchmark too."""
    for path, headers in ((AUTHORED_ITEMS, MEMBER), (GENERATED_ITEMS, OWNER)):
        _, chain = _measured(world, monkeypatch, path, headers)
        firsts = {what for (what, _), level in zip(chain.sent, chain.levels) if level == 1}
        assert {"mlflow records", "the caller's user id"} <= firsts, (path, _shown(chain))


@pytest.mark.parametrize("path,headers", [(AUTHORED_ITEMS, MEMBER), (GENERATED_ITEMS, OWNER), (IMPORTED_ITEMS, MEMBER),
                                          (f"/benchmarks/{GENERATED}/versions", OWNER),
                                          (f"/benchmarks/{AUTHORED}/versions", MEMBER)],
                         ids=["authored items", "generated items", "imported items", "generated versions",
                              "authored versions"])
def test_pf3_one_benchmark_is_read_by_its_key_not_by_reading_every_scope(world, monkeypatch, path, headers):
    """No statement reads every scope's head, every scope's benchmark version or every scope's item counts: each one
    on the benchmarks, scopes or benchmark_items tables is keyed (it names the key or one scope)."""
    _, chain = _measured(world, monkeypatch, path, headers)
    tables = ("benchmarks", "scopes", "benchmark_items")
    unkeyed = [s for s, p in chain.statements()
               if any(f".{t} " in s or f".{t}\n" in s or s.rstrip().endswith(f".{t}") for t in tables)
               and not ({"key", "scope_id", "benchmark_id"} & set(p))]
    assert not unkeyed, _shown(chain)


def test_pf3_the_statements_sent(world, monkeypatch):
    """The statement counts, unchanged by PF3 (authored 1, generated 6, imported 4): the cost was the chain and the
    reads of every scope, not the number. An authored read sends its row and nothing of the scopes."""
    counts = {path: len(_measured(world, monkeypatch, path, headers)[1].statements()) for path, headers, _, _ in ITEMS}
    assert counts == {AUTHORED_ITEMS: 1, GENERATED_ITEMS: 6, IMPORTED_ITEMS: 4}, counts


# --- the responses are what they were ----------------------------------------------------------------------------------

SNAPSHOT_PATHS = [(AUTHORED_ITEMS, MEMBER), (GENERATED_ITEMS, OWNER), (IMPORTED_ITEMS, MEMBER),
                  (GENERATED_ITEMS, MEMBER), (f"/benchmarks/{GENERATED}/versions", OWNER),
                  (f"/benchmarks/{AUTHORED}/versions", MEMBER), ("/benchmarks/nothing_here/versions/1/items", MEMBER),
                  (f"/benchmarks/{AUTHORED}/versions/2/items", MEMBER)]


@pytest.mark.parametrize("index", range(len(SNAPSHOT_PATHS)))
def test_pf3_the_response_is_the_one_before_pf3(world, monkeypatch, index):
    path, headers = SNAPSHOT_PATHS[index]
    response, _ = _measured(world, monkeypatch, path, headers)
    assert [response.status_code, response.json()] == json.loads(SNAPSHOTS[index]), json.dumps(
        [response.status_code, response.json()], sort_keys=True, separators=(",", ":"))


SNAPSHOTS = [  # [status, body] per SNAPSHOT_PATHS entry, as 197f928df answered
    ('[200,[{"correction":null,"expected_answer":null,"expected_facts":[],"expected_sources":[],"expected_tools":[],'
     '"goal":null,"graded_by":"42","graded_by_you":true,"origin":"chat","question":"What was net revenue?","question'
     '_id":"q-1","saved_grade":{"graded_by_you":true,"verdict":"right"},"turns":null,"verdict_assessment_id":"a-syn-'
     '1","verdict_trace_id":"tr-syn-1"}]]'),
    ('[200,[{"correction":{"corrected_at":"2026-12-04T09:00:00Z","corrected_by":"owner@example.com","expected_answer'
     '":"Twelve orders.","expected_facts":[],"expected_sources":null},"expected_answer":null,"expected_facts":[],"ex'
     'pected_sources":[],"expected_tools":[],"goal":null,"graded_by":null,"graded_by_you":false,"origin":"generated"'
     ',"question":"Q0?","question_id":"g-finance-revenue-0","saved_grade":null,"turns":null,"verdict_assessment_id":'
     'null,"verdict_trace_id":null},{"correction":null,"expected_answer":null,"expected_facts":[],"expected_sources"'
     ':[],"expected_tools":[],"goal":null,"graded_by":null,"graded_by_you":false,"origin":"generated","question":"Q1'
     '?","question_id":"g-finance-revenue-1","saved_grade":null,"turns":null,"verdict_assessment_id":null,"verdict_t'
     'race_id":null},{"correction":null,"expected_answer":null,"expected_facts":[],"expected_sources":[],"expected_t'
     'ools":[],"goal":null,"graded_by":null,"graded_by_you":false,"origin":"generated","question":"Q2?","question_id'
     '":"g-finance-revenue-2","saved_grade":null,"turns":null,"verdict_assessment_id":null,"verdict_trace_id":null},'
     '{"correction":null,"expected_answer":null,"expected_facts":[],"expected_sources":[],"expected_tools":[],"goal"'
     ':null,"graded_by":null,"graded_by_you":false,"origin":"generated","question":"Q3?","question_id":"g-finance-re'
     'venue-3","saved_grade":null,"turns":null,"verdict_assessment_id":null,"verdict_trace_id":null},{"correction":n'
     'ull,"expected_answer":null,"expected_facts":[],"expected_sources":[],"expected_tools":[],"goal":null,"graded_b'
     'y":null,"graded_by_you":false,"origin":"generated","question":"Q4?","question_id":"g-finance-revenue-4","saved'
     '_grade":null,"turns":null,"verdict_assessment_id":null,"verdict_trace_id":null},{"correction":null,"expected_a'
     'nswer":null,"expected_facts":[],"expected_sources":[],"expected_tools":[],"goal":null,"graded_by":null,"graded'
     '_by_you":false,"origin":"generated","question":"Q5?","question_id":"g-finance-revenue-5","saved_grade":null,"t'
     'urns":null,"verdict_assessment_id":null,"verdict_trace_id":null},{"correction":null,"expected_answer":null,"ex'
     'pected_facts":[],"expected_sources":[],"expected_tools":[],"goal":null,"graded_by":null,"graded_by_you":false,'
     '"origin":"generated","question":"Q6?","question_id":"g-finance-revenue-6","saved_grade":null,"turns":null,"ver'
     'dict_assessment_id":null,"verdict_trace_id":null},{"correction":null,"expected_answer":null,"expected_facts":['
     '],"expected_sources":[],"expected_tools":[],"goal":null,"graded_by":null,"graded_by_you":false,"origin":"gener'
     'ated","question":"Q7?","question_id":"g-finance-revenue-7","saved_grade":null,"turns":null,"verdict_assessment'
     '_id":null,"verdict_trace_id":null}]]'),
    ('[404,{"detail":"Benchmark not found"}]'),
    ('[403,{"detail":"Only an owner of this benchmark\'s scope can read or correct its items"}]'),
    ('[200,[{"benchmark_id":"finance_revenue","created_at":"2026-12-04T09:00:00Z","dataset_ref":"main.genie_one_eval'
     '.benchmark_finance_revenue__b1","item_count":8,"version":1}]]'),
    ('[200,[{"benchmark_id":"finance_checks","created_at":null,"dataset_ref":"main.genie_one_eval.benchmark_finance_'
     'checks__b1","item_count":null,"version":1}]]'),
    ('[404,{"detail":"Benchmark not found"}]'),
    ('[404,{"detail":"Benchmark not found"}]'),
]
