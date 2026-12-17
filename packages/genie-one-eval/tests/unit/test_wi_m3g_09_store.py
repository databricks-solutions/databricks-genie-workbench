"""The benchmark store writes a version to benchmark_items and its MLflow dataset, with the
seeded held-out slice and rotation (lanes/store/requirements.md, R-01 to R-03). Items are benchmark.yaml fakes.

Fail closed and idempotent: inputs are validated before any read, both targets are checked before either is
written, a re-run writes nothing, and nothing is ever deleted, updated or merged into an existing dataset."""

import copy
import hashlib
import itertools
import json
import re
from pathlib import Path

import mlflow.genai
import pytest
from .contract_yaml import load_yaml
from databricks.sdk.errors import NotFound, PermissionDenied, ResourceDoesNotExist
from mlflow.exceptions import MlflowException
from mlflow.protos.databricks_pb2 import RESOURCE_DOES_NOT_EXIST

from genie_one_eval.contracts.benchmark import BenchmarkItem
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.generate import store as gs
from genie_one_eval.store import Store
from genie_one_eval.store.ddl import BENCHMARK_ITEMS
from genie_one_eval.store.fake import FakeSqlEngine
from genie_one_eval.store.guard import OutsideSchemaError, SchemaGuard
from genie_one_eval.store.sql import SqlError, SqlResult

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"
CAT, SCH, SCOPE, EXP = "main", "genie_one_eval", "finance-revenue", "exp-1"
SEED = 20261104
EXAMPLE = load_yaml(CONTRACTS / "package" / "benchmark.yaml")["examples"]["BenchmarkItem"]


def _item(n, state="qualified", **over):
    item = copy.deepcopy(EXAMPLE)
    item.update(item_id=f"g-{n:016x}", scope_id=SCOPE, scope_version=3, benchmark_version=1,
                question=f"How did net revenue by region compare, case {n}?", pattern_id=f"revenue.m{n}:comparison")
    if state != "qualified":
        q = item["qualification"]
        q["state"], q["reasons"] = state, ["round_trip:key_not_reproduced"]
        q["checks"] = [{**c, "outcome": "fail", "reason": "key_not_reproduced"} if c["check"] == "round_trip" else c
                       for c in q["checks"]]
    if state == "ambiguity_test":  # the gate's conversion (benchmark.yaml §4)
        item.update(item_kind="ambiguous", expect="clarify", key_strength="draft")
    for key, value in over.items():
        item[key] = value
    return item


def _agent_item(n, **over):
    item = _item(n, key_strength="routing", **over)
    item["golden_route"].update(kind="agent", run_as="eval_sp", asset_refs=[{"kind": "genie_agent", "ref": "a" * 32}],
                                accepted_sources=[{"kind": "genie_agent", "ref": "a" * 32},
                                                  {"kind": "dashboard", "ref": "d1"}],
                                agent={"agent_id": "a" * 32, "conversation_id": "c", "message_id": "m",
                                       "question_source": "model_written", "question_fallback": "no_agent_questions"})
    return item


class FakeDataset:
    def __init__(self, name, owner):
        self.name, self.owner, self.rows = name, owner, []

    def merge_records(self, records):
        self.owner.call("merge_records")
        self.rows += [copy.deepcopy(r) for r in records]
        return self

    def to_df(self):
        self.owner.call("to_df")
        return [dict(r) for r in self.rows]


class FakeMlflow:
    def __init__(self, fail=()):
        self.datasets, self.calls, self.fail = {}, [], set(fail)

    def call(self, name):
        self.calls.append(name)
        if name in self.fail:
            raise RuntimeError(f"{name} failed: 503 from https://workspace.example.com/api/2.0/mlflow SECRET-TEXT")

    def get_dataset(self, name=None, dataset_id=None):
        self.call("get_dataset")
        if name not in self.datasets:
            raise NotFound(f"dataset {name} not found")  # as on Databricks: the SDK's, reading the table
        return self.datasets[name]

    def create_dataset(self, name=None, experiment_id=None, tags=None):
        self.call("create_dataset")
        if name in self.datasets:
            raise RuntimeError(f"dataset {name} already exists")
        self.datasets[name] = FakeDataset(name, self)
        return self.datasets[name]


@pytest.fixture
def mlf(monkeypatch):
    f = FakeMlflow()
    monkeypatch.setattr(mlflow.genai, "get_dataset", f.get_dataset)
    monkeypatch.setattr(mlflow.genai, "create_dataset", f.create_dataset)
    return f


@pytest.fixture
def engine():
    e = FakeSqlEngine()
    Store(e, CAT, SCH).ensure_tables()
    e.statements.clear()
    return e


def _store(engine, mlf=None, **kw):
    args = dict(catalog=CAT, schema=SCH, experiment_id=EXP, scope_id=SCOPE, scope_version=3, version=1, fresh=[],
                retire={}, rejected=frozenset(), target=10, seed=SEED)
    args.update(kw)
    return gs.store_version(Store(engine, CAT, SCH), **args)


def _rows(engine):
    return engine.table("benchmark_items").rows


def _sql(engine):
    return [s for s, _ in engine.statements]


def _refused(fn, *args, **kw) -> gs.StoreError:
    with pytest.raises(Exception) as err:
        fn(*args, **kw)
    assert isinstance(err.value, gs.StoreError), f"{type(err.value).__name__}, not StoreError"
    return err.value


# --- AC-01 ----------------------------------------------------------------------------------------
def test_wi_m3g_09_a_version_is_written_to_the_table_and_the_dataset(engine, mlf):
    fresh = [_item(1), _item(2), _item(3, state="ambiguity_test"), _item(4, state="excluded")]
    out = _store(engine, mlf, fresh=fresh)
    assert (out.version, out.wrote_rows, out.wrote_dataset) == (1, True, True)
    assert out.dataset_name == "main.genie_one_eval.benchmark_finance_revenue__b1"
    rows = sorted(_rows(engine), key=lambda r: r["item_id"])
    assert [r["item_id"] for r in rows] == [f"g-{n:016x}" for n in (1, 2, 3, 4)]  # excluded items stored too
    for r in rows:
        assert set(r) == {c.name for c in BENCHMARK_ITEMS.columns}
        assert str(r["benchmark_version"]) == "1"
        assert r["key_strength"] == ("draft" if r["item_id"] == f"g-{3:016x}" else "governed")  # 3: ambiguity test
        assert json.loads(r["provenance"]) == EXAMPLE["provenance"]
        assert r["pattern_id"].startswith("revenue.m")
        assert json.loads(r["qualification_json"])["schema_version"] == 1
        assert json.loads(r["golden_route_json"])["kind"] == "metric_view"
    records = mlf.datasets[out.dataset_name].rows
    assert sorted(r["inputs"]["question_id"] for r in records) == [f"g-{n:016x}" for n in (1, 2, 3)]  # runnable only
    assert {r["tags"]["pattern_id"] for r in records} == {f"revenue.m{n}:comparison" for n in (1, 2, 3)}
    assert mlf.calls.count("create_dataset") == 1 and mlf.calls.count("merge_records") == 1  # one write
    assert all(item.benchmark_version == 1 for item in out.items)


def test_wi_m3g_09_dataset_records_are_the_contract_record():
    conv = load_yaml(CONTRACTS / "package" / "mlflow_conventions.yaml")["datasets"]["benchmark"]
    item = BenchmarkItem.model_validate(_item(1))
    rec = gs.dataset_record(item)
    assert set(rec) == {"inputs", "expectations", "tags"}
    assert list(rec["inputs"]) == conv["record"]["inputs"]
    assert list(rec["expectations"]) == conv["record"]["expectations"]
    assert list(rec["tags"]) == conv["record"]["tags"]
    assert rec["inputs"] == {"question": item.question, "question_id": item.item_id}
    assert rec["expectations"]["reference_sql"] == item.golden_route.sql
    assert rec["expectations"]["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.demo.mv_revenue"}]
    assert rec["expectations"]["expected_route"] == {"kind": "table_or_metric_view", "ref": "main.demo.mv_revenue"}
    assert rec["tags"] == {"item_kind": "keyed", "pattern_id": item.pattern_id, "holdout": False,
                           "review": "auto_qualified", "provenance_origin": "generated"}
    # an agent route maps to the agent; an out-of-scope item has no route
    rec = gs.dataset_record(BenchmarkItem.model_validate(_agent_item(2)))
    assert rec["expectations"]["expected_route"] == {"kind": "agent", "ref": "a" * 32}
    assert rec["expectations"]["expected_sources"] == [{"kind": "agent", "ref": "a" * 32}]  # a dashboard has no kind
    oos = _item(3, golden_route=None, item_kind="out_of_scope", expect="no_data", key_strength="draft")
    rec = gs.dataset_record(BenchmarkItem.model_validate(oos))
    assert (rec["expectations"]["reference_sql"], rec["expectations"]["expected_sources"],
            rec["expectations"]["expected_route"], rec["expectations"]["golden_route"]) == (None, [], None, None)


# --- AC-02 ----------------------------------------------------------------------------------------
def test_wi_m3g_09_holdout_is_the_seeded_hash_rule():
    ids = [f"g-{n:016x}" for n in range(4000)]
    for item_id in ids[:50]:
        want = int(hashlib.sha256(f"{SEED}:{item_id}".encode()).hexdigest()[:8], 16) / 2**32 < 0.2
        assert gs.held_out(item_id, SEED, 0.2) is want
    share = sum(gs.held_out(i, SEED, 0.2) for i in ids) / len(ids)
    assert 0.18 <= share <= 0.22  # 20% by default
    assert gs.HOLDOUT_SHARE == 0.2
    assert 0.47 <= sum(gs.held_out(i, SEED, 0.5) for i in ids) / len(ids) <= 0.53  # configurable
    assert not any(gs.held_out(i, SEED, 0.0) for i in ids) and all(gs.held_out(i, SEED, 1.0) for i in ids)
    assert [gs.held_out(i, SEED, 0.2) for i in ids] == [gs.held_out(i, SEED, 0.2) for i in ids]  # the same seed, the same


def test_wi_m3g_09_the_first_version_picks_its_slice_by_the_seed(engine, mlf):
    """benchmark 1.34 §7 replaces "same seed, same items": the first version picks by the hash rule; a later version
    rotates it (test_wi_m3g_29_benchmark_coverage.py)."""
    fresh = [_item(n) for n in range(1, 41)]
    v1 = _store(engine, mlf, fresh=fresh, target=40)
    held = {i.item_id: i.holdout for i in v1.items}
    assert held == {i.item_id: gs.held_out(i.item_id, SEED, 0.2) for i in v1.items} and any(held.values())
    assert all(r["tags"]["holdout"] is held[r["inputs"]["question_id"]]
               for r in mlf.datasets[v1.dataset_name].rows)  # held-out items are in the dataset, flagged


# --- AC-03 ----------------------------------------------------------------------------------------
def test_wi_m3g_09_retired_items_keep_their_reason_and_fresh_ones_fill_to_target(engine, mlf):
    _store(engine, mlf, fresh=[_item(n) for n in range(1, 6)], target=5)
    retire = {f"g-{1:016x}": "key_wrong", f"g-{2:016x}": "stale"}
    fresh = [_item(n) for n in (11, 12, 13)] + [_item(14, state="excluded")]
    out = _store(engine, mlf, version=2, retire=retire, fresh=fresh, target=5)
    by_id = {i.item_id: i for i in out.items}
    assert {k: by_id[k].retired_reason for k in retire} == retire  # retired items keep their reason
    live = [i for i in out.items if i.retired_reason is None and i.qualification.state != "excluded"]
    assert len(live) == 5  # fresh items replaced them up to the target
    assert {i.item_id for i in live} >= {f"g-{n:016x}" for n in (11, 12)}
    # the qualified one beyond the target is stored retired over_target, never dropped (benchmark 1.3 §7)
    surplus = by_id.get(f"g-{13:016x}")
    assert surplus is not None and surplus.retired_reason == "over_target" and out.over_target == 1
    assert by_id[f"g-{14:016x}"].qualification.state == "excluded"
    assert out.retired_count == 3 and out.holdout_count == sum(i.holdout for i in live)
    rows = {r["item_id"]: r for r in _rows(engine) if str(r["benchmark_version"]) == "2"}
    assert rows[f"g-{13:016x}"]["retired_reason"] == "over_target"
    records = mlf.datasets[out.dataset_name].rows
    assert sorted(r["inputs"]["question_id"] for r in records) == sorted(i.item_id for i in live)
    # a version 3 doesn't carry what version 2 retired, excluded or stored over_target
    v3 = _store(engine, mlf, version=3, target=5)
    assert {i.item_id for i in v3.items} == {i.item_id for i in live}


def test_wi_m3g_09_holdout_count_is_the_held_out_items_a_run_can_ask(engine, mlf):
    """benchmark 1.15: only the dataset's held-out records count, never an excluded, retired or over_target item."""
    _store(engine, mlf, fresh=[_item(n) for n in range(1, 4)], target=3, share=1.0)
    fresh = [_item(11), _item(12, state="ambiguity_test"), _item(13), _item(14, state="excluded")]
    out = _store(engine, mlf, version=2, retire={f"g-{1:016x}": "stale"}, fresh=fresh, target=4, share=1.0)
    assert not any(i.holdout for i in out.items if i.retired_reason is not None or i.qualification.state == "excluded")
    records = mlf.datasets[out.dataset_name].rows
    assert out.holdout_count == sum(r["tags"]["holdout"] for r in records)
    assert (out.retired_count, out.over_target) == (2, 1)
    solo = _store(engine, mlf, version=3, retire={f"g-{n:016x}": "stale" for n in (2, 3, 11, 12)},
                  fresh=[_item(21, state="excluded")], target=4, share=1.0)
    assert solo.dataset_name is None and solo.holdout_count == 0  # no item a run could read: none held out


def test_wi_m3g_09_a_first_versions_excluded_item_in_the_slice_is_stored_held_out_but_never_counted(engine, mlf):
    """benchmark 1.15 and 1.34 §7: the first version picks its slice by the hash rule over every item, so an excluded
    item can be stored with holdout true; holdout_count is the dataset's held-out records only (the run can't ask it)."""
    out = _store(engine, mlf, fresh=[_item(1), _item(2), _item(3, state="excluded")], target=3, share=1.0)
    excluded = [i for i in out.items if i.qualification.state == "excluded"]
    assert excluded and all(i.holdout for i in excluded)  # in the slice, stored so
    records = mlf.datasets[out.dataset_name].rows
    assert len(records) == 2 and out.holdout_count == sum(r["tags"]["holdout"] for r in records) == 2


def test_wi_m3g_09_carried_counts_the_last_versions_items_this_version_can_still_ask(engine, mlf):
    """benchmark 1.23: apart from the fresh items, so the summary's qualified + carried is the version's size."""
    first = _store(engine, mlf, fresh=[_item(1), _item(2), _item(3, state="ambiguity_test")], target=3)
    assert first.carried_split == {}
    out = _store(engine, mlf, version=2, retire={f"g-{1:016x}": "stale"},
                 fresh=[_item(11), _item(12, state="excluded")], target=3)
    by_id = {i.item_id: i for i in out.items}
    kept = [by_id[f"g-{n:016x}"] for n in (2, 3)]  # g-1 retired here, so not counted
    counted = {}
    for i in kept:
        counted[i.key_strength] = counted.get(i.key_strength, 0) + 1
    assert out.carried_split == counted and sum(out.carried_split.values()) == 2
    assert sum(gs._runnable(i) for i in out.items) == 2 + 1  # carried + the one fresh item qualified


def _carried_duplicate(n, of=None):
    """A fresh candidate the gate excluded as the duplicate of ``of`` (its own ID: a carried item holds it,
    benchmark 1.7 §5)."""
    item = _item(n, state="excluded")
    q = item["qualification"]
    q["reasons"] = ["duplicate:duplicate_of"]
    q["checks"] = [{**c, "outcome": "fail", "reason": "duplicate_of", "detail": {"duplicate_of": of or item["item_id"]}}
                   if c["check"] == "duplicate" else {**c, "outcome": "not_run", "reason": "duplicate_of", "detail": {}}
                   for c in q["checks"]]
    return item


def test_wi_m3g_09_carried_ids_are_the_live_items_the_next_version_carries(engine, mlf):
    s = Store(engine, CAT, SCH)
    assert gs.carried_ids(s, SCOPE, None) == frozenset() == gs.carried_ids(s, SCOPE, 1)
    fresh = [_item(1), _item(2, state="ambiguity_test"), _item(3, state="excluded"), _item(4)]
    v1 = _store(engine, mlf, fresh=fresh, target=2)
    assert {i.item_id for i in v1.items if i.retired_reason == "over_target"} == {f"g-{4:016x}"}
    # an ambiguity test is runnable, so carried; an excluded item and one stored over_target aren't
    assert gs.carried_ids(s, SCOPE, None) == {f"g-{n:016x}" for n in (1, 2)} == gs.carried_ids(s, SCOPE, 2)
    assert gs.carried_ids(s, SCOPE, 1) == frozenset()  # a re-run of version 1 carries nothing
    v2 = _store(engine, mlf, version=2, target=2)
    assert gs.carried_ids(s, SCOPE, None) == {i.item_id for i in v2.items} == gs.carried_ids(s, SCOPE, 3)


def test_wi_m3g_09_a_carried_item_wins_over_its_excluded_rebuild(engine, mlf):
    _store(engine, mlf, fresh=[_item(1), _item(2)], target=3)
    out = _store(engine, mlf, version=2, fresh=[_carried_duplicate(1), _item(4)], target=3)
    by_id = {i.item_id: i for i in out.items}
    assert sorted(by_id) == [f"g-{n:016x}" for n in (1, 2, 4)]
    assert by_id[f"g-{1:016x}"].qualification.state == "qualified"  # the carried row, not the rebuild
    rows = [r for r in _rows(engine) if str(r["benchmark_version"]) == "2"]
    assert sorted(r["item_id"] for r in rows) == sorted(by_id)  # the key once, the carried item's
    assert json.loads({r["item_id"]: r for r in rows}[f"g-{1:016x}"]["qualification_json"])["state"] == "qualified"
    assert sorted(r["inputs"]["question_id"] for r in mlf.datasets[out.dataset_name].rows) == sorted(by_id)


@pytest.mark.parametrize("fresh", [_item(1), _item(1, state="excluded"), _item(1, state="ambiguity_test"),
                                   _carried_duplicate(1, of=f"g-{9:016x}")],
                         ids=["qualified", "excluded-otherwise", "ambiguity-test", "another-items-duplicate"])
def test_wi_m3g_09_any_other_fresh_item_a_carried_id_holds_is_refused(engine, mlf, fresh):
    _store(engine, mlf, fresh=[_item(1), _item(2)], target=3)
    before = len(_rows(engine))
    err = _refused(_store, engine, mlf, version=2, fresh=[fresh], target=3)
    assert "listed twice" in str(err)
    assert len(_rows(engine)) == before and gs.mlflow_uc.benchmark_ref(CAT, SCH, SCOPE, 2) not in mlf.datasets


def test_wi_m3g_09_a_duplicate_exclusion_no_carried_item_holds_is_stored(engine, mlf):
    # only a carried item's rebuild is left out; any other exclusion is stored, so none is silent
    _store(engine, mlf, fresh=[_item(1)], target=3)
    out = _store(engine, mlf, version=2, fresh=[_carried_duplicate(5), _item(6)], target=3)
    assert sorted(i.item_id for i in out.items) == [f"g-{n:016x}" for n in (1, 5, 6)]
    rows = {r["item_id"]: r for r in _rows(engine) if str(r["benchmark_version"]) == "2"}
    assert json.loads(rows[f"g-{5:016x}"]["qualification_json"])["reasons"] == ["duplicate:duplicate_of"]


def test_wi_m3g_09_a_version_whose_carried_items_changed_under_the_run_is_refused(engine, mlf):
    # the gate read the carried IDs at qualify; the store refuses a version that would carry others
    _store(engine, mlf, fresh=[_item(1), _item(2)], target=3)
    before = len(_rows(engine))
    for read in ({f"g-{1:016x}"}, set(), {f"g-{n:016x}" for n in (1, 2, 3)}):
        err = _refused(_store, engine, mlf, version=2, fresh=[_item(4)], target=3, carried=frozenset(read))
        assert str(err) == "benchmark_items: the items version 2 carries changed under the run"
    assert len(_rows(engine)) == before
    carried = {f"g-{n:016x}" for n in (1, 2)}
    assert {i.item_id for i in _store(engine, mlf, version=2, fresh=[_item(4)], target=3,
                                      carried=frozenset(carried)).items} == carried | {f"g-{4:016x}"}


def _persona_item(n, persona="finance-analyst", route_persona="finance-analyst"):
    item = _item(n, item_kind="persona", expect="partial", personas={persona: {"expect": "partial"}})
    item["golden_route"]["run_as"] = f"persona:{route_persona}"
    return item


def test_wi_m3g_09_a_persona_item_reads_back_with_its_route_persona(engine, mlf):
    # batch 3 review P2-3: benchmark_items has no personas column; the reader derives the entry before validating
    item = BenchmarkItem.model_validate(_persona_item(1))
    assert gs.item_from_row(gs.item_row(item, version=1, holdout=False)) == item
    row = gs.item_row(item, version=1, holdout=False)
    row["golden_route_json"] = row["golden_route_json"].replace("persona:finance-analyst", "app_sp")
    with pytest.raises(ValueError, match=r"^personas: not a benchmark item$"):
        gs.item_from_row(row)
    err = _refused(_store, engine, mlf, fresh=[_persona_item(1, persona="finance-exec"), _item(2)], target=2)
    assert "fresh[0].personas: must be the route's persona and expect" in str(err)


def test_wi_m3g_09_a_routing_key_is_never_retired_key_wrong(engine, mlf):
    routed = _agent_item(1)
    _store(engine, mlf, fresh=[routed, _item(2)], target=2)
    count = len(engine.statements)
    err = _refused(_store, engine, mlf, version=2, retire={f"g-{1:016x}": "key_wrong"}, target=2)
    assert "routing key" in str(err) and not [s for s in _sql(engine)[count:] if not s.startswith("SELECT ")]
    out = _store(engine, mlf, version=2, retire={f"g-{1:016x}": "stale", f"g-{2:016x}": "key_wrong"}, target=2)
    assert {i.item_id: i.retired_reason for i in out.items} == {f"g-{1:016x}": "stale", f"g-{2:016x}": "key_wrong"}


def test_wi_m3g_09_a_version_no_run_could_read_is_stored_without_a_dataset(engine, mlf):
    fresh = [_item(1, state="excluded"), _item(2, state="excluded")]
    out = _store(engine, mlf, fresh=fresh)
    assert (out.dataset_name, out.wrote_rows, out.wrote_dataset) == (None, True, False)
    assert sorted(r["item_id"] for r in _rows(engine)) == [f"g-{n:016x}" for n in (1, 2)]  # exclusions on record
    assert mlf.calls == []  # no dataset is read or written
    count = len(engine.statements)
    again = _store(engine, mlf, fresh=fresh)  # a re-run writes nothing
    assert (again.wrote_rows, again.dataset_name) == (False, None)
    assert not [s for s in _sql(engine)[count:] if not s.startswith("SELECT ")] and mlf.calls == []


# --- idempotent and checked -------------------------------------------------------------------------
def test_wi_m3g_09_a_rerun_writes_nothing(engine, mlf):
    fresh = [_item(1), _item(2)]
    first = _store(engine, mlf, fresh=fresh)
    count, calls = len(engine.statements), len(mlf.calls)
    again = _store(engine, mlf, fresh=fresh)
    assert (again.wrote_rows, again.wrote_dataset) == (False, False)
    assert again.items == first.items
    assert not [s for s in _sql(engine)[count:] if not s.startswith("SELECT ")]
    assert "create_dataset" not in mlf.calls[calls:] and "merge_records" not in mlf.calls[calls:]


def test_wi_m3g_09_a_different_existing_version_is_refused_and_nothing_written(engine, mlf):
    _store(engine, mlf, fresh=[_item(1)])
    count, calls = len(engine.statements), len(mlf.calls)
    err = _refused(_store, engine, mlf, fresh=[_item(2)])  # version 1 again, with other items
    assert "benchmark_items" in str(err)
    assert not [s for s in _sql(engine)[count:] if not s.startswith("SELECT ")] and "create_dataset" not in mlf.calls[calls:]
    # the dataset differs while the table is absent: refused before the table is written
    other = FakeSqlEngine()
    Store(other, CAT, SCH).ensure_tables()
    other.statements.clear()
    mlf.datasets[mlflow_uc.benchmark_ref(CAT, SCH, SCOPE, 1)].rows.append({"inputs": {"question": "x", "question_id": "y"}})
    err = _refused(_store, other, mlf, fresh=[_item(1)])
    assert "mlflow_unavailable:dataset_write" in str(err)
    assert not [s for s in _sql(other) if not s.startswith("SELECT ")]


def test_wi_m3g_09_no_destructive_statement_or_dataset_call(engine, mlf):
    _store(engine, mlf, fresh=[_item(n) for n in range(1, 4)], target=3)
    _store(engine, mlf, version=2, retire={f"g-{1:016x}": "rotated"}, fresh=[_item(9)], target=3)
    for sql in _sql(engine):
        bare = re.sub(r"'(?:[^'\\]|\\.)*'", "''", sql)
        assert bare.startswith(("SELECT * FROM ", "MERGE INTO ")), sql
        assert not re.search(r"\b(DELETE|DROP|TRUNCATE|UPDATE SET (?!\*)|ALTER|REPLACE|NOT MATCHED BY SOURCE)\b", bare), sql
    assert set(mlf.calls) <= {"get_dataset", "to_df", "create_dataset", "merge_records"}
    assert mlf.calls.count("merge_records") == mlf.calls.count("create_dataset") == 2  # one write per new dataset


@pytest.mark.parametrize("change, match", [
    (dict(fresh=[_item(1, scope_id="other-scope")]), "scope_id"),
    (dict(fresh=[_item(1, scope_version=2)]), "scope_version"),
    (dict(fresh=[_item(1), _item(1)]), "listed twice"),
    (dict(fresh=[{**_item(1), "tier": "gold"}]), "fresh\\[0\\]"),
    (dict(fresh=[_item(1, retired_reason="stale")]), "retired_reason"),
    (dict(fresh=[_item(1)], retire={"g-00000000000000ff": "stale"}), "retire"),
    (dict(fresh=[_item(1)], retire={f"g-{1:016x}": "bored"}), "retire"),
    ({"fresh": [_item(1)], "retire": {f"g-{1:016x}": "over_target"}}, "the store's own"),
    (dict(fresh=[_item(1)], seed="20261104"), "seed"),
    (dict(fresh=[_item(1)], share=1.5), "share"),
    (dict(fresh=[_item(1)], target=-1), "target"),
    (dict(fresh=[_item(1)], version=0), "version"),
    (dict(fresh=[]), "no items"),
])
def test_wi_m3g_09_invalid_input_is_refused_before_any_read_or_write(engine, mlf, change, match):
    if "retire" in change and change["retire"].get(f"g-{1:016x}") in ("bored", "over_target"):
        _store(engine, mlf, fresh=[_item(1)])  # a live item to retire, with a reason that isn't one
        change = {**change, "version": 2, "fresh": []}
        engine.statements.clear()
        mlf.calls.clear()
    err = _refused(_store, engine, mlf, **change)
    assert re.search(match, str(err)), str(err)
    assert not [s for s in _sql(engine) if not s.startswith("SELECT ")]
    assert "create_dataset" not in mlf.calls


@pytest.mark.parametrize("version, setup, match", [(3, 1, "version 3 follows version 1"), (1, 2, "version 2 exists")])
def test_wi_m3g_09_a_version_out_of_sequence_is_refused(engine, mlf, version, setup, match):
    for v in range(1, setup + 1):
        _store(engine, mlf, version=v, fresh=[_item(v)], target=v)
    count = len(engine.statements)
    err = _refused(_store, engine, mlf, version=version, fresh=[_item(50)], target=5)
    assert match in str(err)
    assert not [s for s in _sql(engine)[count:] if not s.startswith("SELECT ")]


# --- R-01, R-02: the table -------------------------------------------------------------------------
class Wrapped:
    """The fake engine, with one statement shape answered otherwise."""

    def __init__(self, engine, on_select=None, on_merge=None):
        self.engine, self.on_select, self.on_merge = engine, on_select, on_merge
        self.statements = engine.statements

    def execute(self, sql, params=()):
        if sql.startswith("SELECT ") and self.on_select is not None:
            return self.on_select(self.engine, sql, params)
        if sql.startswith("MERGE ") and self.on_merge is not None:
            return self.on_merge(self.engine, sql, params)
        return self.engine.execute(sql, params)


def _wrapped_store(wrapped, **kw):
    args = dict(catalog=CAT, schema=SCH, experiment_id=EXP, scope_id=SCOPE, scope_version=3, version=1, fresh=[_item(1)],
                retire={}, rejected=frozenset(), target=10, seed=SEED)
    args.update(kw)
    return gs.store_version(Store(wrapped, CAT, SCH), **args)


@pytest.mark.parametrize("case", ["error", "partial", "truncated", "wrong_owner"])
def test_wi_m3g_09_reads_fail_closed(engine, mlf, case):
    gs.store_version(Store(engine, CAT, SCH), catalog=CAT, schema=SCH, experiment_id=EXP, scope_id=SCOPE,
                     scope_version=3, version=1, fresh=[_item(1)], retire={}, rejected=frozenset(), target=10, seed=SEED)

    def select(eng, sql, params):
        if case == "error":
            raise SqlError("PERMISSION_DENIED SECRET-TEXT", access_denied=True)
        result = eng.execute(sql, params)
        if case == "truncated":
            return SqlResult(result.columns, result.rows, "truncated")
        names = [c["name"] for c in result.columns]
        rows = [list(r) for r in result.rows]
        column = "qualification_json" if case == "partial" else "scope_id"
        for r in rows:
            r[names.index(column)] = "{not json" if case == "partial" else "other-scope"
        return SqlResult(result.columns, rows)

    count, calls = len(engine.statements), len(mlf.calls)
    err = _refused(_wrapped_store, Wrapped(engine, on_select=select), version=2, fresh=[_item(2)])
    assert "benchmark_items" in str(err) and "SECRET-TEXT" not in str(err)
    assert not [s for s in _sql(engine)[count:] if s.startswith("MERGE")] and "create_dataset" not in mlf.calls[calls:]


def test_wi_m3g_09_a_table_write_failure_writes_no_dataset(engine, mlf):
    def merge(eng, sql, params):
        raise SqlError("write failed SECRET-TEXT")

    err = _refused(_wrapped_store, Wrapped(engine, on_merge=merge))
    assert "benchmark_items: write failed" in str(err) and "SECRET-TEXT" not in str(err)
    assert "create_dataset" not in mlf.calls


def test_wi_m3g_09_a_partial_table_write_is_completed_by_a_rerun(engine, mlf, monkeypatch):
    monkeypatch.setattr(gs, "MERGE_ROWS", 2)  # batches of two
    fresh = [_item(n) for n in range(1, 6)]
    seen = {"merges": 0}

    def merge(eng, sql, params):
        seen["merges"] += 1
        if seen["merges"] == 2:
            raise SqlError("connection reset")
        return eng.execute(sql, params)

    _refused(_wrapped_store, Wrapped(engine, on_merge=merge), fresh=fresh)
    assert len(_rows(engine)) == 2 and "create_dataset" not in mlf.calls
    out = _wrapped_store(Wrapped(engine), fresh=fresh)
    assert out.wrote_rows and out.wrote_dataset
    assert sorted(r["item_id"] for r in _rows(engine)) == [f"g-{n:016x}" for n in range(1, 6)]


def test_wi_m3g_09_a_concurrent_writer_is_caught_before_the_dataset(engine, mlf):
    def merge(eng, sql, params):
        result = eng.execute(sql, params)
        intruder = gs.item_row(BenchmarkItem.model_validate(_item(77)), version=1, holdout=False)
        Store(eng, CAT, SCH).merge(BENCHMARK_ITEMS, [intruder])  # another generate wrote version 1 too
        return result

    err = _refused(_wrapped_store, Wrapped(engine, on_merge=merge))
    assert "benchmark_items" in str(err) and "create_dataset" not in mlf.calls


def test_wi_m3g_09_a_concurrent_writers_row_under_the_same_key_is_never_overwritten(engine, mlf):
    theirs = gs.item_row(BenchmarkItem.model_validate({**_item(1), "question": "Another writer's question?"}),
                         version=1, holdout=False)

    def merge(eng, sql, params):  # the other generate lands its row between our read and our write
        Store(eng, CAT, SCH).merge(BENCHMARK_ITEMS, [theirs])
        return eng.execute(sql, params)

    err = _refused(_wrapped_store, Wrapped(engine, on_merge=merge))
    assert "changed under the write" in str(err) and "create_dataset" not in mlf.calls
    (row,) = _rows(engine)
    assert row["question"] == "Another writer's question?"  # theirs stands: the write is insert-only
    assert any(s.startswith("MERGE") and "WHEN MATCHED" not in s for s in _sql(engine))  # ours, insert-only


INSERT_ONLY = ("MERGE INTO `main`.`genie_one_eval`.`{table}` AS t USING (SELECT * FROM VALUES (:r0_run_id) "
               "AS v(`run_id`)) AS s ON t.`run_id` = s.`run_id` WHEN NOT MATCHED THEN INSERT *")


def test_wi_m3g_09_the_guard_allows_the_insert_only_write_the_store_emits(engine, mlf):
    _store(engine, mlf, fresh=[_item(1), _item(2)])
    emitted = [s for s in _sql(engine) if s.startswith("MERGE")]
    assert emitted and all("WHEN MATCHED" not in s for s in emitted)
    guard = SchemaGuard(FakeSqlEngine(), CAT, SCH)
    for sql in emitted:
        guard.check(sql)


@pytest.mark.parametrize("sql", [
    INSERT_ONLY.format(table="diagnoses") + " WHEN NOT MATCHED BY SOURCE AND t.`run_id` = :run_id THEN DELETE",
    INSERT_ONLY.format(table="benchmark_items").replace("`genie_one_eval`", "`finance`"),
    INSERT_ONLY.format(table="benchmark_items").replace("INSERT *", "INSERT (`run_id`) VALUES (s.`run_id`)"),
    INSERT_ONLY.format(table="benchmark_items") + " WHEN MATCHED THEN UPDATE SET *",
], ids=["with-a-replace-clause", "another-schema", "listed-insert", "matched-after"])
def test_wi_m3g_09_the_guard_refuses_any_other_insert_only_shape(sql):
    with pytest.raises(OutsideSchemaError):
        SchemaGuard(FakeSqlEngine(), CAT, SCH).check(sql)


# --- R-03: the dataset -------------------------------------------------------------------------------
@pytest.mark.parametrize("missing", [
    lambda name: NotFound(f"{name} SECRET-TEXT"),
    lambda name: ResourceDoesNotExist(name),
    lambda name: MlflowException(name, error_code=RESOURCE_DOES_NOT_EXIST),
], ids=["sdk-not-found", "sdk-resource-does-not-exist", "mlflow-resource-does-not-exist"])
def test_wi_m3g_09_only_a_recognized_not_found_is_an_absent_dataset(engine, mlf, monkeypatch, missing):
    def get_dataset(name=None, dataset_id=None):
        mlf.call("get_dataset")
        if name in mlf.datasets:
            return mlf.datasets[name]
        raise missing(name)

    monkeypatch.setattr(mlflow.genai, "get_dataset", get_dataset)
    out = _store(engine, mlf, fresh=[_item(1)])
    assert out.wrote_dataset and mlf.calls.count("create_dataset") == 1


@pytest.mark.parametrize("failure", [
    RuntimeError("503 from https://workspace.example.com SECRET-TEXT"),
    PermissionError("SECRET-TEXT"),
    PermissionDenied("SECRET-TEXT"),
], ids=["transport", "os-permission", "sdk-permission-denied"])
def test_wi_m3g_09_a_failed_dataset_read_refuses_with_nothing_written(engine, mlf, monkeypatch, failure):
    def get_dataset(name=None, dataset_id=None):
        mlf.call("get_dataset")
        raise failure

    monkeypatch.setattr(mlflow.genai, "get_dataset", get_dataset)
    err = _refused(_store, engine, mlf, fresh=[_item(1)])
    assert str(err).startswith("mlflow_unavailable:dataset_write") and "SECRET-TEXT" not in str(err)
    assert not [s for s in _sql(engine) if not s.startswith("SELECT ")] and "create_dataset" not in mlf.calls
@pytest.mark.parametrize("case", ["create", "merge", "partial"])
def test_wi_m3g_09_dataset_failures_fail_closed(engine, mlf, case):
    name = mlflow_uc.benchmark_ref(CAT, SCH, SCOPE, 1)
    if case == "partial":
        mlf.datasets[name] = FakeDataset(name, mlf)
        mlf.datasets[name].rows = [gs.dataset_record(BenchmarkItem.model_validate(_item(1)))]  # a subset of ours
    else:
        mlf.fail.add("create_dataset" if case == "create" else "merge_records")
    err = _refused(_store, engine, mlf, fresh=[_item(1), _item(2)])
    assert "mlflow_unavailable:dataset_write" in str(err)
    assert "SECRET-TEXT" not in str(err) and "workspace.example.com" not in str(err)
    if case == "merge":  # created, then the merge failed: a re-run finds it different and refuses
        mlf.fail.clear()
        assert "mlflow_unavailable:dataset_write" in str(_refused(_store, engine, mlf, fresh=[_item(1), _item(2)]))


def test_wi_m3g_09_the_target_fills_by_item_id_whatever_the_plan_order():
    """Benchmark 1.9 (core harness MR-BEN-01): reordering the fresh items changes no item's over_target."""
    fresh = [BenchmarkItem.model_validate(_item(n)) for n in (3, 1, 4, 2)]
    for order in itertools.permutations(fresh):
        items, over = gs.build_version(version=1, scope_version=3, previous=[], fresh=list(order), retire={}, rejected=frozenset(), target=2, seed=SEED,
                                       share=0.2)
        assert over == 2
        assert {i.item_id: i.retired_reason for i in items} == {
            f"g-{1:016x}": None, f"g-{2:016x}": None, f"g-{3:016x}": "over_target", f"g-{4:016x}": "over_target"}


def test_w83_a_carried_item_takes_the_scope_version_its_new_version_is_generated_from():
    """W83 (evaluation 24, the sandbox): benchmark_items.scope_version is "the scopes.version generated
    from" (uc), one per benchmark version, which prepare requires (run_keys.benchmark_scope, scope_version_disagrees).
    A scope edited, then generated again, carried its earlier items with their old scope version, so every run of that
    benchmark version was refused before it asked."""
    previous = [BenchmarkItem.model_validate(_item(n, scope_version=1)) for n in (1, 2)]
    fresh = [BenchmarkItem.model_validate(_item(n, scope_version=2)) for n in (3, 4)]
    items, _ = gs.build_version(version=2, scope_version=2, previous=previous, fresh=fresh, retire={},
                                rejected=frozenset(), target=10, seed=SEED, share=0.2)
    assert {i.item_id for i in items} == {f"g-{n:016x}" for n in (1, 2, 3, 4)}
    assert {i.scope_version for i in items} == {2}
    assert {i.benchmark_version for i in items} == {2}
