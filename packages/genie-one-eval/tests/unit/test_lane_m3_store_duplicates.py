"""Lane M3 (the slice-2 Regenerate failure on dev; benchmark 1.37): a regenerate whose plan builds one
item twice, or rebuilds a carried item from two cells, stores its version: the gate excludes each later candidate of
an ID as its own duplicate, and the store keeps the one row that ID has. Two items of one ID that aren't one item and
its own duplicates are still refused. A store refusal is named on the generate run (generate_runs.error 1.97).

Synthetic rows of benchmark_items' shape only (the fixtures of test_wi_m3g_09_store and test_wi_m3g_10_entry)."""

from pathlib import Path

import pytest

from genie_one_eval.generate.store import store_refusal

from genie_one_eval.generate import store as gs
from genie_one_eval.jobs import generate_entry as rg

from .contract_yaml import load_yaml
from .test_wi_m3g_09_store import _carried_duplicate, _item, _refused, _rows, _store, engine, mlf  # noqa: F401
from .test_wi_m3g_10_entry import FakePhases, _main, _row
from .test_wi_m3g_10_entry import _store as _entry_store

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"
ID = f"g-{1:016x}"


def _version_rows(engine, version):
    return [r for r in _rows(engine) if str(r["benchmark_version"]) == str(version)]


def test_two_rebuilds_of_one_carried_item_store_the_version_with_the_carried_row_once(engine, mlf):
    _store(engine, mlf, fresh=[_item(1), _item(2)], target=3)
    out = _store(engine, mlf, version=2, fresh=[_carried_duplicate(1), _carried_duplicate(1), _item(4)], target=3)
    assert out.version == 2
    rows = _version_rows(engine, 2)
    assert [r["item_id"] for r in rows].count(ID) == 1
    assert {i.item_id: i for i in out.items}[ID].qualification.state == "qualified"  # the carried item, not a rebuild


def test_an_item_and_its_later_duplicate_in_one_generate_store_the_first_items_row(engine, mlf):
    out = _store(engine, mlf, fresh=[_item(1), _carried_duplicate(1), _item(2)], target=3)
    rows = _version_rows(engine, 1)
    assert sorted(r["item_id"] for r in rows) == [ID, f"g-{2:016x}"]
    assert {i.item_id: i for i in out.items}[ID].qualification.state == "qualified"


@pytest.mark.parametrize("second", [_item(1), _item(1, state="excluded"), _carried_duplicate(1, of=f"g-{9:016x}")],
                         ids=["qualified-twice", "excluded-otherwise", "another-items-duplicate"])
def test_two_items_of_one_id_that_arent_one_item_and_its_duplicate_are_still_refused(engine, mlf, second):
    err = _refused(_store, engine, mlf, fresh=[_item(1), second], target=3)
    assert err.refusal == "listed_twice"
    assert _rows(engine) == []


def test_every_refusal_the_store_names_is_a_contract_code():
    contract = {r["code"] for r in load_yaml(CONTRACTS / "package" / "benchmark.yaml")["store_refusals"]}
    assert set(gs.STORE_REFUSALS) == contract


def test_a_store_refusal_is_named_on_the_generate_run(mlf, monkeypatch):
    def refuse(s, **kw):
        raise store_refusal("benchmark_items: the items version 2 carries changed under the run", "carried_changed")

    monkeypatch.setattr(rg, "store_version", refuse)
    _, store = _entry_store()
    assert _main(store, FakePhases(store)) == 1
    assert _row(store)["error"] == "store: phase_error StoreError carried_changed"
