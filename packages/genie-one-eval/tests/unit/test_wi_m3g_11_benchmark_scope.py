"""A benchmark run's scope comes from benchmark_items, never from the name.

``run_keys.benchmark_scope`` reads the dataset records' item ids against the version's benchmark_items rows and
returns the scope the items share, or refuses the run with ``benchmark_items <reason>`` (uc 1.26). A curated run
(a YAML or a dataset_ name) has no benchmark scope at all. Fakes only: rows are plain dicts."""

import pytest
from genie_one_eval import run_keys
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.errors import PreflightError

from .test_wi_m3g_11_benchmark_prepare import ITEMS, _item

BENCH = "main.genie_one_eval.benchmark_finance_revenue__b2"
CURATED = ["main.genie_one_eval.dataset_finance_revenue", "/Volumes/main/genie_one_eval/question_sets/a.yaml"]
IDS = dict(zip(("i1", "i2", "i3"), ITEMS))


def _row(item_id, scope_id="finance-revenue", scope_version=4):
    return _item(IDS[item_id], scope_id=scope_id, scope_version=scope_version)


def _ids(*ids):
    return [Question(id=IDS[i], question="How many?") for i in ids]


@pytest.mark.parametrize("name", CURATED)
def test_wi_m3g_11_a_curated_run_has_no_benchmark_scope(name):
    assert run_keys.benchmark_scope(name, _ids("i1"), [_row("i1")]) is None


def test_wi_m3g_11_the_scope_and_scope_version_come_from_the_items():
    retired = {**_row("i3"), "retired_reason": "stale"}
    found = run_keys.benchmark_scope(BENCH, _ids("i1", "i2"), [_row("i1"), _row("i2"), retired])
    assert found == run_keys.BenchmarkScope(scope_id="finance-revenue", scope_version=4, benchmark_version=2)


def test_wi_m3g_11_the_scope_is_the_items_scope_even_when_the_name_would_give_another_spelling():
    # The name's key is finance_revenue; the scope id keeps its hyphen, read from the rows, never from the name.
    found = run_keys.benchmark_scope(BENCH, _ids("i1"), [_row("i1")])
    assert found.scope_id == "finance-revenue"


@pytest.mark.parametrize("rows, reason", [
    # item_not_found: a record's item isn't in the version's rows
    ([_row("i1")], "item_not_found"),
    # scope_disagrees: the items are of two scopes
    ([_row("i1"), _row("i2", scope_id="other-scope")], "scope_disagrees"),
    # scope_version_disagrees: one scope, two scope versions
    ([_row("i1"), _row("i2", scope_version=5)], "scope_version_disagrees"),
    # scope_key_mismatch: the items' scope key isn't the name's <s>
    ([_row("i1", scope_id="finance_rev"), _row("i2", scope_id="finance_rev")], "scope_key_mismatch"),
])
def test_wi_m3g_11_a_benchmark_run_whose_items_disagree_is_refused_with_its_reason(rows, reason):
    with pytest.raises(PreflightError) as exc:
        run_keys.benchmark_scope(BENCH, _ids("i1", "i2"), rows)
    assert str(exc.value) == f"benchmark_items {reason}"


def test_wi_m3g_11_an_item_of_another_scope_disagrees_and_a_missing_one_is_not_found():
    # i2 exists only as another scope's row: the run's own items don't hold it, so it's item_not_found
    rows = [_row("i1"), _row("i2", scope_id="other-scope")]
    with pytest.raises(PreflightError, match=r"^benchmark_items scope_disagrees$"):
        run_keys.benchmark_scope(BENCH, _ids("i1", "i2"), rows)
    with pytest.raises(PreflightError, match=r"^benchmark_items item_not_found$"):
        run_keys.benchmark_scope(BENCH, _ids("i1", "i3"), rows)
