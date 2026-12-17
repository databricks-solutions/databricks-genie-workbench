"""T4a: an owner selects another qualified measure, never a formula or a fixed amount."""

import asyncio
import copy
import json
import re
import sqlite3
from contextlib import asynccontextmanager

import pytest
from genie_one_eval import run_keys
from genie_one_eval.contracts.benchmark import BenchmarkItem, Correction
from genie_one_eval.contracts.observation import QueryResult
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.datasets import mlflow_uc
from genie_one_eval.errors import PreflightError
from genie_one_eval.generate import store
from genie_one_eval.rules.answer import ROWS_MATCH, answer_check
from genie_one_eval.scope_ownership import Viewer
from genie_one_eval.scorers.exact import ReferenceResult, match_item
from genie_one_eval.store import Store

from backend.services import genie_one_eval_drafts as drafts
from backend.services import genie_one_eval_scopes as scopes
from backend.services.genie_one_eval_schema import AppExecutor
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import _clear_read_caches, contract, g1e  # noqa: F401
from backend.tests.test_g1e_benchmarks import NOW, rig  # noqa: F401
from backend.tests.test_g1e_generated_drafts import (
    ITEM,
    KEY,
    OTHER_ITEM,
    OWNER,
    SCOPE,
    _edit,
    _name,
    _open,
)
from backend.tests.test_q26c_curated_retry import _fail_set_target_once

USER = OWNER["X-Forwarded-Email"]
CHOICE = {ITEM: OTHER_ITEM}
HELD = "g-abcd0000abcd0003"


def _metric(item_id, measure, amount):
    item = contract("package/benchmark.yaml")["examples"]["BenchmarkItem"]
    item.update(item_id=item_id, benchmark_version=1, question=f"What was {measure} for Q1?",
                restatement=f"{measure} in Q1", pattern_id=f"revenue.{measure}:aggregation",
                key_strength="certified", holdout=item_id == HELD)
    item["golden_route"].update(
        measure=measure, group_by=[], time_grain=None,
        filters=[{"dimension": "fiscal_quarter", "op": "eq", "values": ["2026-Q1"]}],
        sql=f"SELECT MEASURE(`{measure}`) AS `{measure}` FROM `main`.`demo`.`mv_revenue` "
            "WHERE `fiscal_quarter` = '2026-Q1'")
    columns = [{"name": measure, "type_text": "BIGINT"}]
    rows = [[str(amount)]]
    item["qualification"]["key_at_generate"].update(columns=columns, rows_sample=rows, row_count=1,
                                                   rows_hash=rows_hash(columns, rows))
    return BenchmarkItem.model_validate(item)


@pytest.fixture
def metrics(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(scopes, "_sp", lambda: rig.ws)
    rig.warehouse.create_contract_tables("scopes", "benchmark_items", "generate_runs")
    rig.warehouse.insert("scopes", scope_id=SCOPE, version=3, definition_json="{}", created_by=USER,
                         created_at=NOW.isoformat())
    rig.original = [_metric(ITEM, "gross_revenue", 4500000), _metric(OTHER_ITEM, "net_revenue", 4200000),
                    _metric(HELD, "hidden_measure", 123)]
    for item in rig.original:
        row = store.item_row(item, version=1, holdout=item.holdout, created_at=NOW)
        rig.warehouse.insert("benchmark_items", **{**row, "created_at": NOW.isoformat()})
    rig.datasets.by_name[_name(1)] = [store.dataset_record(i) for i in rig.original]
    return rig


async def _save(draft, choice=CHOICE):
    return await drafts.save_draft(load_settings(), draft["draft_id"], draft["revision"], USER,
                                   viewer=Viewer(USER), calculation_replacements=choice)


def _rows(app, version):
    return [{**row, "holdout": str(row["holdout"]).lower() in ("true", "1")}
            for row in app.warehouse.rows("benchmark_items") if int(row["benchmark_version"]) == version]


async def test_preview_save_reopen_and_prepare_the_replacement_without_changing_history(metrics):
    draft = _open(metrics).json()
    questions = {q["id"]: q for q in draft["questions"]}
    option, = questions[ITEM]["calculation_options"]
    assert option["item_id"] == OTHER_ITEM
    assert all(word in option["label"] for word in ("gross_revenue", "net_revenue", "2026-Q1"))
    assert not questions[HELD].get("calculation_options")
    assert not any(word in str(draft) for word in ("SELECT", "4200000", "route_hash", "_calculation_pin"))
    old, selected, _ = metrics.original
    result = await _save(draft)
    assert (result.version, result.question_set_ref) == (2, _name(2))
    assert await _save(draft) == result
    for changed in (None, {ITEM: HELD}, {OTHER_ITEM: ITEM}):
        with pytest.raises(drafts.StaleRevision):
            await _save(draft, changed)
    assert metrics.datasets.writes == [_name(2)]
    assert store.item_from_row(_rows(metrics, 1)[0]) == old
    assert metrics.datasets.by_name[_name(1)] == [store.dataset_record(i) for i in metrics.original]

    _clear_read_caches()
    rows = _rows(metrics, 2)
    records = metrics.datasets.by_name[_name(2)]
    pinned = [mlflow_uc.question_from_record(r, "target")[0] for r in records]
    scope = run_keys.benchmark_scope(_name(2), pinned, rows)
    items = run_keys.stored_items(rows, scope)
    corrected = items[ITEM]
    assert corrected.question == old.question and corrected.pattern_id == old.pattern_id
    assert corrected.golden_route == selected.golden_route
    assert corrected.qualification == selected.qualification
    assert corrected.key_strength == old.key_strength
    assert corrected.correction.expected_sources is None
    calc = corrected.correction.calculation
    assert (calc.base_version, calc.source_item_id) == (1, OTHER_ITEM)
    assert corrected.correction.draft_id == draft["draft_id"] and corrected.correction.corrected_by == USER
    assert "calculation" not in str(records) and "draft_id" not in str(records)
    calls = []
    checked = run_keys.recompute([pinned[0]], calls.append, routes=run_keys.routes_of(items))
    assert calls == [selected.golden_route.sql]
    assert run_keys.stored_question(checked.kept[0], items).reference_sql == selected.golden_route.sql
    reopened = metrics.get(f"/benchmarks/{KEY}/versions/2/items", headers=OWNER)
    assert reopened.status_code == 200 and "calculation" not in reopened.text and "draft_id" not in reopened.text
    with pytest.raises(PreflightError):
        run_keys.benchmark_scope(_name(2), [pinned[0].model_copy(update={"reference_sql": old.golden_route.sql})], rows)
    with pytest.raises(PreflightError):
        run_keys.benchmark_scope(_name(2), [pinned[0], pinned[2]], rows)
    with pytest.raises((ValueError, PreflightError)):
        run_keys.stored_question(pinned[0].model_copy(update={"reference_sql": old.golden_route.sql}), items)
    row = next(r for r in rows if r["item_id"] == ITEM)
    for change in ({"golden_route_json": _rows(metrics, 1)[0]["golden_route_json"]},
                   {"benchmark_version": 1}, {"qualification_json": _rows(metrics, 1)[0]["qualification_json"]}):
        with pytest.raises(ValueError):
            store.item_from_row({**row, **change})
    fixed = json.loads(row["correction_json"])
    for invalid in (None, {**fixed["calculation"], "sql": "SELECT 42"}, {**fixed["calculation"], "base_version": 0}):
        with pytest.raises(ValueError):
            Correction.model_validate({**fixed, "calculation": invalid})


def test_apply_then_confirm_through_http_recomputes_the_chosen_measure_as_refunds_change(metrics):
    draft = _open(metrics).json()
    edited = _edit(metrics, draft, 1, {"op": "edit", "question_id": ITEM, "expected_facts": ["4500000"]}).json()
    assert edited["questions"][0]["calculation_options"] == draft["questions"][0]["calculation_options"]
    path = f"/question-sets/drafts/{draft['draft_id']}"
    body = {"revision": edited["revision"], "calculation_replacements": CHOICE}
    saved = metrics.post(path + "/save", json=body, headers=OWNER)
    assert saved.status_code == 200, saved.text
    statement_count = len(metrics.warehouse.statements)
    assert metrics.post(path + "/save", json=body, headers=OWNER).json() == saved.json()
    reread = metrics.get(path, headers=OWNER)
    assert reread.status_code == 200 and "calculation" not in reread.text
    assert len(metrics.warehouse.statements) == statement_count

    # The synthetic view's owner-defined measures, evaluated independently of the generated preview rows.
    old, net, _ = metrics.original
    columns = [{"name": "revenue", "type_text": "BIGINT"}]
    record = metrics.datasets.by_name[_name(2)][0]
    pinned, _ = mlflow_uc.question_from_record(record, "target")
    item = store.item_from_row(_rows(metrics, 2)[0])
    graded = run_keys.with_stored_item(pinned, item)
    assert answer_check(graded.expectations()) == ROWS_MATCH
    for refund, expected in ((300_000, 4_200_000), (0, 4_500_000), (450_000, 4_050_000)):
        paid = [(2_500_000, 0), (1_000_000, 0), (1_000_000, refund)]
        measures = {old.golden_route.sql: sum(gross for gross, _ in paid),
                    net.golden_route.sql: sum(gross - returns for gross, returns in paid)}
        ref = ReferenceResult(columns=columns, rows=[[str(measures[graded.reference_sql])]])
        for reply in (4_500_000, expected):
            rows = [[str(reply)]]
            result = QueryResult(item_id="reply", columns=columns, row_count=1, rows_sample=rows,
                                 rows_hash=rows_hash(columns, rows))
            assert match_item(result, ref, False)[0] == ("pass" if reply == expected else "fail")


async def test_recheck_ownership_and_exact_preview_before_any_change(metrics):
    draft = _open(metrics).json()
    stored = metrics.drafts.rows[draft["draft_id"]]
    stored["questions"][0]["calculation_options"][0]["label"] = "Another calculation"
    with pytest.raises(drafts.DraftInvalid):
        await _save(draft)
    metrics.warehouse.insert("scopes", scope_id=SCOPE, version=4, definition_json="{}",
                             created_by="another-owner", created_at=NOW.isoformat())
    with pytest.raises(drafts.DraftError) as refusal:
        await _save(draft)
    assert refusal.value.status == 403 and not metrics.datasets.writes and not _rows(metrics, 2)


@pytest.mark.parametrize("invalid", [{ITEM: ITEM}, {ITEM: HELD}, {HELD: OTHER_ITEM}, {ITEM: "SELECT 42"},
                                     {"missing": OTHER_ITEM}, {}, {ITEM: OTHER_ITEM, OTHER_ITEM: ITEM}])
async def test_no_unoffered_or_chained_replacement_writes_a_version(metrics, invalid):
    draft = _open(metrics).json()
    with pytest.raises(drafts.DraftInvalid) as refusal:
        await _save(draft, invalid)
    assert "SELECT" not in refusal.value.detail and not metrics.datasets.writes
    assert not _rows(metrics, 2)


@pytest.mark.parametrize("change", ["alias", "join", "filter", "zone", "qualification", "level", "retired", "pin",
                                    "null_key", "extra_total"])
async def test_declarations_alone_are_not_proof_even_after_the_preview(metrics, change):
    draft = _open(metrics).json()
    original = metrics.original[1].model_dump(mode="json")
    route = original["golden_route"]
    if change == "alias":
        route["sql"] = route["sql"].replace("MEASURE(`net_revenue`)", "MEASURE(`gross_revenue`)")
    elif change == "join":
        route["sql"] = route["sql"].replace(" WHERE", " JOIN `main`.`demo`.`other` ON 1=1 WHERE")
    elif change == "filter":
        route["sql"] = route["sql"].replace("2026-Q1", "2026-Q2")
    elif change == "zone":
        route["timezone"] = "UTC"
    elif change == "qualification":
        original["qualification"]["checks"] = []
    elif change == "level":
        original["key_strength"] = "defined"
    elif change == "retired":
        original["retired_reason"] = "rejected"
    elif change in ("null_key", "extra_total"):
        key = original["qualification"]["key_at_generate"]
        rows = [[None]] if change == "null_key" else [["1"], ["2"]]
        key.update(rows_sample=rows, row_count=len(rows), rows_hash=rows_hash(key["columns"], rows))
    else:
        original["question"] = "Another question"
    changed = BenchmarkItem.model_validate(original)
    row = store.item_row(changed, version=1, holdout=False)
    fields = ("question", "golden_route_json", "qualification_json", "key_strength", "retired_reason")
    metrics.warehouse.db.execute("UPDATE benchmark_items SET " + ", ".join(f"{f}=?" for f in fields)
                                 + " WHERE item_id=?", [*(row[f] for f in fields), OTHER_ITEM])
    metrics.warehouse.db.commit()
    metrics.datasets.by_name[_name(1)][1] = store.dataset_record(changed)
    _clear_read_caches()
    if change != "pin":
        assert not _open(metrics).json()["questions"][0].get("calculation_options")
    with pytest.raises(drafts.DraftError) as refusal:
        await _save(draft)
    assert refusal.value.status in (409, 422)
    assert not _rows(metrics, 2) and not metrics.datasets.writes


async def test_scope_version_cannot_change_after_preview_even_if_records_are_identical(metrics):
    draft = _open(metrics).json()
    metrics.warehouse.db.execute("UPDATE benchmark_items SET scope_version = scope_version + 1")
    metrics.warehouse.db.commit()
    with pytest.raises(drafts.DraftInvalid):
        await _save(draft)
    assert not metrics.datasets.writes


async def test_retry_cannot_acknowledge_a_calculation_bound_to_a_hidden_item(metrics):
    draft = _open(metrics).json()
    _fail_set_target_once(metrics)
    with pytest.raises(RuntimeError):
        await _save(draft)
    row = next(r for r in _rows(metrics, 2) if r["item_id"] == ITEM)
    fixed = json.loads(row["correction_json"])
    fixed["calculation"]["source_item_id"] = HELD
    metrics.warehouse.db.execute("UPDATE benchmark_items SET correction_json=? WHERE benchmark_version=2 AND item_id=?",
                                 (json.dumps(fixed), ITEM))
    metrics.warehouse.db.commit()
    _clear_read_caches()
    with pytest.raises(drafts.StaleRevision):
        await _save(draft, {ITEM: HELD})
    assert metrics.drafts.rows[draft["draft_id"]]["base_version"] == 1


@pytest.mark.parametrize("damage", ["missing", "empty", "partial", "wrong", None])
async def test_lost_ack_requires_the_complete_matching_version_and_selection(metrics, damage):
    draft = _open(metrics).json()
    _fail_set_target_once(metrics)
    with pytest.raises(RuntimeError):
        await _save(draft)
    _clear_read_caches()
    for changed in (None, {OTHER_ITEM: ITEM}):
        with pytest.raises(drafts.StaleRevision):
            await _save(draft, changed)
    if damage:
        records = copy.deepcopy(metrics.datasets.by_name[_name(2)])
        if damage == "missing":
            del metrics.datasets.by_name[_name(2)]
        elif damage == "wrong":
            metrics.datasets.by_name[_name(2)] = [metrics.datasets.by_name[_name(1)][0], *records[1:]]
        else:
            metrics.datasets.by_name[_name(2)] = records[:0 if damage == "empty" else 1]
        _clear_read_caches()
        with pytest.raises(drafts.DraftError):
            await _save(draft)
        assert metrics.drafts.rows[draft["draft_id"]]["base_version"] == 1
    else:
        assert (await _save(draft)).version == 2
    assert metrics.datasets.writes == [_name(2)]


async def test_later_source_edit_preserves_the_effective_calculation_and_explicit_clear(metrics):
    await _save(_open(metrics).json())
    draft = _open(metrics).json()
    edited = _edit(metrics, draft, 1, {"op": "edit", "question_id": ITEM, "expected_sources": []}).json()
    assert (await _save(edited, None)).version == 3
    row = next(r for r in _rows(metrics, 3) if r["item_id"] == ITEM)
    assert json.loads(row["correction_json"])["calculation"]["base_version"] == 1
    assert store.item_from_row(row).golden_route == metrics.original[1].golden_route
    assert metrics.datasets.by_name[_name(3)][0]["expectations"]["expected_sources"] == []


@pytest.mark.parametrize("lost_ack", [False, True])
async def test_clean_saved_draft_reoffers_only_its_new_base_and_needs_a_new_revision(metrics, lost_ack):
    draft = _open(metrics).json()
    edited = _edit(metrics, draft, 1, {"op": "edit", "question_id": ITEM, "expected_sources": []}).json()
    if lost_ack:
        _fail_set_target_once(metrics)
        with pytest.raises(RuntimeError):
            await _save(edited, None)
    saved = await _save(edited, None)
    assert saved.version == 2 and await _save(edited, None) == saved
    with pytest.raises(drafts.StaleRevision):
        await _save(edited)  # the same revision cannot authorize a different save
    _clear_read_caches()
    path = f"/question-sets/drafts/{draft['draft_id']}"
    clean = metrics.get(path, headers=OWNER).json()
    fresh = _open(metrics).json()
    assert clean["base_version"] == fresh["base_version"] == 2
    assert clean["questions"] == fresh["questions"]
    assert clean["questions"][0]["calculation_options"][0]["item_id"] == OTHER_ITEM
    assert "_calculation_pin" not in str(clean) and "_saved_calculation" not in str(clean)
    next_edit = _edit(metrics, clean, clean["revision"], {"op": "edit", "question_id": ITEM}).json()
    assert next_edit["questions"] == clean["questions"]
    result = await _save(next_edit)
    assert result.version == 3 and await _save(next_edit) == result
    assert metrics.datasets.writes == [_name(2), _name(3)]
    corrected = store.items_from_rows(_rows(metrics, 3))[ITEM]
    assert corrected.correction.calculation.base_version == 2 and corrected.correction.expected_sources == []
    assert corrected.golden_route == metrics.original[1].golden_route
    assert "calculation_options" not in metrics.get(path, headers=OWNER).text


async def test_calculation_alone_after_a_prose_save_needs_no_artificial_edit(metrics):
    original = _open(metrics).json()
    edited = _edit(metrics, original, 1, {"op": "edit", "question_id": ITEM, "expected_answer": "Net sales."}).json()
    assert (await _save(edited, None)).version == 2
    _clear_read_caches()
    fresh = _open(metrics).json()
    assert fresh["draft_id"] != original["draft_id"] and fresh["revision"] == 1
    assert fresh["base_version"] == 2
    saved = await _save(fresh)
    assert saved.version == 3 and await _save(fresh) == saved
    assert metrics.datasets.writes == [_name(2), _name(3)]
    item = store.items_from_rows(_rows(metrics, 3))[ITEM]
    assert item.correction.expected_answer == "Net sales."
    assert item.golden_route == metrics.original[1].golden_route


async def test_confirmed_measure_refreshes_other_eligible_choices_without_offering_a_chain(metrics):
    third = _metric("g-abcd0000abcd0004", "paid_revenue", 4100000)
    row = store.item_row(third, version=1, holdout=False, created_at=NOW)
    metrics.warehouse.insert("benchmark_items", **{**row, "created_at": NOW.isoformat()})
    metrics.datasets.by_name[_name(1)].append(store.dataset_record(third))
    draft = _open(metrics).json()
    saved = await _save(draft)
    clean = metrics.get(f"/question-sets/drafts/{draft['draft_id']}", headers=OWNER).json()
    assert clean["base_version"] == saved.version == 2
    assert clean["questions"] == _open(metrics).json()["questions"]
    options = {q["id"]: q.get("calculation_options", []) for q in clean["questions"]}
    assert [o["item_id"] for o in options[ITEM]] == [third.item_id]
    assert "net_revenue → paid_revenue" in options[ITEM][0]["label"]
    assert [o["item_id"] for o in options[third.item_id]] == [OTHER_ITEM]  # the confirmed target cannot be a source
    next_edit = _edit(metrics, clean, clean["revision"], {"op": "edit", "question_id": ITEM}).json()
    choice = {ITEM: third.item_id}
    assert (await _save(next_edit, choice)).version == 3
    assert (await _save(next_edit, choice)).version == 3
    with pytest.raises(drafts.StaleRevision):
        await _save(next_edit, CHOICE)
    assert metrics.datasets.writes == [_name(2), _name(3)]


@pytest.mark.parametrize("advance", [False, True])
async def test_delayed_duplicate_ack_cannot_rewind_the_draft_or_its_receipt(metrics, advance):
    draft = _open(metrics).json()
    acknowledge = metrics.drafts.set_target
    delayed, resume = asyncio.Event(), asyncio.Event()

    async def delay_once(*args):
        if not delayed.is_set():
            delayed.set()
            await resume.wait()
        return await acknowledge(*args)

    metrics.drafts.set_target = delay_once
    pending = asyncio.create_task(_save(draft))
    try:
        await asyncio.wait_for(delayed.wait(), timeout=5)
        winner = await _save(draft)
        assert winner.version == 2
        if advance:
            edited = _edit(metrics, draft, 1, {"op": "edit", "question_id": ITEM, "expected_sources": []}).json()
            winner = await _save(edited, None)
            assert winner.version == 3
        latest = await metrics.drafts.get(draft["draft_id"])
    finally:
        resume.set()
    if advance:
        with pytest.raises(drafts.StaleRevision):
            await pending
        assert await _save(edited, None) == winner
    else:
        assert await pending == winner
    assert await metrics.drafts.get(draft["draft_id"]) == latest
    assert metrics.datasets.writes == ([_name(2), _name(3)] if advance else [_name(2)])


async def test_lakebase_ack_guard_checks_target_base_and_revision_in_the_update(monkeypatch):
    # Exercise the actual UPDATE predicate with the same integer columns and numbered parameters.
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE drafts (draft_id TEXT, benchmark_id TEXT, base_version INT, saved_revision INT, "
               "revision INT, questions TEXT)")
    db.execute("INSERT INTO drafts VALUES ('draft', 'target', 2, 1, 3, 'original')")
    monkeypatch.setattr(drafts, "TABLE", "drafts")

    class Pool:
        @asynccontextmanager
        async def acquire(self):
            yield self

        async def execute(self, sql, *args):
            db.execute(re.sub(r"\$(\d+)", r"?\1", sql.replace("::jsonb", "")), args)

    store = drafts.LakebaseDraftStore(Pool())
    stale = {"questions": [{"id": "old"}]}
    current = {"questions": [{"id": "new"}]}
    for key, version, revision in [("other", 3, 3), ("target", 4, 3), ("target", 3, 2), ("target", 2, 1)]:
        await store.set_target("draft", key, version, revision, stale)
        assert db.execute("SELECT * FROM drafts").fetchone() == ("draft", "target", 2, 1, 3, "original")
    await store.set_target("draft", "target", 3, 3, current)
    await store.set_target("draft", "target", 2, 1, stale)
    assert db.execute("SELECT * FROM drafts").fetchone() == ("draft", "target", 3, 3, 3, json.dumps(current["questions"]))
    db.close()


async def test_unacknowledged_update_is_not_a_save_receipt(metrics, monkeypatch):
    draft = _open(metrics).json()

    async def no_match(*args):
        pass

    with monkeypatch.context() as patch:
        patch.setattr(metrics.drafts, "set_target", no_match)
        with pytest.raises(drafts.StaleRevision):
            await _save(draft)
    assert (await _save(draft)).version == 2
    assert metrics.datasets.writes == [_name(2)]


async def test_partial_success_is_not_acknowledged_or_used_to_offer_another_calculation(metrics, monkeypatch):
    draft = _open(metrics).json()
    edited = _edit(metrics, draft, 1, {"op": "edit", "question_id": ITEM, "expected_sources": []}).json()
    write = mlflow_uc.write_benchmark
    monkeypatch.setattr(mlflow_uc, "write_benchmark", lambda name, exp, records: write(name, exp, records[:1]))
    with pytest.raises(drafts.DraftError):
        await _save(edited, None)
    stored = await metrics.drafts.get(draft["draft_id"])
    assert stored["base_version"] == 1 and stored.get("saved_revision") is None


@pytest.mark.parametrize("version", [1, 2])
async def test_save_and_lost_ack_do_not_certify_a_cached_partial_version(metrics, version):
    draft = _open(metrics).json()
    edited = _edit(metrics, draft, 1, {"op": "edit", "question_id": ITEM, "expected_sources": []}).json()
    if version == 2:
        _fail_set_target_once(metrics)
        with pytest.raises(RuntimeError):
            await _save(edited, None)
    # A previously complete display read is not publication evidence for a write or a retry.
    assert len(metrics.get(f"/benchmarks/{KEY}/versions/{version}/items", headers=OWNER).json()) == 3
    metrics.datasets.by_name[_name(version)].pop()
    with pytest.raises(drafts.StaleRevision):
        await _save(edited, None)
    assert (await metrics.drafts.get(draft["draft_id"]))["base_version"] == 1
    assert metrics.datasets.writes == ([] if version == 1 else [_name(2)])


async def test_generation_carries_the_confirmation_but_cannot_introduce_one_as_fresh(metrics):
    await _save(_open(metrics).json())
    settings = load_settings()
    engine = Store(AppExecutor(settings), settings.catalog, settings.schema)
    confirmed = store.items_from_rows(_rows(metrics, 2))[ITEM]

    def generate(fresh):
        return store.store_version(engine, catalog=settings.catalog, schema=settings.schema, experiment_id="exp-1",
                                   scope_id=SCOPE, scope_version=confirmed.scope_version, version=3, fresh=fresh,
                                   retire={OTHER_ITEM: "rejected"}, rejected=set(), target=3, seed=0, share=0)

    forged = confirmed.model_copy(update={"item_id": "g-abcd0000abcd0004", "benchmark_version": 3})
    with pytest.raises(store.StoreError, match="calculation"):
        generate([forged])
    assert not _rows(metrics, 3)
    generate([])
    items = store.items_from_rows(_rows(metrics, 3))
    assert items[OTHER_ITEM].retired_reason == "rejected"
    assert items[ITEM].correction == confirmed.correction
    assert items[ITEM].golden_route == metrics.original[1].golden_route
