"""A benchmark that covers more and changes each version (scope 1.27 the default plan, benchmark 1.34
§7 the held-out rotation and fresh share; AC-WI-M3G-29.1 to 29.5). Every test name contains ``wi_m3g_29``."""

import hashlib
import math
from collections import Counter
from pathlib import Path

from .contract_yaml import load_yaml

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.generate import plan as pl
from genie_one_eval.generate import store as gs

from . import test_wi_m3g_04_plan as p4
from . import test_wi_m3g_09_store as s9
from .test_wi_m3g_09_store import _item, _store, engine, mlf  # noqa: F401 -- fixtures

ROOT = Path(__file__).resolve().parents[4]
SEED = s9.SEED


def _order(seed, version, item_id, salt=None):
    """benchmark 1.34 §7's orders: the held-out order, or the rotation order when ``salt`` is ``rotate``."""
    text = f"{seed}:{version}:{item_id}" if salt is None else f"{seed}:{version}:{salt}:{item_id}"
    return hashlib.sha256(text.encode()).hexdigest()


def _asset(ref, kind="metric_view", cert="certified"):
    return {"ref": ref, "kind": kind, "status": "ok", "certification": {"status": cert}, "use_30d": 1}


def _view_semantics(ref="sales.rev"):
    dims = (p4.Field("region", "string"), p4.Field("product", "string"), p4.Field("channel", "string"),
            p4.Field("order_date", "date"), p4.Field("ship_date", "date"))
    return p4.AssetSemantics(ref, (p4.Field("net_revenue", "double"), p4.Field("orders", "long")), dims, dims[3:])


# --- AC-WI-M3G-29.1: the candidate grid ---------------------------------------------------------------
def test_wi_m3g_29_1_candidates_span_every_plain_dimension_grain_and_filtered_values():
    ref = "sales.rev"
    values = {ref: {"region": ["EMEA", "NA"], "channel": ["web", "store"]}}
    cells = pl.candidate_cells(ref, _asset(ref), _view_semantics(ref), values[ref])
    grouped = {d for c in cells for d in c["group_by"]}
    assert {"region", "product", "channel"} <= grouped  # every plain dimension (the time ones are named by their cells)
    assert {c["time_grain"] for c in cells if c["time_grain"] is not None} == set(bm.TIME_GRAINS)  # every grain
    filtered = [c for c in cells if c["filters"]]
    assert {f["dimension"] for c in filtered for f in c["filters"]} == {"region", "channel"}  # values, not a guess
    assert all(f["op"] == "eq" and len(f["values"]) == 1 and f["values"][0] in values[ref][f["dimension"]]
               for c in filtered for f in c["filters"])
    assert not any(pl.filtered_and_grouped(c, {ref: _view_semantics(ref)}) for c in cells)  # SPK-29
    assert pl.candidate_cells(ref, _asset(ref), _view_semantics(ref), values[ref]) == cells  # the same grid every call


# --- AC-WI-M3G-29.2: the next version's picks ---------------------------------------------------------
def test_wi_m3g_29_2_the_next_version_prefers_unused_concepts_keeps_the_allocation_and_is_seeded():
    sem = p4.semantics()
    # total 11 (scope 1.52): the retired persona cell held one of the 12 slots before, so 11 gives the same picks
    v1 = p4.default(total=11, benchmark_version=1).plan["cells"]
    ref = Counter(c["asset_ref"] for c in v1).most_common(1)[0][0]  # the asset with the most questions
    sem_of = {s.asset_ref: s for s in sem}
    res = next(a for a in p4.resolution()["assets"] if a["ref"] == ref)
    cell_key = lambda c: pl.cell_pattern_key(c, res["certification"]["status"])  # noqa: E731
    pool = {pl.cell_id(c): c for c in pl.candidate_cells(ref, res, sem_of[ref], None)}
    n_a = sum(1 for c in v1 if c["asset_ref"] == ref and c["cell_id"] in pool)  # the picks on this asset
    # A version holds one cell per pattern key (1.27b), so the asset's picks are n_a distinct concepts. The fixture makes
    # the seeded order alone pick a used concept: unused are the n_a concepts the SHA-256 order (scope, version 2, cell)
    # ranks LAST, so a planner that ignored usage would pick used concepts first and fail here.
    scope = p4.definition()["scope_id"]
    sha = lambda c: hashlib.sha256(f"{scope}:2:{pl.cell_id(c)}".encode()).hexdigest()  # noqa: E731
    seeded_first = sorted(pool.values(), key=sha)
    top = cell_key(seeded_first[0])  # the concept the seeded order alone would pick first: it must be used
    keys = {cell_key(c) for c in pool.values() if cell_key(c) is not None}
    unused: set = set()
    for c in sorted(pool.values(), key=sha, reverse=True):
        if len(unused) >= n_a:
            break
        if cell_key(c) is not None and cell_key(c) != top:
            unused.add(cell_key(c))
    assert len(unused) >= n_a and top in keys - unused, "the precondition: enough unused concepts, a used one first"
    used = sorted(keys - unused)
    assert cell_key(seeded_first[0]) in used  # the seeded order alone would pick a used concept first
    v2 = p4.default(total=11, benchmark_version=2, used_pattern_ids=used).plan["cells"]
    assert Counter(c["asset_ref"] for c in v2) == Counter(c["asset_ref"] for c in v1)  # head and tail unchanged
    assert [c for c in v2 if c.get("cross")] == [c for c in v1 if c.get("cross")]  # cross cells kept
    v2_pool = [c for c in v2 if c["asset_ref"] == ref and c["cell_id"] in pool]
    assert v2_pool and all(cell_key(pool[c["cell_id"]]) not in used for c in v2_pool)  # unused concepts first
    again = p4.default(total=11, benchmark_version=2, used_pattern_ids=used).plan["cells"]
    assert again == v2  # the same scope and benchmark version pick the same cells
    assert p4.default(total=11, benchmark_version=3, used_pattern_ids=used).plan["cells"] != v2  # seeded by the version


# --- scope 1.35: an asset's measures before its lookups ------------------------------
def test_wi_m3g_29_m24h_an_asset_with_measures_is_asked_about_them_before_any_lookup():
    """A walk on dev kept 4 of 7 questions as "list the distinct X": a tail asset's one question went to a lookup. With
    measures, the pick takes every measure cell first; a lookup only once they're used up, whatever the seed."""
    for version in (1, 2, 3, 4, 5):
        cells = p4.default(total=12, benchmark_version=version).plan["cells"]
        sem_of = {s.asset_ref: s for s in p4.semantics()}
        for ref in {c["asset_ref"] for c in cells}:
            sem = sem_of.get(ref)
            if sem is None or not sem.measures:
                continue
            res = next(a for a in p4.resolution()["assets"] if a["ref"] == ref)
            mine = [c for c in cells if c["asset_ref"] == ref and c["route_type"] in ("metric_view", "table_sql")]
            pool = pl.candidate_cells(ref, res, sem, None)
            measures_left = [c for c in pool if c["measure"] is not None and pl.cell_id(c) not in {m["cell_id"] for m in mine}]
            lookups = [c for c in mine if c["shape"] == "lookup" and c["measure"] is None and not c["filters"]]
            assert not lookups or not measures_left, (version, ref, [c["cell_id"] for c in lookups])


# --- AC-WI-M3G-29.3: one question per cell ------------------------------------------------------------
def test_wi_m3g_29_3_a_default_cell_targets_at_most_one_question_and_the_total_spreads_over_cells():
    cells = p4.default(benchmark_version=1).plan["cells"]
    assert all(c["target_count"] <= 1 for c in cells)  # the phraser writes one question per cell (phrase:one_per_cell 0)
    assert sum(c["target_count"] for c in cells) == len(cells) <= pl.DEFAULT_TOTAL  # 1.27b: the total is the plan's
    # 1.27b: a version plans at most one cell per pattern key (the gate's duplicate check keeps one item per pattern_id)
    certs = {a["ref"]: a["certification"]["status"] for a in p4.resolution()["assets"]}
    built = ("metric_view", "table_sql", "agent_handoff")  # the cells generate builds hold a pattern key
    keys = [pl.cell_pattern_key(c, certs[c["asset_ref"]]) for c in cells if c["route_type"] in built]
    assert len(keys) == len(set(keys))


# --- AC-WI-M3G-29.4: fresh items of a version -----------------------------------------------------------
def test_wi_m3g_29_4_a_version_with_unused_candidates_keeps_at_least_a_quarter_fresh(engine, mlf):
    _store(engine, mlf, fresh=[_item(n) for n in range(1, 11)], target=10)
    fresh = [_item(n) for n in (21, 22)]  # new concepts: no earlier version used them
    out = _store(engine, mlf, version=2, fresh=fresh, target=12)
    live = [i for i in out.items if i.retired_reason is None]
    fresh_ids = {f["item_id"] for f in fresh}
    assert len(live) == 8 and sum(i.item_id in fresh_ids for i in live) / len(live) >= bm.FRESH_SHARE
    assert sum(i.retired_reason == "rotated" for i in out.items) == 4  # 12 live, 2 fresh: 4 carried retired rotated


def test_wi_m3g_29_4_no_rotation_when_the_candidates_are_all_used(engine, mlf):
    _store(engine, mlf, fresh=[_item(n) for n in range(1, 11)], target=10)
    out = _store(engine, mlf, version=2, fresh=[_item(21, pattern_id="revenue.m1:comparison")], target=11)
    assert not any(i.retired_reason == "rotated" for i in out.items)


# --- AC-WI-M3G-29.5: the held-out rotation -----------------------------------------------------------------
def test_wi_m3g_29_5_the_held_out_slice_rotates_by_seed_and_released_items_never_return(engine, mlf):
    share = 0.5
    v1 = _store(engine, mlf, fresh=[_item(n) for n in range(1, 41)], target=40, share=share)
    held1 = [i.item_id for i in v1.items if i.holdout]
    assert held1 and set(held1) == {i.item_id for i in v1.items if gs.held_out(i.item_id, SEED, share)}  # first version
    keep = sorted(held1, key=lambda i: _order(SEED, 2, i))[: len(held1) // 2]  # half, by seed
    fresh2 = [_item(n) for n in range(41, 81)]
    v2 = _store(engine, mlf, version=2, fresh=fresh2, target=80, share=share)
    live2 = [i for i in v2.items if i.retired_reason is None]
    held2 = {i.item_id for i in live2 if i.holdout}
    assert len(held2) == math.floor(share * len(live2) + 0.5)  # the slice stays at its share
    assert set(keep) <= held2 and not (set(held1) - set(keep)) & held2  # half stay; the rest leave
    assert held2 - set(keep) and (held2 - set(keep)) <= {f["item_id"] for f in fresh2}  # the rest from new items
    released = set(held1) - set(keep)
    v3 = _store(engine, mlf, version=3, fresh=[_item(n) for n in range(81, 101)], target=100, share=share)
    assert not {i.item_id for i in v3.items if i.holdout} & released  # never held out again


def test_wi_m3g_29_5_a_held_out_item_that_retires_is_replaced_by_a_fresh_one(engine, mlf):
    share = 0.5
    v1 = _store(engine, mlf, fresh=[_item(n) for n in range(1, 41)], target=40, share=share)
    held1 = [i.item_id for i in v1.items if i.holdout]
    gone = sorted(held1, key=lambda i: _order(SEED, 2, i))[0]  # a kept one
    v2 = _store(engine, mlf, version=2, retire={gone: "stale"}, fresh=[_item(n) for n in range(41, 81)], target=80,
                share=share)
    live = [i for i in v2.items if i.retired_reason is None]
    assert sum(i.holdout for i in live) == math.floor(share * len(live) + 0.5)  # the slice keeps its size
    assert not next(i for i in v2.items if i.item_id == gone).holdout


def test_wi_m3g_29_fresh_share_is_the_contracts_proposed_value():
    doc = load_yaml(ROOT / "contracts" / "package" / "benchmark.yaml")
    assert bm.FRESH_SHARE == doc["fresh_share"] == 0.25
