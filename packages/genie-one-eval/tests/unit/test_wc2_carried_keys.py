"""Wave C fix 2 (yield investigation cause 1): the default plan's pools kept a pattern key a live carried item already
holds (plan.py seen_keys started from the mandatory cells only; used_pattern_ids only sorted), so a later version
planned the same route again and the duplicate check set it aside (11 of 29 in the latest run). A pool candidate never
holds a pattern key a live item holds. The always-planned cells (scope-wide, cross, seeded) are planned regardless."""

from __future__ import annotations

from collections import Counter

from genie_one_eval.generate import plan as pl

from . import test_wi_m3g_04_plan as p4


def _asset_of(ref: str) -> dict:
    return next(a for a in p4.resolution()["assets"] if a["ref"] == ref)


def _pool_keys(ref: str) -> set:
    """The pattern keys of one asset's candidate cells (what its pool can hold)."""
    sem_of = {s.asset_ref: s for s in p4.semantics()}
    if ref not in sem_of:  # an agent asset has no semantics to plan from: no candidate pool
        return set()
    res = _asset_of(ref)
    cands = pl.candidate_cells(ref, res, sem_of[ref], None)
    return {pl.cell_pattern_key(c, res["certification"]["status"]) for c in cands} - {None}


def _pooled(result_cells: list[dict], always_ids: set) -> list[dict]:
    """The planned cells that came from a pool, not from the always-planned set (a total of 0 plans only those)."""
    return [c for c in result_cells if c["cell_id"] not in always_ids]


def _always_ids() -> set:
    return {c["cell_id"] for c in p4.default(total=0, benchmark_version=2).plan["cells"]}


def test_wc2_no_pooled_cell_holds_a_pattern_key_a_live_carried_item_holds():
    v1 = p4.default(total=12, benchmark_version=1).plan["cells"]
    ref = Counter(c["asset_ref"] for c in v1).most_common(1)[0][0]
    carried = _pool_keys(ref)
    v2 = p4.default(total=12, benchmark_version=2, used_pattern_ids=sorted(carried)).plan["cells"]
    res = _asset_of(ref)
    pooled = [c for c in _pooled(v2, _always_ids()) if c["asset_ref"] == ref]
    keys = {pl.cell_pattern_key(c, res["certification"]["status"]) for c in pooled}
    assert not (keys & carried)


def test_wc2_the_carried_keys_of_every_asset_are_excluded_from_its_pool():
    v1 = p4.default(total=12, benchmark_version=1).plan["cells"]
    refs = sorted({c["asset_ref"] for c in v1})
    used = sorted(set().union(*(_pool_keys(r) for r in refs)))
    v2 = p4.default(total=12, benchmark_version=2, used_pattern_ids=used).plan["cells"]
    keys = set()
    for c in _pooled(v2, _always_ids()):
        if c["asset_ref"] in refs and c["asset_ref"] in {a["ref"] for a in p4.resolution()["assets"]}:
            keys.add(pl.cell_pattern_key(c, _asset_of(c["asset_ref"])["certification"]["status"]))
    assert not ({k for k in keys if k is not None} & set(used))


def test_wc2_a_version_with_no_carried_keys_plans_as_before():
    v1 = p4.default(total=12, benchmark_version=1).plan["cells"]
    v2 = p4.default(total=12, benchmark_version=2, used_pattern_ids=[]).plan["cells"]
    assert len(v2) == len(v1)
