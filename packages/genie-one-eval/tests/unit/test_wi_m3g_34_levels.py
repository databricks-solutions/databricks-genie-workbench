"""F-141 (package/benchmark.yaml 1.19 §1): the answer-key level rules.

A key's level comes from its route kind and its asset's certification, never from a stored or forecast word
(the human's term 2, baae21a53). From F-141 step d (benchmark 1.20) the level is written itself, never an old word;
a stored word reads as its level by §1b's map and is never re-graded.
"""

import pytest

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.generate import levels as lv


@pytest.mark.parametrize("kind, cert, agreed, level", [
    ("metric_view", "certified", None, "certified"),
    ("metric_view", "none", None, "defined"),
    ("curated_sql", "none", None, "defined"),
    ("curated_sql", "certified", None, "defined"),
    ("corroborated_sql", "certified", True, "inferred"),
    ("corroborated_sql", "none", True, "inferred"),
    ("corroborated_sql", "unknown", True, "inferred"),
    ("corroborated_sql", "deprecated", True, "inferred"),
    ("corroborated_sql", "none", False, None),
    ("agent", "none", None, None),
])
def test_wi_m3g_34_a_keys_level_is_its_route_kind_and_certification(kind, cert, agreed, level):
    assert lv.route_level(kind, cert, agreed=agreed) == level


@pytest.mark.parametrize("kind", ["metric_view", "curated_sql"])
@pytest.mark.parametrize("cert", ["unknown", "deprecated"])
def test_wi_m3g_34_an_asset_whose_certification_is_unread_or_deprecated_is_never_built_or_curated(kind, cert):
    # Such an asset's cell is corroborated; asking for an owner's level for it is a caller error
    with pytest.raises(ValueError):
        lv.route_level(kind, cert)


@pytest.mark.parametrize("cert", ["certified", "deprecated", "none", "unknown"])
def test_wi_m3g_34_an_asset_is_built_by_the_view_only_when_its_certification_was_read(cert):
    assert lv.owner_defined(cert) is (cert in ("certified", "none"))


@pytest.mark.parametrize("cert, flags", [("deprecated", ["deprecated_asset"]), ("unknown", []), ("none", []),
                                         ("certified", [])])
def test_wi_m3g_34_a_deprecated_assets_corroborated_route_is_flagged(cert, flags):
    assert lv.route_flags("corroborated_sql", cert) == flags
    assert lv.route_flags("metric_view", "certified") == [] and lv.route_flags("agent", cert) == []


def test_wi_m3g_34_an_unknown_certification_is_refused_not_guessed():
    for bad in ("Certified", "", None, "uncertified"):
        with pytest.raises(ValueError):
            lv.route_level("metric_view", bad)
        with pytest.raises(ValueError):
            lv.owner_defined(bad)


@pytest.mark.parametrize("word, written", [
    ("governed", "certified"), ("trusted", "certified"), ("corroborated", "inferred"), ("certified", "certified"),
    ("defined", "defined"), ("inferred", "inferred"), ("routing", "routing"), ("draft", "draft"),
])
def test_wi_m3g_34_from_step_d_a_word_is_written_as_its_level_never_an_old_word(word, written):
    # benchmark 1.20: a forecast or stored word carried onto what the job writes becomes its level (section 1b)
    assert lv.written(word) == written and written in bm.WRITTEN_STRENGTHS


@pytest.mark.parametrize("word", ["Governed", "strong", "", None])
def test_wi_m3g_34_a_word_off_the_contract_is_never_written(word):
    with pytest.raises(ValueError):
        lv.written(word)


def test_wi_m3g_34_the_old_word_rule_is_gone():
    assert not hasattr(lv, "written_strength") and not hasattr(lv, "_OLD_WORD")


@pytest.mark.parametrize("stored, level", [("governed", "certified"), ("trusted", "certified"),
                                           ("corroborated", "inferred"), ("certified", "certified"),
                                           ("defined", "defined"), ("inferred", "inferred"), ("routing", None),
                                           ("draft", None)])
def test_wi_m3g_34_a_stored_word_reads_as_its_level_never_re_graded(stored, level):
    # Governed and trusted read as certified, corroborated as inferred
    assert lv.stored_level(stored) == level


@pytest.mark.parametrize("stored", ["Governed", "strong", "", None])
def test_wi_m3g_34_a_stored_word_off_the_contract_is_refused(stored):
    with pytest.raises(ValueError):
        lv.stored_level(stored)


def test_wi_m3g_34_a_carried_item_keeps_its_stored_row_never_re_graded():
    """A version from before the bump carries its items as stored (key_strength, route and key),
    whatever level a fresh route over the same asset would get now; only the version, holdout and retirement move."""
    from genie_one_eval.generate import store as gs

    from .test_wi_m3g_09_store import SEED, _item

    share = 0.2
    governed = _item(1)
    trusted = _item(2, key_strength="trusted")
    trusted["golden_route"].update(kind="curated_sql", curated={"source": "agent_benchmark", "ref": "agent-1/b-1"})
    corroborated = _item(3, key_strength="corroborated")
    corroborated["golden_route"].update(kind="corroborated_sql", asset_refs=[{"kind": "table", "ref": "main.demo.t"}],
                                        accepted_sources=[{"kind": "table", "ref": "main.demo.t"}],
                                        corroboration={"models": ["databricks-claude-sonnet-4-5", "databricks-gpt-5"],
                                                       "agreed": True})
    previous = [bm.BenchmarkItem.model_validate({**i, "holdout": gs.held_out(i["item_id"], SEED, share)})
                for i in (governed, trusted, corroborated)]
    items, _ = gs.build_version(version=2, scope_version=3, previous=previous, fresh=[], retire={}, rejected=frozenset(), target=3,
                                seed=SEED, share=share)
    moved = {"benchmark_version", "holdout", "retired_reason"}
    assert [i.model_dump(exclude=moved) for i in items] == [p.model_dump(exclude=moved) for p in previous]
    assert [(i.key_strength, lv.stored_level(i.key_strength)) for i in items] == [
        ("governed", "certified"), ("trusted", "certified"), ("corroborated", "inferred")]
