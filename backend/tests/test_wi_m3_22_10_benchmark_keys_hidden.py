""" (api 1.70): a benchmark version's items for a caller who isn't an owner of the scope
: questions show, and each item's Means, Key and SQL are withheld, so the screen
reads them Hidden. X-G1E-Viewer-Is-Owner says which. Synthetic data only."""

from __future__ import annotations

from backend.tests._g1e_fakes import ADMIN, MEMBER, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_wi_m3g_19_reads import _seed_items

HEADER = "X-G1E-Viewer-Is-Owner"
PATH = f"/scopes/{SCOPE}/benchmarks/1/items"


def _withheld(item: dict) -> bool:
    turns = [t.get("golden_route") for t in item.get("turns") or [] if t.get("golden_route")]
    return (item["restatement"] == "" and (item["golden_route"] or {}).get("sql") is None
            and all(route.get("sql") is None for route in turns)
            and item["qualification"].get("key_at_generate") is None)


def test_wi_m3_22_10_a_non_owner_sees_the_questions_with_means_key_and_sql_withheld(rig):  # noqa: F811
    _seed_items(rig)
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")  # MEMBER's group: in the app, no owner
    response = rig.get(PATH, headers=MEMBER)
    assert response.status_code == 200, response.text
    assert response.headers[HEADER] == "false"
    items = response.json()
    assert items and all(item["question"] for item in items)
    assert all(_withheld(item) for item in items)
    for item in items:
        validate_against(contract("api/openapi.yaml"), "BenchmarkItem", item)


def test_wi_m3_22_10_an_owner_sees_every_item_whole(rig):  # noqa: F811
    _seed_items(rig)
    response = rig.get(PATH, headers=ADMIN)
    assert response.headers[HEADER] == "true"
    items = response.json()
    assert any(item["restatement"] for item in items)
    assert any((item["golden_route"] or {}).get("sql") for item in items)
