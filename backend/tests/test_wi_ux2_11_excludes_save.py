""" (1.7f's engine half; api 1.42, package/scope.yaml 1.9): a save may send excludes.

The save stores them as sent, a save without them stores none, and an entry listed twice is 422 naming
the second, so the picker's exclusions save instead of failing on an unknown field.
"""

from __future__ import annotations

import json

from backend.tests._g1e_fakes import g1e  # noqa: F401
from backend.tests._g1e_scopes_rig import SCOPE, definition_input, rig  # noqa: F401

ORDERS = {"kind": "table", "ref": "main.demo.orders"}


def test_wi_ux2_11_a_create_with_excludes_stores_them(rig):  # noqa: F811
    response = rig.create(excludes=[ORDERS])
    assert response.status_code == 201, response.text
    (row,) = rig.scope_rows()
    assert json.loads(row["definition_json"])["excludes"] == [ORDERS]


def test_wi_ux2_11_a_save_without_excludes_stores_none(rig):  # noqa: F811
    assert rig.create(excludes=[ORDERS]).status_code == 201
    response = rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input()})
    assert response.status_code == 200, response.text
    assert json.loads(rig.scope_rows()[1]["definition_json"])["excludes"] == []


def test_wi_ux2_11_an_exclude_listed_twice_is_422_naming_the_second(rig):  # noqa: F811
    response = rig.create(excludes=[ORDERS, ORDERS])
    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"] == ["body", "definition", "excludes[1]"]
    assert rig.scope_rows() == []


def test_wi_ux2_11_an_exclude_of_a_kind_never_resolved_is_422(rig):  # noqa: F811
    response = rig.create(excludes=[{"kind": "dashboard", "ref": "dash-1"}])
    assert response.status_code == 422
    assert rig.scope_rows() == []
