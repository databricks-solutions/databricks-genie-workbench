"""F-095 AC-WI-M3G-19.1: scopes are saved as append-only versions.

POST /scopes writes version 1 as the caller, PUT writes the next version and updates no row,
every JSON column is the engine contract model's dump with schema_version, and a definition
with no domain and no asset is 422 scope_empty naming the field. Caps: an omitted cost_cap
is the human's default (2,000 model calls, 500 asks), and only an admin sets another.
"""

from __future__ import annotations

import json

from genie_one_eval.contracts import scope as scope_contract

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import (  # noqa: F401
    ADMIN,
    MEMBER,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scopes_rig import (  # noqa: F401
    CALLER,
    MV,
    SCOPE,
    definition_input,
    rig,
)

MEMBER_EMAIL = MEMBER["X-Forwarded-Email"]


def _member_rig(rig):  # noqa: F811
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    return rig


def test_wi_m3g_19_create_writes_version_1_as_the_caller(rig):  # noqa: F811
    response = rig.create()
    assert response.status_code == 201, response.text
    assert response.json() == {"scope_id": SCOPE, "version": 1}
    (row,) = rig.scope_rows()
    assert (row["scope_id"], row["version"], row["created_by"]) == (SCOPE, 1, CALLER)
    assert row["resolved_assets_json"] is row["readiness_json"] is row["plan_json"] is None
    stored = json.loads(row["definition_json"])
    assert stored == scope_contract.parse_scope_definition(stored).model_dump(mode="json")
    assert stored["schema_version"] == 1 and stored["version"] == 1
    assert stored["scope_id"] == SCOPE and stored["created_by"] == CALLER
    assert stored["cost_cap"] == {"asks": 500, "model_calls": 2000}
    assert stored["asset_cap"] == 500


def test_wi_m3g_19_saving_again_writes_version_2_and_updates_no_row(rig):  # noqa: F811
    assert rig.create().status_code == 201
    before = rig.scope_rows()
    rig.warehouse.statements.clear()
    body = {"definition": {**definition_input(name="Finance revenue v2"),
                           "cost_cap": {"asks": 500, "model_calls": 2000}}}
    response = rig.put(f"/scopes/{SCOPE}", json=body)
    assert response.status_code == 200, response.text
    assert response.json() == {"scope_id": SCOPE, "version": 2}
    rows = rig.scope_rows()
    assert rows[0] == before[0]
    assert [r["version"] for r in rows] == [1, 2]
    assert json.loads(rows[1]["definition_json"])["name"] == "Finance revenue v2"
    assert json.loads(rows[1]["definition_json"])["version"] == 2
    assert not [s for s in rig.warehouse.statements if s.lstrip().upper().startswith(("UPDATE", "MERGE",
                                                                                       "DELETE"))]


def test_wi_m3g_19_a_definition_with_no_domain_and_no_asset_is_422_scope_empty(rig):  # noqa: F811
    response = rig.create(assets=[])
    assert response.status_code == 422
    assert response.json() == {
        "detail": "domains, assets: scope_empty: a scope needs at least one domain or asset",
        "code": "scope_empty", "field": "definition.domains, definition.assets"}
    assert rig.scope_rows() == []


def test_wi_m3g_19_a_save_that_empties_the_scope_is_422_and_writes_nothing(rig):  # noqa: F811
    assert rig.create().status_code == 201
    response = rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input(assets=[])})
    assert response.status_code == 422 and response.json()["code"] == "scope_empty"
    assert [r["version"] for r in rig.scope_rows()] == [1]


def test_wi_m3g_19_an_engine_refusal_is_a_validation_error_naming_the_field(rig):  # noqa: F811
    response = rig.create(user_timezone="Mars/Olympus_Mons")
    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"] == ["body", "definition", "user_timezone"]
    assert "Olympus" not in json.dumps(response.json())
    assert rig.scope_rows() == []


def test_wi_m3g_19_an_existing_scope_id_is_409_scope_exists(rig):  # noqa: F811
    assert rig.create().status_code == 201
    response = rig.create(name="Another")
    assert response.status_code == 409
    assert response.json() == {"detail": f"Scope {SCOPE} already exists", "code": "scope_exists"}
    assert len(rig.scope_rows()) == 1


def test_walk_w14_a_refused_create_writes_no_version_so_the_next_scope_starts_at_1(rig):  # noqa: F811
    """Walk W14: "Version 2" on a brand-new scope isn't the refused save's. The refusal writes nothing; the renamed
    scope's create is version 1. Lane M24j (uc 1.59): its first resolve stores the resolution on
    version 1 itself, so a brand-new scope is version 1."""
    assert rig.create().status_code == 201
    assert rig.create(name="Same name again").status_code == 409
    assert [(r["scope_id"], r["version"]) for r in rig.scope_rows()] == [(SCOPE, 1)]
    other = f"{SCOPE}-2"
    response = rig.create(other)
    assert response.status_code == 201 and response.json() == {"scope_id": other, "version": 1}
    resolved = rig.post(f"/scopes/{other}/resolve")
    assert resolved.status_code == 200, resolved.text
    assert resolved.json()["version"] == 1
    assert [r["version"] for r in rig.scope_rows() if r["scope_id"] == other] == [1]


def test_wi_m3g_19_a_concurrent_create_that_lost_is_409_scope_exists(rig):  # noqa: F811
    real = scopes.latest_row

    def first_read_sees_nothing(settings, scope_id):
        rig.warehouse.insert("scopes", scope_id=scope_id, version=1, definition_json="{}",
                             created_by="someone-else", created_at="2026-11-05T09:00:00+00:00")
        rig.monkeypatch.setattr(scopes, "latest_row", real)
        raise scopes.ScopeNotFound(scope_id)

    rig.warehouse.create_contract_tables("scopes")
    rig.monkeypatch.setattr(scopes, "latest_row", first_read_sees_nothing)
    response = rig.create()
    assert response.status_code == 409 and response.json()["code"] == "scope_exists"
    assert [row["created_by"] for row in rig.scope_rows()] == ["someone-else"]


def test_wi_m3g_19_a_save_whose_version_was_taken_is_502_and_adds_no_row(rig):  # noqa: F811
    assert rig.create().status_code == 201
    real = scopes.latest_row

    def stale(settings, scope_id):
        row = real(settings, scope_id)
        rig.warehouse.insert("scopes", scope_id=scope_id, version=2, definition_json="{}",
                             created_by="someone-else", created_at="2026-11-05T09:00:00+00:00")
        return row

    rig.monkeypatch.setattr(scopes, "latest_row", stale)
    response = rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input()})
    assert response.status_code == 502
    assert response.json() == {"detail": "Saving the scope failed: version_conflict"}
    assert [(r["version"], r["created_by"]) for r in rig.scope_rows()] == [
        (1, CALLER), (2, "someone-else")]


def test_wi_m3g_19_a_cost_cap_other_than_the_default_is_an_admins(rig):  # noqa: F811
    member = _member_rig(rig)
    body = {"scope_id": SCOPE, "definition": {**definition_input(),
                                              "cost_cap": {"asks": 9000, "model_calls": 2000}}}
    response = member.post("/scopes", headers=MEMBER, json=body)
    assert response.status_code == 403
    assert response.json() == {"detail": "Only a workspace admin can change a scope's caps."}
    assert rig.scope_rows() == []
    response = member.post("/scopes", headers=MEMBER, json={
        "scope_id": SCOPE, "definition": definition_input(asset_cap=501)})
    assert response.status_code == 403
    same = {"scope_id": SCOPE, "definition": {**definition_input(),
                                              "cost_cap": {"asks": 500, "model_calls": 2000}}}
    assert member.post("/scopes", headers=MEMBER, json=same).status_code == 201
    raised = {"definition": {**definition_input(), "cost_cap": {"asks": 700, "model_calls": 2000}}}
    assert member.put(f"/scopes/{SCOPE}", headers=MEMBER, json=raised).status_code == 403
    assert member.put(f"/scopes/{SCOPE}", headers=ADMIN, json=raised).status_code == 200
    kept = {"definition": {**definition_input(), "cost_cap": {"asks": 700, "model_calls": 2000}}}
    assert member.put(f"/scopes/{SCOPE}", headers=MEMBER, json=kept).status_code == 200
    rows = rig.scope_rows()
    assert [json.loads(r["definition_json"])["cost_cap"]["asks"] for r in rows] == [500, 700, 700]
    assert rows[-1]["created_by"] == MEMBER_EMAIL


def test_wi_m3g_19_a_save_that_omits_cost_cap_keeps_the_stored_one(rig):  # noqa: F811
    body = {"scope_id": SCOPE, "definition": {**definition_input(),
                                              "cost_cap": {"asks": 50, "model_calls": None}}}
    assert rig.post("/scopes", json=body).status_code == 201
    assert rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input()}).status_code == 200
    stored = json.loads(rig.scope_rows()[-1]["definition_json"])
    assert stored["cost_cap"] == {"asks": 50, "model_calls": None}


def test_wi_m3g_19_get_scope_reads_the_latest_or_the_asked_version(rig):  # noqa: F811
    assert rig.create().status_code == 201
    assert rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input(name="Two")}).status_code == 200
    latest = rig.get(f"/scopes/{SCOPE}")
    assert latest.status_code == 200
    body = latest.json()
    assert body["version"] == 2 and body["definition"]["name"] == "Two"
    assert body["resolution"] is body["readiness"] is body["plan"] is None
    validate_against(contract("api/openapi.yaml"), "Scope", body)
    first = rig.get(f"/scopes/{SCOPE}", params={"version": 1}).json()
    assert first["version"] == 1 and first["definition"]["name"] == "Finance revenue"
    assert rig.get(f"/scopes/{SCOPE}", params={"version": 3}).status_code == 404
    assert rig.get("/scopes/nope").status_code == 404


def test_wi_m3g_19_a_stored_row_that_disagrees_with_its_version_is_502(rig):  # noqa: F811
    assert rig.create().status_code == 201
    stored = json.loads(rig.scope_rows()[0]["definition_json"])
    rig.warehouse.insert("scopes", scope_id=SCOPE, version=2, definition_json=json.dumps(stored),
                         created_by=CALLER, created_at="2026-11-05T09:00:00+00:00")
    response = rig.get(f"/scopes/{SCOPE}")
    assert response.status_code == 502
    assert response.json() == {"detail": "Reading the scope failed: ValueError"}


def test_wi_m3g_19_list_scopes_gives_each_scopes_latest_version(rig):  # noqa: F811
    assert rig.get("/scopes").json() == []
    assert rig.create().status_code == 201
    assert rig.create("ops-costs").status_code == 201
    assert rig.put(f"/scopes/{SCOPE}", json={"definition": definition_input()}).status_code == 200
    body = rig.get("/scopes").json()
    assert {s["scope_id"]: (s["version"], s["resolved"], s["plan_version"], s["benchmark_version"])
            for s in body} == {SCOPE: (2, False, None, None), "ops-costs": (1, False, None, None)}
    for summary in body:
        validate_against(contract("api/openapi.yaml"), "ScopeSummary", summary)


def test_wi_m3g_19_the_stored_definition_is_the_engine_models_and_names_no_input_extra(rig):  # noqa: F811
    body = {"scope_id": SCOPE, "definition": {**definition_input(), "surprise": 1}}
    assert rig.post("/scopes", json=body).status_code == 422
    assert rig.create(assets=[{"kind": "metric_view", "ref": MV}, {"kind": "metric_view", "ref": MV}]
                      ).status_code == 422
