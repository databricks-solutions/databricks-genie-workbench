"""Generate refuses in the run start's own shape when no asking group is chosen (no_asking_group, a
MissingGrantsError with no missing grants), and its route declares that alternative. Synthetic data only."""

from __future__ import annotations

from backend.tests._g1e_fakes import ADMIN, g1e  # noqa: F401 - g1e is a fixture

SCOPE = "00000000-0000-4000-8000-0000000000f4"


def test_generate_with_no_group_and_no_default_is_409_no_asking_group(g1e):  # noqa: F811
    g1e.monkeypatch.delenv("G1E_DEFAULT_ASK_GROUP")
    response = g1e.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1}, headers=ADMIN)
    assert response.status_code == 409, response.text
    body = response.json()
    assert body["code"] == "no_asking_group" and body["missing_grants"] == []
    assert "Name one" in body["detail"] and "default asking group" in body["detail"]  # SU-1 (b)


def test_the_generate_route_declares_the_missing_grants_alternative_at_409():
    from backend.routers.genie_one_eval import router

    route = next(r for r in router.routes if getattr(r, "path", "").endswith("/scopes/{scope_id}/generate")
                 and "POST" in getattr(r, "methods", ()))
    model = route.responses[409]["model"]
    assert "MissingGrantsError" in repr(model) and "ScopeErrorResponse" in repr(model)
