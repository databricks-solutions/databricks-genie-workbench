"""Run, Edit scope and Add owner are open to anyone with evaluation access;
the cost limit stays a workspace admin's. Pinned on the routes, for a member of GENIE_ONE_EVAL_GROUP who is neither a
workspace admin nor one of the scope's owners. Synthetic data only."""

from __future__ import annotations

from backend.tests._g1e_fakes import ADMIN, MEMBER, QS_DIR, g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scopes_rig import SCOPE, definition_input, rig  # noqa: F401 - a fixture

START = {"question_set_ref": f"{QS_DIR}/finance.yaml", "repeats": 2}


def _member(rig):  # noqa: F811
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    return rig


def test_oc2_a_member_who_isnt_an_owner_or_admin_can_start_a_run(g1e):  # noqa: F811
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    started = g1e.post("/runs", json=START, headers=MEMBER)
    assert started.status_code == 200, started.text


def test_oc2_a_member_can_edit_a_scope_someone_else_owns_and_add_an_owner(rig):  # noqa: F811
    member = _member(rig)
    assert member.create(owners=["user:dana@example.com"]).status_code == 201  # an admin's scope, owned by another
    edited = member.put(f"/scopes/{SCOPE}", headers=MEMBER, json={"definition": definition_input(
        name="Finance revenue, edited", owners=["user:dana@example.com", "user:lee@example.com"])})
    assert edited.status_code == 200, edited.text
    rows = member.scope_rows()
    assert rows[-1]["created_by"] == MEMBER["X-Forwarded-Email"]
    assert "user:lee@example.com" in rows[-1]["definition_json"]


def test_oc2_the_cost_limit_stays_an_admins(rig):  # noqa: F811
    member = _member(rig)
    assert member.create().status_code == 201
    raised = {"definition": {**definition_input(), "cost_cap": {"asks": 700, "model_calls": 2000}}}
    refused = member.put(f"/scopes/{SCOPE}", headers=MEMBER, json=raised)
    assert refused.status_code == 403
    assert refused.json() == {"detail": "Only a workspace admin can change a scope's caps."}
    assert member.put(f"/scopes/{SCOPE}", headers=ADMIN, json=raised).status_code == 200
