"""FX-1 (ADR-120 step 2): access is persona-aware both ways, and the shared GRANT/REVOKE generator writes both.

- Too little access: a persona's missing privilege names the persona's asking group, never
  ``<evaluation-identity>``; one GRANT per distinct group. The base identity keeps its placeholder.
- Too much access: a persona's stated access leak (persona_outcome ``access_leak``) is ``too_much_access`` on the asset
  its answer cited, and its fix is a drafted REVOKE for the owner that the app never runs.
"""

from __future__ import annotations

from genie_one_eval.attribution import rules
from genie_one_eval.contracts.diagnosis import Diagnosis
from genie_one_eval.contracts.fix_catalogue import rows_for
from genie_one_eval.contracts.score import Score
from genie_one_eval.recommend.artifact import LeverContext
from genie_one_eval.recommend.levers import access, revoke_sql


def _diagnosis(category: str, asset: str | None, persona: str | None = None) -> Diagnosis:
    d = Diagnosis(run_id="r1", question_id="q1", step=2, category=category, owner_role="platform_admin",
                  asset_ref=asset, reason="a reason", confidence="exact", provisional=True, inconsistent=False,
                  secondary=[])
    return d.as_persona(persona)


def _ctx(groups: dict[str, str] | None = None, eval_principal: str | None = None) -> LeverContext:
    return LeverContext(eval_principal=eval_principal, asking_groups=groups or {})


def test_a_persona_grant_names_its_asking_group():
    d = _diagnosis("hidden_from_identity", "table:main.finance.t", persona="analyst")
    art = access.build([d], "SELECT", _ctx({"analyst": "Finance Analysts"}))
    assert art.action == "grant_access"
    assert "GRANT SELECT ON TABLE main.finance.t TO `Finance Analysts`;" in art.content
    assert "<evaluation-identity>" not in art.content


def test_the_base_identity_keeps_its_placeholder_when_unknown():
    d = _diagnosis("hidden_from_identity", "table:main.finance.t")
    art = access.build(d, "SELECT", _ctx())
    assert "TO `<evaluation-identity>`;" in art.content


def test_a_persona_with_no_known_group_gets_the_asking_group_placeholder():
    d = _diagnosis("hidden_from_identity", "table:main.finance.t", persona="sales")
    art = access.build([d], "SELECT", _ctx({}))
    assert "TO `<asking-group>`;" in art.content
    assert "<evaluation-identity>" not in art.content


def test_one_grant_per_distinct_group_across_personas():
    a = _diagnosis("hidden_from_identity", "table:main.finance.t", persona="analyst")
    b = _diagnosis("hidden_from_identity", "table:main.finance.t", persona="auditor")
    c = _diagnosis("hidden_from_identity", "table:main.finance.t", persona="analyst")
    art = access.build([a, b, c], "SELECT", _ctx({"analyst": "Finance Analysts", "auditor": "Auditors"}))
    grants = [line for line in art.content.splitlines() if line.startswith("GRANT")]
    assert grants == ["GRANT SELECT ON TABLE main.finance.t TO `Finance Analysts`;",
                      "GRANT SELECT ON TABLE main.finance.t TO `Auditors`;"]
    assert access.valid(art.content)


def test_a_persona_grant_with_no_privilege_known_confirms_intent_naming_the_group():
    d = _diagnosis("hidden_from_identity", "table:main.finance.t", persona="analyst")
    art = access.build([d], None, _ctx({"analyst": "Finance Analysts"}))
    assert art.action == "confirm_intent"
    assert "the asking group `Finance Analysts`" in art.content


def test_too_much_access_drafts_a_revoke_for_the_persona_group():
    d = _diagnosis("too_much_access", "table:main.finance.t", persona="analyst")
    art = revoke_sql.build([d], _ctx({"analyst": "Finance Analysts"}))
    assert art.lever == "access_removal" and art.action == "revoke_access"
    assert "REVOKE SELECT ON TABLE main.finance.t FROM `Finance Analysts`;" in art.content
    assert revoke_sql.valid(art.content)
    assert not access.valid(art.content)  # a REVOKE is never a grant


def test_too_much_access_with_no_asset_names_no_asset():
    d = _diagnosis("too_much_access", None, persona="analyst")
    art = revoke_sql.build([d], _ctx({"analyst": "Finance Analysts"}))
    assert "REVOKE" not in art.content
    assert revoke_sql.valid(art.content)


def test_a_revoke_is_refused_as_anything_but_its_shape():
    assert not revoke_sql.valid("DROP TABLE main.finance.t;")
    assert not revoke_sql.valid("REVOKE ALL PRIVILEGES ON TABLE main.finance.t FROM `x`;")


def test_only_a_stated_access_leak_places_too_much_access():
    f = rules._Facts(question=None, obs=None, rows={}, metadata=None)

    def row(reason: str, outcome: str = "fail") -> Score:
        return Score(run_id="r1", question_id="q1", repeat=1, check_id="persona_outcome", outcome=outcome,
                     reason=reason, grader_kind="exact", grader_ref="exact.persona@1", evidence={}, persona="analyst")

    leak = rules._findings(f, row("access_leak"))
    assert [x.category for x in leak] == ["too_much_access"]
    assert leak[0].step == 2
    assert rules._findings(f, row("not_refused")) == []
    assert rules._findings(f, row("access_leak", outcome="pass")) == []


def test_the_catalogue_has_a_built_too_much_row_with_the_revoke_lever():
    rows = [r for r in rows_for("too_much_access", "table") if r.status == "built"]
    assert [(r.lever, r.action, r.owner_role) for r in rows] == [("access_removal", "revoke_access", "source_owner")]
