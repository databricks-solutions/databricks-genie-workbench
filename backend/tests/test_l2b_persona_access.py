"""L2b step 4: a persona's question blocked by access reads that persona's role group's Access, not the run's base group.

The scope's Access for a named group comes from scopes.get_access_for_group (cached per group, the same read the scope
page makes). The run view's access_reader takes the question's persona: a persona's question is read against
personas.role_group_of(persona), a base question against the run's own group (eval_principal_name).
"""

from __future__ import annotations

import json

from backend.models import AskingGroupRef, AssetAccess, ScopeAccess
from backend.services import genie_one_eval_asking as asking
from backend.services import genie_one_eval_personas as personas
from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_scopes as scopes

RUN_GROUP = "finance-askers"  # synthetic: the run's asking group
PERSONA = "ops-persona"  # synthetic: a registered persona's id
PERSONA_GROUP = "ops-team"  # synthetic: that persona's role group
SCOPE = "persona-walk"
MV = "main.demo.mv_revenue"
NOW = "2026-12-10T00:00:00+00:00"


def _repeat(repeat, outcome, reason=None, denied=None):
    evidence = {"denied_assets": denied} if denied is not None else {}
    return {"check_id": "rows_match", "repeat": repeat, "outcome": outcome, "reason": reason,
            "evidence_json": json.dumps(evidence)}


def _access_for(group, *, missing: bool):
    """The Access result for ``group``: MV missing (its GRANT names the group) or readable."""
    from datetime import datetime

    now = datetime.fromisoformat(NOW)
    parts = scopes._parts(MV)
    lacks = ["SELECT"] if missing else []
    asset = AssetAccess(kind="metric_view", ref=MV, owner=None, owner_kind=None,
                        status="missing" if missing else "readable", missing=lacks,
                        grant_sql=scopes._grant_sql(parts, lacks, group) if missing else [], app_read=None)
    return ScopeAccess(scope_id=SCOPE, scope_version=1, identity="unknown", checked_at=now, assets=[asset],
                       asking_group=AskingGroupRef(name=group))


def _run(group=RUN_GROUP):
    return {"config_json": json.dumps({"question_set_ref": "main.genie_one_eval.benchmark_persona_walk__b1"}),
            "eval_principal_name": group}


def _wire(monkeypatch, reads, missing_for):
    """The scope resolves; a persona's role group is ``PERSONA_GROUP``; each group's Access is missing for the
    groups in ``missing_for`` and readable otherwise. Every read of a group is recorded in ``reads``."""
    monkeypatch.setattr(asking, "scope_of", lambda settings, ref: SCOPE)
    monkeypatch.setattr(personas, "role_group_of",
                        lambda settings, scope_id, persona_id: PERSONA_GROUP if persona_id == PERSONA else None)

    def get_access_for_group(settings, scope_id, group):
        reads.append(group)
        return _access_for(group, missing=group in missing_for)

    monkeypatch.setattr(scopes, "get_access_for_group", get_access_for_group)


def test_l2b_a_persona_question_is_blocked_by_its_own_groups_access(monkeypatch):
    """The run's group can read MV; the persona's group can't. The persona's denied repeats are blocked, with the
    GRANT to the persona's group, and the run's group is not the one read for that question."""
    reads: list[str] = []
    _wire(monkeypatch, reads, missing_for={PERSONA_GROUP})
    rows = [_repeat(1, "not_evaluable", "access_blocked", [MV]), _repeat(2, "not_evaluable", "access_blocked", [MV])]
    block = results.access_reader(None, _run())(rows, PERSONA)
    assert block is not None and block.asset == MV
    assert block.grant_sql == [f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{PERSONA_GROUP}`;"]
    assert reads == [PERSONA_GROUP]


def test_l2b_a_persona_whose_group_can_read_is_not_blocked_even_if_the_run_group_cannot(monkeypatch):
    reads: list[str] = []
    _wire(monkeypatch, reads, missing_for={RUN_GROUP})
    rows = [_repeat(1, "not_evaluable", "access_blocked", [MV])]
    assert results.access_reader(None, _run())(rows, PERSONA) is None
    assert reads == [PERSONA_GROUP]


def test_l2b_a_base_question_is_read_against_the_runs_group(monkeypatch):
    reads: list[str] = []
    _wire(monkeypatch, reads, missing_for={RUN_GROUP})
    rows = [_repeat(1, "not_evaluable", "access_blocked", [MV])]
    block = results.access_reader(None, _run())(rows, None)
    assert block is not None and block.grant_sql == [
        f"GRANT SELECT ON TABLE `main`.`demo`.`mv_revenue` TO `{RUN_GROUP}`;"]
    assert reads == [RUN_GROUP]


def test_l2b_a_question_with_no_denial_reads_no_access(monkeypatch):
    reads: list[str] = []
    _wire(monkeypatch, reads, missing_for={PERSONA_GROUP})
    assert results.access_reader(None, _run())([_repeat(1, "pass")], PERSONA) is None
    assert reads == []
