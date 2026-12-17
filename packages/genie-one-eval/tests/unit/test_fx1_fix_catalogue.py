"""FX-1 (ADR-120 build step 1): the fix catalogue is one contract, and its Python mirror, the recommendation levers and the
templates all agree with it (contracts/package/fix_catalogue.yaml@1.0).

The catalogue is the one source: the mirror must equal the YAML row for row, every built row's lever is a built lever,
the recommendation contract's lever destinations and owner roles are the catalogue's, and each built template's lever
and action is a built row for its cause.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from genie_one_eval.contracts import fix_catalogue as cat
from genie_one_eval.contracts import recommendation as rec

from .contract_yaml import load_yaml

CONTRACT = Path(__file__).resolve().parents[4] / "contracts/package/fix_catalogue.yaml"
RECOMMENDATION = Path(__file__).resolve().parents[4] / "contracts/package/recommendation.yaml"


@pytest.fixture(scope="module")
def doc() -> dict:
    return load_yaml(CONTRACT)


def test_yaml_levers_equal_the_mirror(doc):
    mirror = [{"id": l.id, "destination": l.destination, "owner_role": l.owner_role, "status": l.status} for l in cat.LEVERS]
    assert doc["levers"] == mirror


def test_yaml_rows_equal_the_mirror(doc):
    assert [r["id"] for r in doc["rows"]] == [r.id for r in cat.ROWS]
    assert doc["rows"] == [r.as_dict() for r in cat.ROWS]


def test_row_ids_are_unique():
    ids = [r.id for r in cat.ROWS]
    assert len(ids) == len(set(ids))


def test_every_field_is_from_its_closed_set():
    lever_ids = {l.id for l in cat.LEVERS}
    for r in cat.ROWS:
        assert r.lever in lever_ids, r.id
        assert r.owner_role in cat.OWNER_ROLES, r.id
        assert r.applier in cat.APPLIERS, r.id
        assert r.firewall in cat.FIREWALLS, r.id
        assert r.status in cat.STATUSES, r.id
        assert r.layer is None or r.layer in cat.LAYERS, r.id
        assert r.sublayer is None or r.sublayer in cat.SUBLAYERS, r.id
        assert r.owner_privilege.strip(), r.id


def test_a_built_row_names_a_built_lever():
    built = {l.id for l in cat.LEVERS if l.status == "built"}
    for r in cat.ROWS:
        if r.status == "built":
            assert r.lever in built, r.id


def test_run_as_person_and_never_are_not_for_handoffs():
    # ADR-120 answer 1: a handoff is started by the agent's CAN_MANAGE holder, never by a cause, and the app never grants
    # or revokes as the service principal.
    for r in cat.ROWS:
        if r.applier == "handoff_gso":
            assert r.firewall == "gso_gate" or r.firewall == "agent_author", r.id
        if r.action == "revoke_access":
            assert r.applier != "run_as_person", r.id


def test_recommendation_levers_are_the_catalogues_built_levers():
    table = cat.lever_table()
    contract = load_yaml(RECOMMENDATION)
    by_id = {x["id"]: x for x in contract["levers"]}
    for lever in ("comment", "page", "domain", "access", "auto_optimize_seeds", "benchmark_fix"):
        assert by_id[lever]["destination"] == table[lever].destination, lever
        assert by_id[lever]["owner_role"] == table[lever].owner_role, lever
        assert rec.LEVER_DESTINATION[lever] == table[lever].destination, lever
        assert rec.LEVER_OWNER_ROLE[lever] == table[lever].owner_role, lever


def test_every_built_row_action_is_an_action_of_its_lever():
    for r in cat.ROWS:
        if r.status != "built" or r.lever not in rec.LEVERS:
            continue
        assert r.action in rec.LEVERS[r.lever][2], r.id


def test_each_template_cause_has_a_built_catalogue_row():
    # The (cause, ref kind) pairs the templates produce today: each is a built row, with the lever and action the
    # template emits (recommend/templates.py template()).
    cases = {
        ("missing_context", "table"): ("page", "create_page"),
        ("vague_context", "page"): ("page", "update_page"),
        ("conflicting_definitions", "page"): ("page", "consolidate_pages"),
        ("stale_context", "table"): ("comment", "extend_comment"),
        ("wrong_agent", "agent"): ("auto_optimize_seeds", "seed_benchmark"),
        ("benchmark_fix", "question"): ("benchmark_fix", "fix_reference"),
        ("hidden_from_identity", "table"): ("access", "grant_access"),
        ("uncertified_source", "table"): ("page", "point_to_certified"),  # FD-15's template, built
    }
    for (cause, kind), (lever, action) in cases.items():
        rows = cat.rows_for(cause, kind)
        assert any(r.status == "built" and r.lever == lever and r.action == action for r in rows), (cause, kind)


def test_catalogue_has_the_adr_kinds():
    # ADR-120 section 2: every fix kind the ADR lists is a row, built or designed.
    causes = {r.cause for r in cat.ROWS}
    for cause in ("missing_context", "out_of_scope_agent", "out_of_scope_source", "wrong_agent",
                  "wrong_query_in_agent", "hidden_from_identity", "too_much_access", "stale_context",
                  "vague_context", "conflicting_definitions", "benchmark_fix", "ambiguous_repeatable",
                  "deprecated_cited", "tool_not_used", "defined_term_cited"):
        assert cause in causes, cause
