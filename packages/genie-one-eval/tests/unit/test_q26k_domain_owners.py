"""Lane Q26k (ADR-117 Accepted Q1; package/scope 1.37 resolution.domain_owners): the grade job names a domain fix's
recipient from the owners resolve recorded on the run's scope version, as the resolving person saw them; a version
with none recorded says the owners couldn't be read. Synthetic only."""

from __future__ import annotations

import json
from types import SimpleNamespace

from genie_one_eval import pipeline
from genie_one_eval.recommend.owners import StoredDomainOwners

RUN = "00000000-0000-4000-8000-0000000000e1"


def _services(resolution: dict, definition: dict | None = None):
    row = {"resolved_assets_json": json.dumps(resolution),
           "definition_json": json.dumps(definition or {"domains": [{"domain_id": None, "tag_key": "syn_finance",
                                                                     "name": "Finance"}]})}
    store = SimpleNamespace(get_run=lambda run_id: {"scope_id": "syn-scope", "scope_version": 2},
                            select=lambda table, **where: [row])
    return SimpleNamespace(store=store)


def test_q26k_the_job_reads_the_owners_resolve_recorded_on_the_resolution():
    owners = [{"tag_key": "syn_finance", "business_owner_ids": ["111"], "technical_owner_ids": ["333"]}]
    s = _services({"assets": [], "domain_owners": owners})
    assert StoredDomainOwners(pipeline._scope_domains(RUN, s)).owners("syn_finance") == (["111"], ["333"])


def test_q26k_a_version_resolved_before_records_none_so_its_owners_are_unreadable():
    s = _services({"assets": []})
    assert pipeline._scope_domains(RUN, s) == []
