"""Lane Q26j (ADR-116 Q3; package/recommendation 1.10): an out-of-scope cause's fix names its
subject, never the question, and a fix on a domain goes to the domain's own Business owner, then its Technical
owner. With neither set the fix says so (the curators' privilege, MANAGE DOMAIN, is named by the reader's words);
an owner is never guessed. Synthetic names only."""

from __future__ import annotations

import pytest

from genie_one_eval.recommend import proposes_fix
from genie_one_eval.recommend.owners import DOMAIN_OWNERS_UNREADABLE, NO_DOMAIN_OWNER, FALLBACK_REASONS, Owners

from .test_wi_m2_10_recommend import AGENT, MV, build, d, q


class Domains:
    def __init__(self, business=(), technical=(), fail: bool = False):
        self.business, self.technical, self.fail = list(business), list(technical), fail

    def owners(self, tag_key: str) -> tuple[list[str], list[str]]:
        if self.fail:
            raise OSError("synthetic: the Domains API refused")
        return self.business, self.technical


class Curators:
    """A curators list the domain's fix must never fall back to (never a guess)."""

    def curators(self, domain: str) -> list[str]:
        return ["curator-guess"]


def owner_of(domains, target: str = "domain:finance") -> str:
    lookup = Owners(domain_owners=domains, curators=Curators())
    return lookup.owner_ref(d(category="out_of_scope_agent", asset=target, step=3, owner="domain_curator"), target)


def test_q26j_a_domains_fix_goes_to_its_business_owner_first():
    assert owner_of(Domains(business=["b-2", "b-1"], technical=["t-1"])) == "b-1, b-2"


def test_q26j_then_its_technical_owner():
    assert owner_of(Domains(technical=["t-1"])) == "t-1"


def test_q26j_with_neither_set_the_fix_says_so_never_a_guess():
    assert owner_of(Domains()) == f"platform_admin:{NO_DOMAIN_OWNER}"


@pytest.mark.parametrize("domains", [Domains(fail=True), None])
def test_q26j_an_unreadable_domain_list_says_so(domains):
    assert owner_of(domains) == f"platform_admin:{DOMAIN_OWNERS_UNREADABLE}"


def test_q26j_the_fallback_reasons_are_the_contracts():
    assert {NO_DOMAIN_OWNER, DOMAIN_OWNERS_UNREADABLE} <= set(FALLBACK_REASONS)


@pytest.mark.parametrize("category,step", [("out_of_scope_agent", 3), ("out_of_scope_source", 2)])
def test_q26j_an_out_of_scope_cause_with_no_asset_proposes_nothing(category, step):
    assert proposes_fix(d(category=category, asset=None, step=step, owner="domain_curator"), q()) is False


@pytest.mark.parametrize("category,step,asset,lever,action", [
    ("out_of_scope_agent", 3, "domain:finance", "domain", "assign_domain"),
    ("out_of_scope_agent", 3, f"agent:{AGENT}", "auto_optimize_seeds", "seed_benchmark"),
    ("out_of_scope_source", 2, f"metric_view:{MV}", "comment", "add_comment"),
    ("out_of_scope_source", 2, "domain:finance", "domain", "assign_domain"),
])
def test_q26j_an_out_of_scope_cause_takes_its_subjects_lever(category, step, asset, lever, action):
    owner = "agent_author" if lever == "auto_optimize_seeds" else "domain_curator"
    recs, refused = build([d(category=category, asset=asset, step=step, owner=owner)])
    assert refused == []
    [rec] = recs
    assert (rec.lever, rec.action, rec.target_ref) == (lever, action, asset)
    assert not rec.target_ref.startswith("question:")
