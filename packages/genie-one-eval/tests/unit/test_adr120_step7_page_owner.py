"""ADR-120 step 7: a Page with no visible owner falls back to the named privilege, MANAGE DISCOVER, with its
reason code (package/recommendation.yaml owner_fallback_reasons, 1.12). Synthetic data only."""

from __future__ import annotations

from genie_one_eval.recommend import owners as owners_mod


def test_the_page_fallback_reason_is_a_contract_reason_code():
    assert owners_mod.NO_MANAGE_DISCOVER_HOLDER == "no_manage_discover_holder"
    assert owners_mod.NO_MANAGE_DISCOVER_HOLDER in owners_mod.FALLBACK_REASONS


def test_a_page_fallback_is_the_platform_admin_fallback_with_its_reason():
    assert owners_mod.fallback(owners_mod.NO_MANAGE_DISCOVER_HOLDER) == "platform_admin:no_manage_discover_holder"
