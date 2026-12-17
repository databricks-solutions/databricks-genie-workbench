"""Scope ownership and view-time redaction. Synthetic names only.

Sources 2 (domain owners) and 3 (the admin setting) are off here: source 2 by the interim rule
, source 3 because its table and routes have no contract yet. The Domains API,
table_tags and the setting are never read by these tests.
"""

from __future__ import annotations

import logging

import pytest

from genie_one_eval.scope_ownership import (
    REDACTED_TEXT,
    OwnerInputs,
    Viewer,
    may_see_unredacted,
    owners_at_view,
    redact_question,
    scope_owners,
)

OWNERS = ("user:ana@example.test", "group:fin-leads")


def _sources(owners):
    return {s.source: (s.state, s.reason) for s in owners.sources}


def test_wi_m3_22_2_union_counts_the_owners_list_and_the_creator_of_a_generated_benchmark():
    union = scope_owners(["user:ana@example.test"], "creator@example.test", generated=True)
    assert {(p.kind, p.name) for p in union.principals} == {
        ("user", "ana@example.test"),
        ("user", "creator@example.test"),
    }
    assert _sources(union)["owners_list"] == ("ok", None)
    assert _sources(union)["scope_creator"] == ("ok", None)


def test_wi_m3_22_2_the_creator_counts_only_for_a_generated_benchmark():
    curated = scope_owners(["group:fin-leads"], "creator@example.test", generated=False)
    assert {p.name for p in curated.principals} == {"fin-leads"}
    assert _sources(curated)["scope_creator"] == ("empty", None)


def test_wi_m3_22_9_the_domain_source_is_off_and_names_its_reason_and_nothing_else_is_read():
    owners = scope_owners(OWNERS, "creator@example.test", generated=False)
    assert _sources(owners)["domain_owners"] == ("out", "domains_scope_missing")
    # Lane Q26k (ADR-117 Q3): source 3, the Owners setting, is retired: no source for it at all
    assert "owner_setting" not in _sources(owners)
    assert {p.kind for p in owners.principals} == {"user", "group"}


def test_wi_m3_22_9_nothing_is_cached_each_view_reads_the_list_again():
    state = {"owners": ("user:ana@example.test",)}

    def read() -> OwnerInputs:
        return OwnerInputs(owners=state["owners"], creator=None, generated=False)

    first = owners_at_view(read)
    state["owners"] = ("user:ben@example.test",)
    second = owners_at_view(read)
    assert {p.name for p in first.principals} == {"ana@example.test"}
    assert {p.name for p in second.principals} == {"ben@example.test"}


def test_wi_m3_22_8_duplicate_domain_names_grant_nothing_while_the_domain_source_is_off():
    # Two domains named Finance with different tag keys: the name never reaches the owners.
    owners = scope_owners(["group:finance"], None, generated=False)
    assert {p.name for p in owners.principals} == {"finance"}
    assert _sources(owners)["domain_owners"][0] == "out"


def test_wi_m3_22_1_a_viewer_in_an_owner_group_sees_the_scope_unredacted():
    owners = scope_owners(OWNERS, None, generated=False)
    member = Viewer(user="ben@example.test", groups=frozenset({"fin-leads"}))
    assert may_see_unredacted(member, owners) is True
    outsider = Viewer(user="cy@example.test", groups=frozenset({"sales"}))
    assert may_see_unredacted(outsider, owners) is False


def test_wi_m3_22_6_an_entry_that_is_not_a_name_grants_nothing_and_only_admins_see_a_scope_with_no_owner():
    blank = scope_owners(["", "   ", None], None, generated=False)
    assert blank.principals == frozenset()
    assert _sources(blank)["owners_list"] == ("empty", None)
    assert may_see_unredacted(Viewer(user="cy@example.test"), blank) is False
    assert may_see_unredacted(Viewer(user="root@example.test", is_admin=True), blank) is True


def test_wi_m3_22_1_a_question_citing_an_asset_the_viewer_cannot_read_is_redacted_for_a_non_owner():
    readable = {"main.demo.orders"}
    result = redact_question(
        ["main.demo.orders", "main.demo.secret"],
        unredacted=False,
        can_read=lambda ref: ref in readable,
    )
    assert result.redacted is True
    assert result.unreadable == 1


def test_wi_m3_22_1_an_owner_sees_the_question_without_a_read_check():
    def boom(ref: str) -> bool:
        raise AssertionError("an owner's view reads no asset")

    result = redact_question(["main.demo.secret"], unredacted=True, can_read=boom)
    assert result.redacted is False and result.text is None


def test_wi_m3_22_3_the_redaction_text_never_names_the_asset():
    result = redact_question(["main.demo.secret_margin"], unredacted=False, can_read=lambda ref: False)
    assert result.text == REDACTED_TEXT == "cites an asset you can't read"
    assert "secret_margin" not in result.text
    assert "main.demo" not in result.text


def test_wi_m3_22_4_a_read_check_that_errors_or_times_out_redacts_and_logs_no_asset_name(caplog):
    def flaky(ref: str) -> bool:
        if ref == "main.demo.slow":
            raise TimeoutError("read timed out")
        return True

    with caplog.at_level(logging.DEBUG, logger="genie_one_eval.scope_ownership"):
        result = redact_question(["main.demo.slow"], unredacted=False, can_read=flaky)
        broken = redact_question(["main.demo.broken"], unredacted=False, can_read=lambda ref: 1 / 0)
    assert result.redacted is True and broken.redacted is True
    assert "main.demo" not in caplog.text
    assert "owner read check failed: timeout" in caplog.text
    assert "owner read check failed: error" in caplog.text


def test_wi_m3_22_4_a_read_check_that_is_not_exactly_true_is_unreadable():
    assert redact_question(["main.demo.x"], unredacted=False, can_read=lambda ref: "yes").redacted is True


@pytest.mark.parametrize("bad", [None, 0, ""])
def test_wi_m3_22_6_a_falsy_read_check_result_redacts(bad):
    assert redact_question(["main.demo.x"], unredacted=False, can_read=lambda ref: bad).redacted is True
