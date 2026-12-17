"""Contract tests: the set's two new package files, package/scope.yaml@1 and package/benchmark.yaml@1.

qa pins each at major 1 (the file's inline `consumers`). Their content tests land with the features that read them
(F-074 for scope, F-097 for benchmark); until then qa pins the version and the consumer list.

scope 1.2: the `codes` list is exhaustive, and gains three plan refusals (brief_invalid,
brief_call_failed, semantics_missing). qa's case reads the codes from the YAML alone, never from the engine's
`contracts/scope.py` CODES (that mirror and its emitted-codes test are ai-engineer's): each of the three is accepted
with its kind and `since`, and anything the list doesn't hold is refused.

scope 1.3 appends cell_id_invalid. The order rule is stated so a later append keeps it: the list
is append-only by version (the codes with no `since` first, then `since` never decreasing), and each pinned version's
codes are exactly its own block, in order.
"""

from __future__ import annotations

import pytest

from ._contracts import assert_pin, load_contract, parse_version

FILES = ["package/scope.yaml", "package/benchmark.yaml"]


@pytest.mark.parametrize("rel", FILES)
def test_pins_m3_package_v1(rel):
    doc = load_contract(rel)
    assert_pin(rel, doc)


@pytest.mark.parametrize("rel", FILES)
def test_qa_is_a_consumer_at_major_1(rel):
    consumers = load_contract(rel).get("consumers")
    assert isinstance(consumers, dict) and consumers.get("qa") == 1, f"{rel} consumers: {consumers}"


# --- scope 1.2: the refusal codes, a closed list read from the contract -------------------------------------------------
SCOPE = "package/scope.yaml"
KINDS = {"validation", "resolution_error", "asset_status", "excluded_reason", "plan_refusal", "generate_refusal",
         "cell_rule"}
# Each later minor's codes, as its CHANGELOG entry appends them, in order. A code's `since` is the minor that added it.
NEW_BY_VERSION = {
    "1.2": ["brief_invalid", "brief_call_failed", "semantics_missing"],
    "1.3": ["cell_id_invalid"],
}
NEW_CODES = [(version, code) for version, codes in NEW_BY_VERSION.items() for code in codes]


def _codes() -> list[dict]:
    codes = load_contract(SCOPE).get("codes")
    assert isinstance(codes, list) and codes, "scope.yaml has no codes list"
    return codes


def scope_code_accepted(code) -> bool:
    """qa's allow-list: exactly a `code` the contract lists, compared whole (no case-folding, no trimming)."""
    return isinstance(code, str) and code in {c["code"] for c in _codes()}


def test_scope_codes_are_a_closed_well_formed_list():
    codes = _codes()
    names = [c.get("code") for c in codes]
    assert len(names) == len(set(names)), f"a code is listed twice: {names}"
    for c in codes:
        assert isinstance(c.get("code"), str) and c["code"].isidentifier() and c["code"] == c["code"].lower(), c
        assert c.get("kind") in KINDS, f"{c.get('code')}: kind {c.get('kind')!r} isn't one of {sorted(KINDS)}"
        assert isinstance(c.get("line"), str) and c["line"].strip(), f"{c['code']}: no line"


@pytest.mark.parametrize("version,code", NEW_CODES, ids=[f"{v}-{c}" for v, c in NEW_CODES])
def test_scope_later_refusal_code_is_accepted(version, code):
    (entry,) = [c for c in _codes() if c["code"] == code]
    assert scope_code_accepted(code)
    assert entry["kind"] == "plan_refusal" and str(entry.get("since")) == version, entry


def test_scope_codes_are_appended_by_version():
    """Append-only by version, so it holds through later minors: every code with no `since` comes before every code with
    one, `since` never decreases down the list, and each pinned version's codes are exactly its block, in order."""
    codes = _codes()
    since = [None if c.get("since") is None else str(c["since"]) for c in codes]
    first_dated = next((i for i, s in enumerate(since) if s is not None), len(since))
    assert all(s is None for s in since[:first_dated]) and all(s is not None for s in since[first_dated:]), \
        f"a code with no since after a dated one: {[c['code'] for c in codes]}"
    dated = [parse_version(s) for s in since[first_dated:]]
    assert dated == sorted(dated), f"since decreases down the list: {since[first_dated:]}"
    for version, expected in NEW_BY_VERSION.items():
        assert [c["code"] for c in codes if str(c.get("since")) == version] == expected, version


@pytest.mark.parametrize("code", [
    "brief_timeout", "plan_refused", "semantics_unknown", "BRIEF_INVALID", "Brief_invalid", "brief-invalid",
    "brief_invalid ", " semantics_missing", "semantics_missing\n", "briefinvalid", "", None, 0, ["brief_invalid"],
], ids=repr)
def test_scope_code_not_in_the_list_is_refused(code):
    assert not scope_code_accepted(code)
