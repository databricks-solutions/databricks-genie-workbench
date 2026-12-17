"""Phase 1 read speed : the asset picker and the access check.

GET /scopes/assets issued seven warehouse statements and two SDK listings, one after another, on every
call (7.3 to 7.6 s on dev). Its independent reads now run at once, and a listing one caller already got
is served from a 60 s in-process cache keyed by the caller and every request parameter. A partial
listing (an unlisted kind, an unread enrichment) is never cached, and an exception stores nothing.

Phase 2 keeps each listing group's read, and each enrichment read, on its own: a group that
always fails is read again on every call while the others are served from the cache. Patterns' three
independent reads run at once.

The counts below are pinned so a regression shows as a count change, not only as a slower request.
"""

from __future__ import annotations

import json
import threading
import time

import pytest
from genie_one_eval.scope_ownership import Viewer

from backend.services import genie_one_eval_cache as read_cache
from backend.services import genie_one_eval_review as review
from backend.services import genie_one_eval_scopes as scopes
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import (  # noqa: F401
    MV,
    ORDERS,
    SCOPE,
    SECRET,
    rig,
    seed_identity_snapshot,
    snapshot_read_fails,
)
from backend.tests.test_wi_m3g_17_review import (
    MARGIN,
    REVENUE,
    ORDERS as ORDER_PATTERN,
    _decision_row,
    _decisions_table,
    _key,
    _row,
    _seed,
    _set_aside,
)
from backend.tests.test_wi_m3g_19_reads import SYSTEM
from backend.tests.test_wi_ux2_11_access_api import OWNER, _access, _setup


@pytest.fixture
def system(rig, monkeypatch):  # noqa: F811 - the picker's warehouse fake, with the lineage and count reads answered
    def rows(settings, sql, params):
        rows.seen.append((sql, dict(params)))
        if "system.access.table_lineage" in sql:
            if "table_lineage" in rows.fail:
                raise RuntimeError(SECRET)
            return [{"ref": "main.demo.orders", "queries": 3}]
        if "GROUP BY table_catalog" in sql:
            return [{"k": "main", "n": 3}]
        if "GROUP BY concat(table_catalog" in sql:
            return [{"k": "main.demo", "n": 3}]
        name = sql.split("FROM system.information_schema.", 1)[1].split()[0]
        if name in rows.fail:
            raise RuntimeError(SECRET)
        return [r for r in SYSTEM[name] if name != "tables" or r["table_type"] in params.values()]

    rows.seen, rows.fail = [], set()
    monkeypatch.setattr(scopes, "_system_rows", rows)
    return rows

# The unfiltered listing's reads: domains, tables, catalogs, schemas (four statements), then use_30d and
# the two child counts (three more). Plus the caller's Genie Agents (one SDK listing). Dashboards come from the
# evaluation identity's snapshot (uc 1.33), read from Delta as the app SP: no warehouse statement here, no caller call.
UNFILTERED_STATEMENTS = 7
# A second admin (the rig's admins are admins): a different caller, the same grants.
SECOND_ADMIN = {"X-Forwarded-Groups": "admins,users", "X-Forwarded-Email": "second-admin@example.com"}
UNFILTERED_USER_CALLS = ["GET /api/2.0/genie/spaces"]
_real_identity_view = scopes._identity_view  # captured before any test patches it


@pytest.fixture(autouse=True)
def _fresh_caches():
    read_cache.clear_all()
    yield
    read_cache.clear_all()


def test_w3_the_unfiltered_listing_issues_seven_statements_and_one_user_listing(rig, system):  # noqa: F811
    seed_identity_snapshot(rig)
    response = rig.get("/scopes/assets")
    assert response.status_code == 200, response.text
    assert len(system.seen) == UNFILTERED_STATEMENTS
    assert rig.user.calls == UNFILTERED_USER_CALLS


def test_w3_independent_asset_reads_run_at_once(rig, system, monkeypatch):  # noqa: F811
    inner = scopes._system_rows
    lock = threading.Lock()
    in_flight = peak = 0

    def slow(settings, sql, params):
        nonlocal in_flight, peak
        with lock:
            in_flight += 1
            peak = max(peak, in_flight)
        time.sleep(0.05)
        try:
            return inner(settings, sql, params)
        finally:
            with lock:
                in_flight -= 1

    monkeypatch.setattr(scopes, "_system_rows", slow)
    assert rig.get("/scopes/assets").status_code == 200
    assert peak >= 2  # before: 1, one statement after another


def test_w3_a_repeat_listing_by_the_same_caller_reads_nothing(rig, system):  # noqa: F811
    first = rig.get("/scopes/assets").json()
    statements, calls = len(system.seen), len(rig.user.calls)
    again = rig.get("/scopes/assets")
    assert again.status_code == 200 and again.json() == first
    assert (len(system.seen), len(rig.user.calls)) == (statements, calls)


def test_w3_another_caller_never_gets_the_first_callers_listing(rig, system):  # noqa: F811
    rig.get("/scopes/assets")
    statements = len(system.seen)
    rig.get("/scopes/assets", headers=SECOND_ADMIN)
    assert len(system.seen) == 2 * statements  # the second caller's reads ran in full
    assert rig.user.calls.count(UNFILTERED_USER_CALLS[0]) == 2


def test_w3_every_request_parameter_is_part_of_the_key(rig, system):  # noqa: F811
    rig.get("/scopes/assets")
    for params in ({"q": "fin"}, {"limit": 5}, {"kind": "table"}, {"under": "main"}):
        before = len(system.seen)
        assert rig.get("/scopes/assets", params=params).status_code == 200, params
        assert len(system.seen) > before, params  # a different read, not the cached listing


def test_w3_a_partial_listing_is_never_cached(rig, system, monkeypatch):  # noqa: F811
    seed_identity_snapshot(rig)
    attempts = snapshot_read_fails(rig, monkeypatch)
    first = rig.get("/scopes/assets")
    assert first.headers["X-G1E-Unlisted-Kinds"] == "dashboard"
    monkeypatch.setattr(scopes, "_identity_view", _real_identity_view)
    second = rig.get("/scopes/assets")
    assert attempts == ["snapshot"]
    assert "X-G1E-Unlisted-Kinds" not in second.headers
    assert any(o["kind"] == "dashboard" for o in second.json())


def test_w3_an_unread_enrichment_is_never_cached(rig, system):  # noqa: F811
    system.fail = {"table_lineage"}
    first = rig.get("/scopes/assets").json()
    assert all(o.get("use_30d") is None for o in first if o["kind"] in ("table", "view", "metric_view"))
    system.fail = set()
    second = rig.get("/scopes/assets").json()
    assert [o.get("use_30d") for o in second if o["kind"] == "table"] == [3]


def test_w3_a_failed_read_is_never_cached(rig, system):  # noqa: F811
    system.fail = {"tables"}
    assert rig.get("/scopes/assets", params={"kind": "table"}).status_code == 502
    system.fail = set()
    assert rig.get("/scopes/assets", params={"kind": "table"}).status_code == 200


def test_w3_a_listing_expires_after_the_ttl(rig, system, monkeypatch):  # noqa: F811
    clock = [1000.0]
    monkeypatch.setattr(scopes._ASSET_READS, "_clock", lambda: clock[0])
    rig.get("/scopes/assets")
    statements = len(system.seen)
    clock[0] += read_cache.READ_CACHE_TTL_S - 1
    rig.get("/scopes/assets")
    assert len(system.seen) == statements
    clock[0] += 2
    rig.get("/scopes/assets")
    assert len(system.seen) == 2 * statements


def test_w3_no_caller_means_no_cache(rig, system):  # noqa: F811
    settings = scopes.EvalSettings(enabled=True, group="", catalog="main", schema="g1e", job_id=None,
                                   warehouse_id="w")
    scopes.list_assets_by_kind(settings, None, None, 100)
    statements = len(system.seen)
    scopes.list_assets_by_kind(settings, None, None, 100)
    assert len(system.seen) == 2 * statements


# ── access (GET /scopes/{id}/access): cached per caller, scope and version ───────────

HELD = {("CATALOG", "main"): {"USE_CATALOG"}, ("SCHEMA", "main.demo"): {"USE_SCHEMA"},
        ("TABLE", MV): {"SELECT"}, ("TABLE", ORDERS): set()}


def _counter(rig, reads, owners_sql):
    """(grants reads, owners statements, warehouse statements) so far."""
    return lambda: (len(reads), len(owners_sql), len(rig.warehouse.statements))


def test_w3_a_repeat_access_check_by_the_same_caller_reads_only_the_scope_version(rig):  # noqa: F811
    reads, owners_sql = _setup(rig, held=HELD, owners={MV: "finance-owners", ORDERS: OWNER})
    counts = _counter(rig, reads, owners_sql)
    first, _ = _access(rig)
    before = counts()
    again, _ = _access(rig)
    assert again == first  # the same answer, checked_at included: it came from the cache
    # Only the version is read again (latest_row, one warehouse statement): no owners, no grants.
    assert tuple(a - b for a, b in zip(counts(), before)) == (0, 0, 1)


def test_w3_access_is_read_again_for_another_caller(rig):  # noqa: F811
    reads, owners_sql = _setup(rig, held=HELD, owners={MV: "finance-owners"})
    counts = _counter(rig, reads, owners_sql)
    _access(rig)
    before = counts()
    assert rig.get(f"/scopes/{SCOPE}/access", headers=SECOND_ADMIN).status_code == 200
    after = counts()
    assert after[0] > before[0] and after[1] > before[1]


def test_w3_a_new_scope_version_is_never_answered_from_the_old_one(rig):  # noqa: F811
    # A re-resolve updates version 1 in place, so its new resolution is a new answer.
    reads, owners_sql = _setup(rig, held=HELD, owners={MV: "finance-owners"})
    counts = _counter(rig, reads, owners_sql)
    first, _ = _access(rig)
    assert first["scope_version"] == 1
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200
    before = counts()
    second, _ = _access(rig)
    assert second["scope_version"] == 1
    assert counts()[1] > before[1]  # the owners were read again for the new resolution


def test_w3_an_access_check_with_a_failed_grant_read_is_never_cached(rig):  # noqa: F811
    reads, owners_sql = _setup(rig, held={**HELD, ("TABLE", MV): RuntimeError(SECRET)},
                               owners={MV: "finance-owners"})
    counts = _counter(rig, reads, owners_sql)
    assert rig.get(f"/scopes/{SCOPE}/access").status_code == 200
    before = counts()
    assert rig.get(f"/scopes/{SCOPE}/access").status_code == 200
    assert counts()[0] > before[0]  # the grants were read again


def test_w3_an_access_check_with_a_failed_owners_read_is_never_cached(rig):  # noqa: F811
    reads, owners_sql = _setup(rig, held=HELD, owners=RuntimeError(SECRET))
    counts = _counter(rig, reads, owners_sql)
    assert rig.get(f"/scopes/{SCOPE}/access").status_code == 200
    before = counts()
    assert rig.get(f"/scopes/{SCOPE}/access").status_code == 200
    assert counts()[1] > before[1]


def test_w3_an_access_check_expires_after_the_ttl(rig, monkeypatch):  # noqa: F811
    reads, owners_sql = _setup(rig, held=HELD, owners={MV: "finance-owners"})
    counts = _counter(rig, reads, owners_sql)
    clock = [1000.0]
    monkeypatch.setattr(scopes._ACCESS_READS, "_clock", lambda: clock[0])
    _access(rig)
    before = counts()
    clock[0] += read_cache.READ_CACHE_TTL_S + 1
    _access(rig)
    assert counts()[1] > before[1]


def test_w3_access_without_a_caller_is_never_cached(rig):  # noqa: F811
    reads, owners_sql = _setup(rig, held=HELD, owners={MV: "finance-owners"})
    counts = _counter(rig, reads, owners_sql)
    settings = load_settings()  # the rig's own: the warehouse fake answers only its schema
    scopes.get_access.__wrapped__(settings, SCOPE)
    before = counts()
    scopes.get_access.__wrapped__(settings, SCOPE)
    assert counts()[1] > before[1]


# ── patterns (GET /scopes/{id}/patterns): one read for every runnable member ───────

CHURN = "churn.rate:top_n"


def _legacy_runnable(raw: dict) -> bool:
    """The pre-phase-1 review._runnable, restated: the parity reference."""
    qualification = scopes._loads(raw["qualification_json"], "qualification_json")
    state = qualification.get("state") if isinstance(qualification, dict) else None
    retired = raw["retired_reason"]
    if state not in review.QUALIFICATION_STATES or (retired is not None and retired not in review.RETIRED_REASONS):
        raise scopes.StoredRowInvalid("benchmark_items: not a BenchmarkItem")
    return state in scopes.RUNNABLE_STATES and retired is None


def _legacy_list_patterns(settings, scope_id: str, benchmark_version: int | None):
    """The pre-phase-1 list_patterns, as it was: every row of the version parsed, one card per pattern from
    its lowest (holdout, item_id) item, item_count over the runnable rows. The parity reference for the
    card output, which must not change for the same data."""
    from genie_one_eval.store.ddl import BENCHMARK_ITEMS

    from backend.models import PatternCard, PatternList, SetAsideQuestion
    from backend.services import genie_one_eval_inventory as inventory

    scopes.latest_row(settings, scope_id)
    if benchmark_version is None:
        rows = store._rows_or_empty(
            settings, f"SELECT MAX(benchmark_version) AS benchmark_version FROM {settings.table('benchmark_items')} "
            f"WHERE scope_id = :scope_id AND {scopes._runnable_where()}", {"scope_id": scope_id})
        if not rows or rows[0]["benchmark_version"] is None:
            raise scopes.ScopeNotFound(scope_id)
        version = int(rows[0]["benchmark_version"])
    else:
        version = benchmark_version
    raw_rows = store._rows_or_empty(
        settings, f"SELECT {', '.join(scopes._columns(BENCHMARK_ITEMS))} FROM {settings.table('benchmark_items')} "
        "WHERE scope_id = :scope_id AND benchmark_version = CAST(:benchmark_version AS INT) ORDER BY item_id",
        {"scope_id": scope_id, "benchmark_version": version})
    if not raw_rows:
        raise scopes.ScopeNotFound(scope_id)
    groups: dict[str, list] = {}
    for raw in raw_rows:
        if _legacy_runnable(raw):
            item = scopes._item(raw)
            groups.setdefault(item.pattern_id, []).append(item)
    decisions = {p: entry.record for p, entry in review._decisions(settings, scope_id).items()} if groups else {}
    resolved = review._resolutions(settings, scope_id, {i.scope_version for g in groups.values() for i in g})
    cards = []
    for pattern_id in sorted(groups):
        items = groups[pattern_id]
        item = min(items, key=lambda i: (i.holdout, i.item_id))
        key = item.qualification.key_at_generate
        preview = key.model_copy(update={"rows_sample": key.rows_sample[:review.KEY_PREVIEW_ROWS]}) if key else None
        reasons, decision = review.approval_reasons(item), decisions.get(pattern_id)
        cards.append(PatternCard(
            pattern_id=pattern_id, question=item.question, restatement=item.restatement, key_preview=preview,
            expected_path=item.golden_route.accepted_sources if item.golden_route else [],
            item_count=len(items), key_strength=item.key_strength, decision=decision,
            expected_inventory=inventory.expected_inventory(item),
            section=review.section_of(reasons, decision), approval_reasons=reasons, checks=review.checks_of(item),
            domains=review.domains_of(item, resolved.get(item.scope_version, {})),
            cross_asset=review.cross_asset_of(item)))
    # api 1.63: every excluded, non-retired item by item_id, each read by full parse (the set aside's parity).
    set_aside = []
    for raw in raw_rows:
        item = scopes._item(raw)
        if item.qualification.state == "excluded" and item.retired_reason is None:
            set_aside.append(SetAsideQuestion(
                item_id=item.item_id, question=item.question, reason=item.qualification.reasons[0],
                assets=(assets := sorted({(r.ref, r.kind): r for r in item.golden_route.accepted_sources}.values(),
                                         key=lambda r: (r.ref, r.kind)) if item.golden_route else []),
                cross_asset=sum(1 for r in assets if r.kind in ("metric_view", "table", "view")) > 1))
    return PatternList(scope_id=scope_id, benchmark_version=version, patterns=cards, set_aside=set_aside)


def _seed_patterns(rig):  # noqa: F811
    """Four patterns over two versions: held-out items, an ambiguity test, excluded and retired items, a
    pattern held only by excluded items, a version-2 pattern, and decisions (one approve, one reject)."""
    rig.create()
    _seed(rig,
          _row(1, REVENUE, holdout=True),
          _row(2, REVENUE, question="Open revenue question?"),
          _row(3, REVENUE, state="excluded"),
          _row(4, REVENUE, retired="stale"),
          _row(5, MARGIN, state="ambiguity_test", holdout=True),  # an ambiguity test carries no key
          _row(6, MARGIN, holdout=True),
          _row(7, CHURN, key=_key(9)),
          _row(8, ORDER_PATTERN, state="excluded"),
          _row(9, ORDER_PATTERN, version=2),
          _row(10, REVENUE, version=2, holdout=True),
          _row(11, CHURN, version=2, state="excluded"))
    _decisions_table(rig, _decision_row(REVENUE, "approve"), _decision_row(MARGIN, "reject", reason="Not ours"))


@pytest.mark.parametrize("benchmark_version", [None, 1, 2])
def test_w3_the_cards_preserve_every_field_except_member_coverage_and_hidden_examples(rig, benchmark_version):  # noqa: F811
    _seed_patterns(rig)
    settings = load_settings()
    legacy = _legacy_list_patterns(settings, SCOPE, benchmark_version)
    current = review.list_patterns.__wrapped__(settings, SCOPE, benchmark_version, Viewer("owner", is_admin=True))
    # T4b: this fixture's legacy revenue approval has no coverage. The other two held-only
    # examples must never surface their old question, key or path, even to the owner.
    expected = []
    for card in legacy.patterns:
        waiting = card.item_count if card.pattern_id == REVENUE else 0
        hidden = card.pattern_id == MARGIN or (card.pattern_id == REVENUE and legacy.benchmark_version == 2)
        changes = {"waiting_count": waiting, "approval_blocked": bool(waiting and hidden)}
        if waiting:
            changes.update(section="needs_approval", decision=None)
        if hidden:
            changes.update(question="Held-out question", restatement="", key_preview=None,
                           expected_path=[], expected_inventory=[], checks=[])
        expected.append(card.model_copy(update=changes))
    assert current.model_dump_json() == legacy.model_copy(update={"patterns": expected}).model_dump_json()
    if benchmark_version == 1:
        # Runnable items only (held-out, ambiguity test: in; excluded, retired: out), by pattern_id.
        assert [(c.pattern_id, c.item_count) for c in current.patterns] == [(CHURN, 1), (MARGIN, 2), (REVENUE, 2)]
        assert current.patterns[2].question == "Open revenue question?"  # the open item beats the held-out one


@pytest.mark.parametrize("benchmark_version, rows_read, set_aside_rows", [
    # The newest version with a dataset is 2: two runnable members and one excluded item.
    (None, [2], [1]),
    # Version 1: all five runnable members in one statement; the two excluded items in one more.
    (1, [5], [2]),
])
def test_w3_the_patterns_read_is_five_statements_one_row_per_member_and_one_set_aside_read(
        rig, monkeypatch, benchmark_version, rows_read, set_aside_rows):  # noqa: F811
    _seed_patterns(rig)
    seen: list[tuple[str, int]] = []
    rows_or_empty = store._rows_or_empty

    def recording(settings, sql, params):
        got = rows_or_empty(settings, sql, params)
        seen.append((sql, len(got)))
        return got

    monkeypatch.setattr(store, "_rows_or_empty", recording)
    statements = len(rig.warehouse.statements)
    review.list_patterns.__wrapped__(load_settings(), SCOPE, benchmark_version, Viewer("reader"))
    # The scope, the cards (the newest version is found in the same statement), the decisions, the scope
    # version's stored resolution (the domains), and the set aside (api 1.63: only what the list shows, in one read).
    assert len(rig.warehouse.statements) - statements == 5
    card_reads = [n for sql, n in seen if "ROW_NUMBER()" in sql]
    set_aside_reads = [n for sql, n in seen if "reasons[0]" in sql]
    assert (card_reads, set_aside_reads) == (rows_read, set_aside_rows)


# ── the scopes list: the latest version of each scope, read in SQL ───────────────────

def _scope_row(scope_id, version, *, created_by="a@example.com", created_at="2026-11-01T09:00:00+00:00",
               resolved=False, plan_version=None):
    return {"scope_id": scope_id, "version": version, "definition_json": "{}",
            "resolved_assets_json": '{"assets": []}' if resolved else None, "readiness_json": None,
            "plan_json": None if plan_version is None else json.dumps({"plan_version": plan_version}),
            "created_by": created_by, "created_at": created_at}


def _seed_scopes(rig):  # noqa: F811
    """Three scopes, several versions each: a plan saved at version 1 only (the list's plan_version is the
    newest plan of any version), a resolution on the latest of one scope only, and a tie on created_at."""
    rig.warehouse.create_contract_tables("scopes")
    for row in (_scope_row("alpha", 1, plan_version=3),
                _scope_row("alpha", 2, created_by="b@example.com", created_at="2026-11-02T09:00:00+00:00",
                           resolved=True),
                _scope_row("alpha", 3, created_by="b@example.com", created_at="2026-11-03T09:00:00+00:00"),
                _scope_row("beta", 1, created_by="c@example.com", created_at="2026-11-05T09:00:00+00:00",
                           resolved=True, plan_version=1),
                _scope_row("beta", 2, created_by="c@example.com", created_at="2026-11-05T09:00:00+00:00",
                           resolved=True, plan_version=2),
                _scope_row("gamma", 1, created_at="2026-11-03T09:00:00+00:00")):
        rig.warehouse.insert("scopes", **row)


def _legacy_list_scopes(settings):
    """The pre-phase-1 list_scopes, as it was: every version of every scope read, the newest of each kept,
    plan_version the newest plan of any version. The parity reference for the list."""
    from backend.models import ScopeSummary

    rows = store._rows_or_empty(
        settings,
        "SELECT scope_id, version, created_by, created_at, resolved_assets_json IS NOT NULL AS resolved, "
        "CAST(get_json_object(plan_json, '$.plan_version') AS INT) AS plan_version "
        f"FROM {settings.table('scopes')}",
        {},
    )
    latest: dict[str, dict] = {}
    plans: dict[str, int] = {}
    for raw in rows:
        sid, version = raw["scope_id"], int(raw["version"])
        held = latest.get(sid)
        if held is not None and int(held["version"]) == version:
            raise scopes.StoredRowInvalid("scopes: two rows at one version")
        if held is None or version > int(held["version"]):
            latest[sid] = raw
        if raw["plan_version"] is not None:
            plans[sid] = max(plans.get(sid, 0), int(raw["plan_version"]))
    benchmarks = scopes._latest_benchmarks(settings)
    out = []
    for sid, raw in latest.items():
        out.append(ScopeSummary(
            scope_id=sid, version=int(raw["version"]), created_by=raw["created_by"],
            created_at=store.as_datetime(raw["created_at"]), resolved=bool(raw["resolved"]),
            plan_version=plans.get(sid), benchmark_version=benchmarks.get(sid)))
    out.sort(key=lambda s: (-s.created_at.timestamp(), s.scope_id))
    return out


def test_w3_the_scopes_list_is_byte_identical_to_the_pre_phase_1_read(rig):  # noqa: F811
    _seed_scopes(rig)
    settings = load_settings()
    legacy = _legacy_list_scopes(settings)
    current = scopes.list_scopes.__wrapped__(settings)
    assert [s.scope_id for s in current] == ["beta", "alpha", "gamma"]  # newest created first, a tie by id
    assert [s.model_dump_json() for s in current] == [s.model_dump_json() for s in legacy]
    alpha = next(s for s in current if s.scope_id == "alpha")
    assert (alpha.version, alpha.resolved, alpha.plan_version) == (3, False, 3)  # the plan is in version 1


def test_w3_the_scopes_list_reads_one_row_per_scope_in_five_statements(rig, monkeypatch):  # noqa: F811
    _seed_scopes(rig)
    seen: list[int] = []
    rows_or_empty = store._rows_or_empty

    def recording(settings, sql, params):
        got = rows_or_empty(settings, sql, params)
        if "FROM " + settings.table("scopes") in sql:
            seen.append(len(got))
        return got

    monkeypatch.setattr(store, "_rows_or_empty", recording)
    statements = len(rig.warehouse.statements)
    scopes.list_scopes.__wrapped__(load_settings())
    # The scopes, the newest benchmark, the newest resolution, every scope's newest run in one statement
    # And the active generates. No benchmark and no run here, so no item count and no scorecard.
    assert len(rig.warehouse.statements) - statements == 5
    # One row per scope; before: all six of its versions. Then one row per resolved scope (alpha and beta), its
    # newest resolved version.
    assert seen == [3, 2]


def _seed_scope_runs(rig, scope_ids):  # noqa: F811
    """Each scope at version 1 with a finished benchmark run and an older one before it (its baseline)."""
    for sid in scope_ids:
        rig.warehouse.insert("scopes", **_scope_row(sid, 1, resolved=True))
        for n, day in ((1, "01"), (2, "02")):
            run_id = f"run-{sid}-{n}"
            rig.warehouse.insert("runs", run_id=run_id, question_set_ref=f"main.demo.benchmark_{sid}__b1",
                                 status="succeeded", triggered_by="a@example.com", eval_identity="app", repeats=1,
                                 config_json="{}", started_at=f"2026-12-{day}T09:00:00+00:00",
                                 finished_at=f"2026-12-{day}T09:30:00+00:00",
                                 scope=sid, scope_id=sid, scope_version=1, benchmark_version=1)
            rig.warehouse.insert("questions", run_id=run_id, question_id="q-1", kind="target",
                                 question="What was net revenue?", expectations_json="{}")


def test_w3_the_scopes_list_reads_as_many_statements_for_twelve_scopes_as_for_three(rig):  # noqa: F811
    """Each scope's newest run, its scorecard and its baseline's are read for the whole list at once, so
    the list's statements don't grow with its scopes (no read per row)."""
    rig.warehouse.create_contract_tables("scopes", "runs", "questions")
    settings = load_settings()

    def statements_for_list() -> tuple[int, list]:
        before = len(rig.warehouse.statements)
        listed = scopes.list_scopes.__wrapped__(settings)
        return len(rig.warehouse.statements) - before, listed

    _seed_scope_runs(rig, [f"s{i:02d}" for i in range(3)])
    three, listed = statements_for_list()
    assert [s.latest_run.run_id for s in listed] == [f"run-s{i:02d}-2" for i in range(3)]
    _seed_scope_runs(rig, [f"s{i:02d}" for i in range(3, 12)])
    twelve, listed = statements_for_list()
    assert sorted(s.latest_run.run_id for s in listed) == [f"run-s{i:02d}-2" for i in range(12)]
    # The list's five above; the newest runs' summaries, read as one page of GET /runs is (its question counts,
    # scores, baselines and fixes); and the four scorecard reads of those runs and their baselines (JUDGE-1: no
    # calibrations read).
    assert (three, twelve) == (19, 19)


def test_w3_two_rows_at_one_version_are_still_502_on_the_list(rig):  # noqa: F811
    _seed_scopes(rig)
    rig.warehouse.insert("scopes", **_scope_row("alpha", 3))  # a second row at alpha's newest version
    response = rig.get("/scopes")
    assert (response.status_code, response.json()) == (502, {"detail": "Listing the scopes failed: ValueError"})


def test_w3_an_off_contract_item_that_is_no_representative_still_fails_the_read(rig):  # noqa: F811
    """Only the representative is parsed now, so the state and retired_reason checks run in SQL on every row."""
    _seed_patterns(rig)
    row = _row(30, REVENUE)  # a higher item_id than the representative, so no card's item
    qualification = json.loads(row["qualification_json"])
    qualification["state"] = SECRET
    _seed(rig, {**row, "qualification_json": json.dumps(qualification)})
    response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 1})
    assert (response.status_code, response.json()) == (502, {"detail": "Listing the patterns failed: ValueError"})
    assert SECRET not in response.text


def test_w3_a_version_with_only_excluded_items_still_lists_no_patterns(rig):  # noqa: F811
    _seed_patterns(rig)
    response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 3})
    assert (response.status_code, response.json()) == (404, {"detail": "Not Found"})
    _seed(rig, _row(20, CHURN, version=4, state="excluded"))
    response = rig.get(f"/scopes/{SCOPE}/patterns", params={"benchmark_version": 4})
    assert (response.status_code, response.json()) == (200, {
        "scope_id": SCOPE, "benchmark_version": 4, "patterns": [],
        "set_aside": [_set_aside(20, "Question 20 about net revenue?")]})


# ── phase 2: each group's read is kept on its own; a failing group is read again, the rest are not ──

_GROUP_MARKERS = {"catalogs": "FROM system.information_schema.catalogs",
                  "tables": "SELECT table_catalog, table_schema, table_name, table_type"}


@pytest.mark.parametrize("failing, side", [("dashboards", "snapshot"), ("catalogs", "system"), ("tables", "system")])
def test_p2_a_repeat_call_with_an_always_failing_group_reads_only_that_group(rig, system, monkeypatch,  # noqa: F811
                                                                             failing, side):
    seed_identity_snapshot(rig)
    if side == "snapshot":
        attempts = snapshot_read_fails(rig, monkeypatch)
    else:
        system.fail.add(failing)
    first = rig.get("/scopes/assets")
    assert first.status_code == 200 and "X-G1E-Unlisted-Kinds" in first.headers
    statements, calls = len(system.seen), len(rig.user.calls)
    before = len(attempts) if side == "snapshot" else 0
    again = rig.get("/scopes/assets")
    assert again.status_code == 200 and "X-G1E-Unlisted-Kinds" in again.headers
    new_sql = [sql for sql, _ in system.seen[statements:]]
    if side == "snapshot":
        assert len(attempts) - before == 1  # the failing group, read again
        assert new_sql == [] and rig.user.calls[calls:] == []  # zero reads for the rest, enrichment included
    else:
        assert len(new_sql) == 1 and _GROUP_MARKERS[failing] in new_sql[0]  # the failing group only
        assert rig.user.calls[calls:] == []  # zero SDK listings for the rest


def test_p2_a_failing_group_is_never_kept_and_is_kept_once_it_recovers(rig, system, monkeypatch):  # noqa: F811
    seed_identity_snapshot(rig)
    attempts = snapshot_read_fails(rig, monkeypatch)
    rig.get("/scopes/assets")
    rig.get("/scopes/assets")
    assert len(attempts) == 2  # read on each call, never kept
    reads = []

    def recovered_read(settings, principal):
        reads.append(principal)
        return _real_identity_view(settings, principal)

    monkeypatch.setattr(scopes, "_identity_view", recovered_read)
    recovered = rig.get("/scopes/assets")
    assert "X-G1E-Unlisted-Kinds" not in recovered.headers
    assert any(o["kind"] == "dashboard" for o in recovered.json())
    assert len(reads) == 1
    assert rig.get("/scopes/assets").status_code == 200
    assert len(reads) == 1  # now kept like the rest: the snapshot is not read again


def test_p2_the_patterns_reads_run_at_once(rig, monkeypatch):  # noqa: F811
    _seed_patterns(rig)
    inner = store._rows_or_empty
    lock = threading.Lock()
    in_flight = peak = 0

    def slow(settings, sql, params):
        nonlocal in_flight, peak
        with lock:
            in_flight += 1
            peak = max(peak, in_flight)
        time.sleep(0.05)
        try:
            return inner(settings, sql, params)
        finally:
            with lock:
                in_flight -= 1

    monkeypatch.setattr(store, "_rows_or_empty", slow)
    assert rig.get(f"/scopes/{SCOPE}/patterns").status_code == 200
    assert peak >= 2  # before: 1, the decisions, resolutions and set aside one after another


def test_p2_a_failing_set_aside_read_still_fails_the_whole_patterns_list_closed(rig, monkeypatch):  # noqa: F811
    _seed_patterns(rig)
    inner = store._rows_or_empty

    def failing(settings, sql, params):
        if "reasons[0]" in sql:
            raise RuntimeError(SECRET)
        return inner(settings, sql, params)

    monkeypatch.setattr(store, "_rows_or_empty", failing)
    response = rig.get(f"/scopes/{SCOPE}/patterns")
    assert response.status_code == 502
    assert SECRET not in response.text
