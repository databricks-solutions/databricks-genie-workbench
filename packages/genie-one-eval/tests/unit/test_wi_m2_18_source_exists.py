"""Missing versus hidden. Synthetic catalogs only."""

from datetime import datetime, timezone

from genie_one_eval.contracts.observation import Citation, Observation
from genie_one_eval.contracts.question_set import Question
import pytest

from genie_one_eval.scorers.context import (
    FakeMetadataReader,
    MetadataAccessError,
    PageMeta,
    SlotContext,
    TableMeta,
)
from genie_one_eval.scorers.exists import source_exists

EVAL = "sp-eval-0001"
OTHER = "sp-other-0002"
REVENUE = "main.finance.revenue"
MV_CHURN = "main.finance.mv_churn"
PAGE_ID = "01234567-89ab-cdef-0123-456789abcdef"
DRAFT_ID = "fedcba98-7654-3210-fedc-ba9876543210"
FULL = frozenset({"USE_CATALOG", "USE_SCHEMA", "SELECT"})


def _obs(repeat=1, qid="q1", citations=(), status="completed"):
    return Observation(
        run_id="run-1",
        question_id=qid,
        repeat=repeat,
        identity=EVAL,
        status=status,
        asked_at=datetime(2026, 10, 30, tzinfo=timezone.utc),
        polls=1,
        citations=[Citation(kind=k, ref=r, label=r, url=f"https://h.example/{r}") for k, r in citations],
    )


def _q(sources=(), key_terms=()):
    return Question(
        id="q1",
        question="What was revenue last month?",
        expected_sources=[{"kind": k, "ref": r} for k, r in sources],
        key_terms=list(key_terms),
    )


def _grant_all(name, principal=EVAL, held=FULL):
    parts = name.split(".")
    return {
        (principal, parts[0]): held,
        (principal, ".".join(parts[:2])): held,
        (principal, name): held,
    }


def _ctx(reader, run_obs=(), principal=EVAL):
    return SlotContext(run_id="run-1", metadata=reader, eval_principal=principal, run_observations=tuple(run_obs))


def _one(scores):
    assert {s.check_id for s in scores} == {"source_exists"}
    assert {s.grader_ref for s in scores} == {"exact.source_exists@1"}
    assert {s.grader_kind for s in scores} == {"exact"}
    outcomes = {(s.outcome, s.reason) for s in scores}
    assert len(outcomes) == 1, outcomes
    return scores[0]


# --- AC-WI-M2-18.1 -------------------------------------------------------------------


def test_wi_m2_18_found_and_readable_gives_no_finding():
    reader = FakeMetadataReader(
        tables={REVENUE: TableMeta(REVENUE, "table")},
        pages={PAGE_ID: PageMeta(PAGE_ID, "Revenue definitions")},
        grants=_grant_all(REVENUE),
    )
    obs = [_obs(1), _obs(2)]
    scores = source_exists(_q([("table_or_metric_view", REVENUE), ("page", PAGE_ID)]), obs, _ctx(reader, obs))
    s = _one(scores)
    assert [x.repeat for x in scores] == [1, 2]
    assert s.outcome == "pass" and s.reason is None
    assert s.evidence["findings"] == []


def test_wi_m2_18_one_row_per_repeat_no_repeat_0_and_errored_repeat_is_repeat_error():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table")}, grants=_grant_all(REVENUE))
    obs = [_obs(2), _obs(1), _obs(3, status="error")]
    scores = source_exists(_q([("table_or_metric_view", REVENUE)]), obs, _ctx(reader, obs))
    assert [s.repeat for s in scores] == [1, 2, 3]
    assert [(s.outcome, s.reason) for s in scores] == [("pass", None), ("pass", None), ("not_evaluable", "repeat_error")]
    assert source_exists(_q([("table_or_metric_view", REVENUE)]), [], _ctx(reader)) == []


# --- AC-WI-M2-18.2 -------------------------------------------------------------------


def test_wi_m2_18_found_not_readable_is_hidden_with_missing_privilege():
    grants = _grant_all(REVENUE)
    grants[(EVAL, REVENUE)] = frozenset({"USE_CATALOG", "USE_SCHEMA"})  # no SELECT on the table
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table")}, grants=grants)
    obs = [_obs(1), _obs(2)]
    s = _one(source_exists(_q([("table_or_metric_view", REVENUE)]), obs, _ctx(reader, obs)))
    assert (s.outcome, s.reason) == ("fail", "hidden_from_identity")
    assert s.evidence["findings"] == [
        {"ref": REVENUE, "kind": "table", "outcome": "hidden_from_identity", "missing_privilege": "SELECT"}
    ]


def test_wi_m2_18_hidden_reports_the_first_missing_level():
    grants = {(EVAL, "main"): frozenset({"USE_CATALOG"})}  # nothing on the schema
    reader = FakeMetadataReader(tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view")}, grants=grants)
    s = _one(source_exists(_q([("table_or_metric_view", MV_CHURN)]), [_obs()], _ctx(reader)))
    assert s.evidence["findings"][0]["missing_privilege"] == "USE SCHEMA"
    assert s.evidence["findings"][0]["kind"] == "metric_view"


def test_wi_m2_18_not_found_is_missing_context():
    reader = FakeMetadataReader()
    s = _one(source_exists(_q([("table_or_metric_view", "main.finance.gone"), ("page", PAGE_ID)]), [_obs()], _ctx(reader)))
    assert (s.outcome, s.reason) == ("fail", "missing_context")
    assert s.evidence["findings"] == [
        {"ref": "main.finance.gone", "kind": "table_or_metric_view", "outcome": "missing_context"},
        {"ref": PAGE_ID, "kind": "page", "outcome": "missing_context"},
    ]


def test_wi_m2_18_hidden_beats_missing():
    grants = _grant_all(REVENUE, held=frozenset())  # nothing at all
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table")}, grants=grants)
    q = _q([("table_or_metric_view", "main.finance.gone"), ("table_or_metric_view", REVENUE)])
    s = _one(source_exists(q, [_obs()], _ctx(reader)))
    assert s.reason == "hidden_from_identity"
    assert [f["outcome"] for f in s.evidence["findings"]] == ["missing_context", "hidden_from_identity"]
    assert s.evidence["findings"][1]["missing_privilege"] == "USE CATALOG"


def test_wi_m2_18_agent_and_snippet_sources_are_skipped():
    reader = FakeMetadataReader()
    q = _q([("agent", "0123456789abcdef0123456789abcdef"), ("snippet", "s1")])
    s = _one(source_exists(q, [_obs()], _ctx(reader)))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_expected_sources")
    assert reader.calls == []


# --- AC-WI-M2-18.3 -------------------------------------------------------------------


def test_wi_m2_18_key_term_found_in_another_questions_citation_metric_view_name():
    reader = FakeMetadataReader(tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view")}, grants=_grant_all(MV_CHURN))
    elsewhere = _obs(1, qid="q9", citations=[("table_or_metric_view", MV_CHURN)])
    obs = [_obs(1)]
    s = _one(source_exists(_q(key_terms=["CHURN"]), obs, _ctx(reader, [elsewhere, *obs])))
    assert s.outcome == "pass", s.evidence
    assert ("table", MV_CHURN) in reader.calls


def test_wi_m2_18_key_term_in_table_comment_and_page_text():
    reader = FakeMetadataReader(
        tables={REVENUE: TableMeta(REVENUE, "table", comment="Net Recognized Revenue by month")},
        pages={PAGE_ID: PageMeta(PAGE_ID, "Glossary", text="ARR means annual recurring revenue")},
        grants=_grant_all(REVENUE),
    )
    run = [_obs(1, qid="q7", citations=[("table_or_metric_view", REVENUE), ("page", PAGE_ID)])]
    s = _one(source_exists(_q(key_terms=["net recognized", "arr"]), [_obs()], _ctx(reader, run)))
    assert s.outcome == "pass", s.evidence


def test_wi_m2_18_table_name_alone_does_not_mention_a_term():
    # The name counts for a metric view only; a plain table must mention it in its comment.
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table")}, grants=_grant_all(REVENUE))
    run = [_obs(citations=[("table_or_metric_view", REVENUE)])]
    s = _one(source_exists(_q(key_terms=["revenue"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "missing_context")


def test_wi_m2_18_key_term_nobody_mentions_is_missing_context_for_that_term():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table", comment="revenue")}, grants=_grant_all(REVENUE))
    run = [_obs(citations=[("table_or_metric_view", REVENUE)])]
    s = _one(source_exists(_q(key_terms=["revenue", "bookings"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "missing_context")
    assert s.evidence["findings"] == [{"ref": "bookings", "kind": "key_term", "outcome": "missing_context", "term": "bookings"}]


def test_wi_m2_18_draft_page_never_counts_as_context():
    reader = FakeMetadataReader(
        pages={
            DRAFT_ID: PageMeta(DRAFT_ID, "Bookings definition", text="bookings", draft=True),
            PAGE_ID: PageMeta(PAGE_ID, "Draft expected", draft=True),
        }
    )
    run = [_obs(citations=[("page", DRAFT_ID)])]
    # as a key-term candidate, the draft doesn't mention the term
    s = _one(source_exists(_q(key_terms=["bookings"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "missing_context")
    assert s.evidence["findings"] == [{"ref": "bookings", "kind": "key_term", "outcome": "missing_context", "term": "bookings"}]
    assert s.evidence["checked"] == [{"term": "bookings", "mentioned_by": []}]
    # as an expected source, a found draft is missing, not present
    s = _one(source_exists(_q([("page", PAGE_ID)]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "missing_context")
    assert s.evidence["findings"] == [{"ref": PAGE_ID, "kind": "page", "outcome": "missing_context"}]


def test_wi_m2_18_key_term_asset_not_readable_is_hidden_with_term():
    grants = _grant_all(MV_CHURN)
    grants[(EVAL, MV_CHURN)] = frozenset()
    reader = FakeMetadataReader(tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view")}, grants=grants)
    run = [_obs(citations=[("table_or_metric_view", MV_CHURN)])]
    s = _one(source_exists(_q(key_terms=["churn"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "hidden_from_identity")
    assert s.evidence["findings"] == [
        {"ref": MV_CHURN, "kind": "metric_view", "outcome": "hidden_from_identity", "missing_privilege": "SELECT", "term": "churn"}
    ]


@pytest.mark.parametrize(
    "term, meta, mentions",
    [
        # Review r1 #5: a substring of an unrelated word never defines a term.
        ("ARR", TableMeta(REVENUE, "table", "Carriage fees for parcels"), False),
        ("ARR", TableMeta(REVENUE, "table", "ARR by month, net of churn"), True),
        ("arr", TableMeta(REVENUE, "table", "Annual recurring revenue (ARR)."), True),  # case-insensitive
        ("churn", TableMeta(REVENUE, "table", "Churned accounts"), False),
        ("net revenue", TableMeta(REVENUE, "table", "Net-revenue after refunds"), True),
        ("net revenue", TableMeta(REVENUE, "table", "Network revenue"), False),
        ("churn", TableMeta("main.finance.mv_churn", "metric_view"), True),
        ("net revenue", TableMeta("main.finance.mv_net_revenue", "metric_view"), True),
        ("arr", TableMeta("main.finance.mv_carriage", "metric_view"), False),
        ("finance", TableMeta("main.finance.mv_churn", "metric_view"), False),  # the schema isn't the name
        ("churn", TableMeta("main.finance.churn_v2", "table"), False),  # a table's name doesn't define a term
        ("ARR", PageMeta(PAGE_ID, "Carriage policy", "Parcels carried overnight"), False),
        ("ARR", PageMeta(PAGE_ID, "Metrics glossary", "ARR: annual recurring revenue"), True),
    ],
)
def test_wi_m2_18_terms_match_as_whole_words_and_name_parts(term, meta, mentions):
    from genie_one_eval.scorers.exists import _mentions

    assert _mentions(meta, term) is mentions


def test_wi_m2_18_a_term_only_inside_another_word_is_missing_context():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table", "Carriage fees for parcels")},
                                grants=_grant_all(REVENUE))
    run = [_obs(citations=[("table_or_metric_view", REVENUE)])]
    s = _one(source_exists(_q(key_terms=["ARR"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "missing_context")
    assert s.evidence["findings"] == [{"ref": "ARR", "kind": "key_term", "outcome": "missing_context", "term": "ARR"}]


def test_wi_m2_18_one_readable_definition_satisfies_the_term():
    # The term is defined twice: a hidden metric view and a readable table comment. The identity
    # can see a definition, so nothing is hidden from it.
    grants = {**_grant_all(MV_CHURN), **_grant_all(REVENUE)}
    grants[(EVAL, MV_CHURN)] = frozenset()
    reader = FakeMetadataReader(
        tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view"), REVENUE: TableMeta(REVENUE, "table", "Monthly churn by plan")},
        grants=grants,
    )
    run = [_obs(citations=[("table_or_metric_view", MV_CHURN), ("table_or_metric_view", REVENUE)])]
    s = _one(source_exists(_q(key_terms=["churn"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason, s.evidence["findings"]) == ("pass", None, [])


# --- AC-WI-M2-18.4 -------------------------------------------------------------------


def _assert_no_access(s, grant_id, obj):
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")
    assert s.evidence["access_request"] == {"grant_id": grant_id, "object": obj}
    assert "findings" not in s.evidence


def test_wi_m2_18_no_browse_is_no_metadata_access_with_request():
    reader = FakeMetadataReader(no_browse=True)
    q = _q([("table_or_metric_view", REVENUE)], key_terms=["churn"])
    s = _one(source_exists(q, [_obs(1), _obs(2)], _ctx(reader)))
    _assert_no_access(s, "app_sp.scope_catalog.browse", REVENUE)


def test_wi_m2_18_no_browse_on_a_key_term_candidate_hides_missing_findings():
    # The expected source would be Missing, but a later lookup can't look: no finding at all.
    run = [_obs(citations=[("page", PAGE_ID)])]

    class Refusing(FakeMetadataReader):
        def page(self, page_id):
            self.calls.append(("page", page_id))
            raise MetadataAccessError("app_sp.scope_catalog.browse", f"page:{page_id}")

    reader = Refusing()
    s = _one(source_exists(_q([("table_or_metric_view", "main.finance.gone")], key_terms=["x"]), run, _ctx(reader, run)))
    _assert_no_access(s, "app_sp.scope_catalog.browse", f"page:{PAGE_ID}")


def test_wi_m2_18_refused_effective_permissions_is_no_metadata_access_not_hidden():
    reader = FakeMetadataReader(
        tables={REVENUE: TableMeta(REVENUE, "table")}, grants={}, refuse_privileges=True
    )
    q = _q([("table_or_metric_view", "main.finance.gone"), ("table_or_metric_view", REVENUE)])
    s = _one(source_exists(q, [_obs()], _ctx(reader)))
    _assert_no_access(s, "app_sp.effective_permissions.read_metadata", "main")


# --- AC-WI-M2-18.4: a Page the reader has no way to read isn't a refusal --------------


def _assert_unreadable(s, unreadable):
    assert (s.outcome, s.reason) == ("not_evaluable", "source_text_unreadable")
    assert s.evidence.get("unreadable") == unreadable
    assert "access_request" not in s.evidence and "findings" not in s.evidence


def test_wi_m2_18_an_unreadable_expected_page_is_not_evaluable_without_an_access_request():
    reader = FakeMetadataReader(unreadable_pages=True)
    s = _one(source_exists(_q([("page", PAGE_ID)]), [_obs(1), _obs(2)], _ctx(reader)))
    _assert_unreadable(s, [{"ref": PAGE_ID, "kind": "page"}])
    assert s.evidence["checked"] == []


def test_wi_m2_18_an_unreadable_page_leaves_the_other_sources_to_decide():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table")}, grants=_grant_all(REVENUE),
                                unreadable_pages=True)
    # A readable table doesn't prove the Page is there too: not evaluable, for the Page alone.
    s = _one(source_exists(_q([("table_or_metric_view", REVENUE), ("page", PAGE_ID)]), [_obs()], _ctx(reader)))
    _assert_unreadable(s, [{"ref": PAGE_ID, "kind": "page"}])
    assert s.evidence["checked"] == [{"ref": REVENUE, "kind": "table_or_metric_view"}]
    # A missing table is a finding whatever the Page holds.
    q = _q([("page", PAGE_ID), ("table_or_metric_view", "main.finance.gone")])
    s = _one(source_exists(q, [_obs()], _ctx(reader)))
    assert (s.outcome, s.reason) == ("fail", "missing_context")
    assert s.evidence["findings"] == [{"ref": "main.finance.gone", "kind": "table_or_metric_view", "outcome": "missing_context"}]
    assert s.evidence.get("unreadable") == [{"ref": PAGE_ID, "kind": "page"}]
    assert "access_request" not in s.evidence


def test_wi_m2_18_a_term_only_an_unreadable_page_could_define_is_undecided_not_missing():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table", comment="revenue")},
                                grants=_grant_all(REVENUE), unreadable_pages=True)
    run = [_obs(citations=[("table_or_metric_view", REVENUE), ("page", PAGE_ID)])]
    s = _one(source_exists(_q(key_terms=["bookings"]), run, _ctx(reader, run)))
    _assert_unreadable(s, [{"ref": "bookings", "kind": "key_term", "term": "bookings", "unread": [PAGE_ID]}])
    assert s.evidence["checked"] == [{"term": "bookings", "mentioned_by": []}]


@pytest.mark.parametrize("cited", [[], [("page", PAGE_ID.upper())]], ids=["uncited", "cited_too"])
def test_wi_m2_18_a_term_an_unread_expected_page_could_define_is_undecided_not_missing(cited):
    """G-REC-01: the expected Page is unread, uncited or not, so it may hold the term's definition."""
    reader = FakeMetadataReader(unreadable_pages=True)
    run = [_obs(citations=cited)]
    s = _one(source_exists(_q([("page", PAGE_ID)], key_terms=["bookings"]), run, _ctx(reader, run)))
    _assert_unreadable(s, [{"ref": PAGE_ID, "kind": "page"},
                           {"ref": "bookings", "kind": "key_term", "term": "bookings", "unread": [PAGE_ID]}])


def test_wi_m2_18_a_readable_definition_still_satisfies_a_term_beside_an_unreadable_page():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table", comment="revenue")},
                                grants=_grant_all(REVENUE), unreadable_pages=True)
    run = [_obs(citations=[("page", PAGE_ID), ("table_or_metric_view", REVENUE)])]
    s = _one(source_exists(_q(key_terms=["revenue"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason, s.evidence) == (
        "pass", None, {"findings": [], "checked": [{"term": "revenue", "mentioned_by": [REVENUE]}]})


def test_wi_m2_18_a_term_defined_only_out_of_sight_is_undecided_while_a_page_is_unreadable():
    # Hidden means no definition is visible; the unreadable Page may hold a visible one.
    grants = _grant_all(MV_CHURN)
    grants[(EVAL, MV_CHURN)] = frozenset()
    reader = FakeMetadataReader(tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view")}, grants=grants,
                                unreadable_pages=True)
    run = [_obs(citations=[("table_or_metric_view", MV_CHURN), ("page", PAGE_ID)])]
    s = _one(source_exists(_q(key_terms=["churn"]), run, _ctx(reader, run)))
    _assert_unreadable(s, [{"ref": "churn", "kind": "key_term", "term": "churn", "unread": [PAGE_ID],
                            "hidden": [MV_CHURN]}])


def test_wi_m2_18_missing_is_not_ranked_while_an_unread_page_decides_whether_a_term_is_hidden():
    # Read, the Page either defines churn (Missing for the gone table) or doesn't (Hidden ranks first).
    # Unread, the check still fails (the table is gone), but the category is unknown, and Missing would
    # recommend creating context that may exist.
    grants = _grant_all(MV_CHURN)
    grants[(EVAL, MV_CHURN)] = frozenset()
    reader = FakeMetadataReader(tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view")}, grants=grants,
                                unreadable_pages=True)
    run = [_obs(citations=[("table_or_metric_view", MV_CHURN), ("page", PAGE_ID)])]
    q = _q([("table_or_metric_view", "main.finance.gone")], key_terms=["churn"])
    s = _one(source_exists(q, run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "hidden_or_missing_undecided")
    assert "findings" not in s.evidence and "access_request" not in s.evidence
    assert s.evidence.get("unreadable") == [{"ref": "churn", "kind": "key_term", "term": "churn", "unread": [PAGE_ID],
                                             "hidden": [MV_CHURN]}]
    assert s.evidence.get("unranked_findings") == [
        {"ref": "main.finance.gone", "kind": "table_or_metric_view", "outcome": "missing_context"}]


def test_wi_m2_18_the_undecided_fail_reaches_the_diagnosis_as_no_rule_never_a_later_step():
    from genie_one_eval.attribution.rules import NO_RULE, NotPlaced, diagnose
    from genie_one_eval.contracts.score import Score

    grants = _grant_all(MV_CHURN)
    grants[(EVAL, MV_CHURN)] = frozenset()
    reader = FakeMetadataReader(tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view")}, grants=grants,
                                unreadable_pages=True)
    run = [_obs(citations=[("table_or_metric_view", MV_CHURN), ("page", PAGE_ID)])]
    q = _q([("table_or_metric_view", "main.finance.gone")], key_terms=["churn"])
    ctx = _ctx(reader, run)
    s = _one(source_exists(q, run, ctx))
    rows = Score(run_id=s.run_id, question_id=s.question_id, repeat=s.repeat, check_id="rows_match", outcome="fail",
                 reason="rows_differ", grader_kind="exact", evidence={})
    assert diagnose(q, [s, rows], run, ctx) == NotPlaced(NO_RULE)


def test_wi_m2_18_a_proven_hidden_source_still_fails_beside_an_undecided_term():
    grants = {**_grant_all(MV_CHURN), **_grant_all(REVENUE)}
    grants[(EVAL, MV_CHURN)] = frozenset()
    grants[(EVAL, REVENUE)] = frozenset()
    reader = FakeMetadataReader(tables={MV_CHURN: TableMeta(MV_CHURN, "metric_view"), REVENUE: TableMeta(REVENUE, "table")},
                                grants=grants, unreadable_pages=True)
    run = [_obs(citations=[("table_or_metric_view", MV_CHURN), ("page", PAGE_ID)])]
    s = _one(source_exists(_q([("table_or_metric_view", REVENUE)], key_terms=["churn"]), run, _ctx(reader, run)))
    assert (s.outcome, s.reason) == ("fail", "hidden_from_identity")
    assert [f["ref"] for f in s.evidence["findings"]] == [REVENUE]
    assert [u.get("hidden") for u in s.evidence.get("unreadable", [])] == [[MV_CHURN]]


def test_wi_m2_18_an_unread_page_named_twice_is_listed_once():
    reader = FakeMetadataReader(unreadable_pages=True)
    s = _one(source_exists(_q([("page", PAGE_ID), ("page", f"`{PAGE_ID.upper()}`")]), [_obs()], _ctx(reader)))
    _assert_unreadable(s, [{"ref": PAGE_ID, "kind": "page"}])
    assert reader.calls == [("page", PAGE_ID)]


def test_wi_m2_18_a_refusal_still_voids_the_check_beside_an_unreadable_page():
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table")}, refuse_privileges=True,
                                unreadable_pages=True)
    q = _q([("page", PAGE_ID), ("table_or_metric_view", REVENUE)])
    s = _one(source_exists(q, [_obs()], _ctx(reader)))
    _assert_no_access(s, "app_sp.effective_permissions.read_metadata", "main")
    assert "unreadable" not in s.evidence


def test_wi_m2_18_no_reader_or_no_principal_is_no_metadata_access():
    q = _q([("table_or_metric_view", REVENUE)])
    s = _one(source_exists(q, [_obs()], SlotContext(run_id="run-1", eval_principal=EVAL)))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")
    reader = FakeMetadataReader(tables={REVENUE: TableMeta(REVENUE, "table")})
    s = _one(source_exists(q, [_obs()], SlotContext(run_id="run-1", metadata=reader)))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_metadata_access")
    assert "findings" not in s.evidence
    assert reader.calls == []


def test_wi_m2_18_no_expected_sources_and_no_key_terms():
    reader = FakeMetadataReader()
    s = _one(source_exists(_q(), [_obs()], _ctx(reader)))
    assert (s.outcome, s.reason) == ("not_evaluable", "no_expected_sources")


# --- AC-WI-M2-18.5 -------------------------------------------------------------------


def test_wi_m2_18_only_reads_and_privileges_asked_for_the_eval_principal():
    asked_for = []

    class Recording(FakeMetadataReader):
        def privileges(self, securable_type, full_name, principal):
            asked_for.append(principal)
            return super().privileges(securable_type, full_name, principal)

    grants = {**_grant_all(REVENUE, principal=OTHER), **_grant_all(MV_CHURN)}
    reader = Recording(
        tables={REVENUE: TableMeta(REVENUE, "table"), MV_CHURN: TableMeta(MV_CHURN, "metric_view")},
        pages={PAGE_ID: PageMeta(PAGE_ID, "Churn glossary")},
        grants=grants,
    )
    run = [_obs(citations=[("table_or_metric_view", MV_CHURN), ("page", PAGE_ID), ("agent", "a" * 32)])]
    q = _q([("table_or_metric_view", REVENUE), ("page", PAGE_ID), ("agent", "a" * 32)], key_terms=["churn"])
    s = _one(source_exists(q, run, _ctx(reader, run)))
    # OTHER can read REVENUE; the evaluation identity can't, so it's hidden from EVAL.
    assert s.reason == "hidden_from_identity"
    assert asked_for and set(asked_for) == {EVAL}
    assert reader.calls and {m for m, _ in reader.calls} <= {"table", "page", "privileges"}
    assert ("table", "a" * 32) not in reader.calls and ("page", "a" * 32) not in reader.calls


def test_wi_m2_18_never_gets_a_target():
    import inspect

    import genie_one_eval.scorers.exists as exists

    assert list(inspect.signature(source_exists).parameters) == ["question", "observations", "ctx"]
    src = inspect.getsource(exists)
    assert "genie_one_eval.targets" not in src and "import requests" not in src and "httpx" not in src
