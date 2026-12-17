"""Exact row and citation checks, and combining repeats."""

import pytest

from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.scorers import grade_exact
from genie_one_eval.scorers.exact import ReferenceResult, is_read_only, row_match
from genie_one_eval.scorers.sources import citation_match
from genie_one_eval.targets.fake import observation_from_fixture

from .helpers import load_fixture

Q13_COLUMNS = [
    {"name": "origin", "type_text": "STRING"},
    {"name": "destination", "type_text": "STRING"},
    {"name": "load_factor_pct", "type_text": "DOUBLE"},
    {"name": "departures", "type_text": "BIGINT"},
    {"name": "passengers", "type_text": "BIGINT"},
    {"name": "seats", "type_text": "BIGINT"},
]


def _q13(repeat=1):
    return observation_from_fixture(load_fixture("q13"), question_id="q13", repeat=repeat)


def _q13_rows():
    (result,) = [r for r in _q13().result if len(r.columns) == 6]
    return [list(r) for r in result.rows_sample]


def _question(**kw):
    return Question(id="q13", question="Which route has the highest load factor?", reference_sql="SELECT 1", **kw)


# --- AC-WI-M1-06.1 -----------------------------------------------------------


def test_wi_m1_06_reordered_rows_pass_unless_order_sensitive():
    """MR-JDG-02 on an equal-width answer under the default rule (both rules over every row order:
    test_wi_m1_22_row_projection.py)."""
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=list(reversed(_q13_rows())))
    unordered = row_match(_q13(), _question(order_sensitive=False), reference)
    ordered = row_match(_q13(), _question(order_sensitive=True), reference)
    assert unordered.outcome == "pass"
    assert ordered.outcome == "fail" and ordered.reason == "rows_differ"
    assert ordered.check_id == "rows_match" and ordered.grader_kind == "exact"


def test_wi_m1_06_same_order_passes_when_order_sensitive():
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    assert row_match(_q13(), _question(order_sensitive=True), reference).outcome == "pass"


def test_wi_m1_06_cells_normalize_by_type_and_reference_scale():
    rows = _q13_rows()
    # Integers as decimals, extra trailing zeros, padded strings, a different column name.
    reference_rows = [[f" {r[0]} ", r[1], f"{r[2]}0", f"{r[3]}.0", r[4], r[5]] for r in rows]
    cols = [dict(c) for c in Q13_COLUMNS]
    cols[0]["name"] = "from_airport"
    cols[3]["type_text"] = "DECIMAL(10,2)"
    assert row_match(_q13(), _question(), ReferenceResult(columns=cols, rows=reference_rows)).outcome == "pass"


def test_wi_m1_06_a_changed_value_or_shape_fails_with_its_reason():
    rows = _q13_rows()
    changed = [list(r) for r in rows]
    changed[3][2] = "88.1"
    s = row_match(_q13(), _question(), ReferenceResult(columns=Q13_COLUMNS, rows=changed))
    assert s.outcome == "fail" and s.reason == "rows_differ"
    # A narrower reference fails on shape only under rows_match: exact; the default projection
    # finds its columns in the answer (test_wi_m1_22_*).
    narrow_ref = ReferenceResult(columns=Q13_COLUMNS[:2], rows=[r[:2] for r in rows])
    narrow = row_match(_q13(), _question(rows_match="exact"), narrow_ref)
    assert narrow.outcome == "fail" and narrow.reason == "column_count"
    assert row_match(_q13(), _question(), narrow_ref).outcome == "pass"
    short = row_match(_q13(), _question(), ReferenceResult(columns=Q13_COLUMNS, rows=rows[:5]))
    assert short.reason == "row_count"


def test_wi_m1_06_nulls_equal_only_nulls():
    obs = _q13()
    obs.result[0].rows_sample[0][4] = None
    rows = _q13_rows()
    assert row_match(obs, _question(), ReferenceResult(columns=Q13_COLUMNS, rows=[list(r) for r in rows])).outcome == "fail"
    rows[0][4] = None
    assert row_match(obs, _question(), ReferenceResult(columns=Q13_COLUMNS, rows=rows)).outcome == "pass"


def test_wi_m1_06_large_results_compare_by_hash():
    cols = [{"name": "n", "type_text": "INT"}]
    rows = [[str(i)] for i in range(300)]
    obs = _q13()
    big = obs.result[0]
    big.columns = [type(big.columns[0])(**cols[0])]
    big.row_count, big.rows_sample, big.rows_hash = 300, rows[:200], rows_hash(cols, rows)
    assert row_match(obs, _question(), ReferenceResult(columns=cols, rows=list(reversed(rows)))).outcome == "pass"
    other = [[str(i)] for i in range(1, 301)]
    s = row_match(obs, _question(), ReferenceResult(columns=cols, rows=other))
    first_item = s.evidence["items"][0]
    assert s.outcome == "fail" and first_item["compared"] == "hash" and "first_difference" in first_item


TYPED_COLUMNS = [{"name": "d", "type_text": "DATE"}, {"name": "ts", "type_text": "TIMESTAMP"},
                 {"name": "ntz", "type_text": "TIMESTAMP_NTZ"}, {"name": "ok", "type_text": "BOOLEAN"}]
# Genie One's cells: UTC with a Z, milliseconds, a naive timestamp, booleans as upper-case text.
GENIE_TYPED = ["2025-03-01", "2025-03-01T10:00:00.000Z", "2025-03-01 10:00:00", "TRUE"]
# The same values as the reference gives them: another offset, explicit +00:00, a native bool.
REFERENCE_TYPED = ["2025-03-01T00:00:00Z", "2025-03-01 05:00:00-05:00", "2025-03-01T10:00:00+00:00", True]


def _typed(cells, n, reference_rows):
    """An observation whose one result is ``n`` copies of ``cells``, hashed with the reference's spec."""
    from datetime import datetime, timezone

    from genie_one_eval.contracts.observation import Observation, QueryItem, query_result_from_mcp
    from genie_one_eval.contracts.rows import reference_spec

    payload = {"item_id": "i", "columns": TYPED_COLUMNS, "rows": [list(cells)] * n, "total_row_count": n}
    return Observation(
        run_id="r", question_id="q13", repeat=1, identity="app", status="completed",
        asked_at=datetime(2026, 10, 29, tzinfo=timezone.utc), polls=1,
        query_items=[QueryItem(item_id="i", sql="SELECT 1")],
        result=[query_result_from_mcp(payload, spec=reference_spec(TYPED_COLUMNS, reference_rows))],
    )


@pytest.mark.parametrize("n", [1, 201], ids=["rows", "hash"])
def test_wi_m1_06_dates_timestamps_and_booleans_normalize_to_iso_utc_and_bools(n):
    # Design §6.3 step 2: dates and timestamps become ISO 8601 in UTC; booleans stay booleans.
    reference = ReferenceResult(columns=TYPED_COLUMNS, rows=[list(REFERENCE_TYPED)] * n)
    s = row_match(_typed(GENIE_TYPED, n, reference.rows), _question(), reference)
    assert s.outcome == "pass", s.evidence
    assert s.evidence["compared"] == ("rows" if n == 1 else "hash")


@pytest.mark.parametrize(
    "column, genie_cell",
    [
        (1, "2025-03-01T10:00:01Z"),  # one second later is another instant
        (1, "2025-03-01T10:00:00+01:00"),  # the same wall clock in another zone is another instant
        (2, "2025-03-01 11:00:00"),
        (0, "2025-03-02"),
        (3, "FALSE"),
        (3, "1"),  # a number is not a boolean
    ],
)
@pytest.mark.parametrize("n", [1, 201], ids=["rows", "hash"])
def test_wi_m1_06_a_different_date_timestamp_or_boolean_fails(n, column, genie_cell):
    cells = list(GENIE_TYPED)
    cells[column] = genie_cell
    reference = ReferenceResult(columns=TYPED_COLUMNS, rows=[list(REFERENCE_TYPED)] * n)
    s = row_match(_typed(cells, n, reference.rows), _question(), reference)
    assert (s.outcome, s.reason) == ("fail", "rows_differ")


# --- AC-WI-M1-06.2 -----------------------------------------------------------


@pytest.mark.parametrize("name", ["q02", "q03", "q06", "q12"])
def test_wi_m1_06_no_sql_from_answer_or_handoff_fails_where_the_reference_has_rows(name):
    """Diagnosis 1.8: an answer in words where the reference has rows is a miss, not a question left out."""
    from genie_one_eval.contracts.observation import Handoff

    obs = observation_from_fixture(load_fixture(name))
    assert obs.query_items == []  # a hand-off whose MCP result carries no SQL
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    agent = next((c.ref for c in obs.citations if c.kind == "agent"), None)
    s = row_match(obs, _question(), reference)
    # From an answer citing an agent is a hand-off: until it is read its rows are unknown.
    assert (s.outcome, s.reason) == (("not_evaluable", "handoff_unread") if agent else ("fail", "no_sql"))
    assert s.check_id == "rows_match" and s.grader_kind == "exact"
    # Diagnosis 1.9: the hand-off read, and the agent ran no SQL (it asked back or answered in words): the agent
    # didn't answer the question Genie One passed on, so Genie One isn't marked wrong.
    read = obs.model_copy(update={"handoff": Handoff(status="matched", agent_id=agent or "a",
                                                     agent_conversation_id="cv1", message_id="m1")})
    s = row_match(read, _question(), reference)
    assert (s.outcome, s.reason) == ("not_evaluable", "handoff_no_sql")


@pytest.mark.parametrize("name", ["q02", "q03", "q06", "q12"])
def test_wi_m1_06_an_answer_in_words_with_no_hand_off_fails_no_sql_where_the_reference_has_rows(name):
    """Diagnosis 1.8: with no SQL, no hand-off and a reference that has rows, the answer is a miss (fail no_sql).
    The fixtures all cite a Genie Agent (from a hand-off), so without this case no row_match test reached the
    rule (the plant runner found it)."""
    obs = observation_from_fixture(load_fixture(name))
    words_only = obs.model_copy(update={"citations": [c for c in obs.citations if c.kind != "agent"],
                                        "handoff": None, "query_items": [], "result": []})
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    s = row_match(words_only, _question(), reference)
    assert (s.outcome, s.reason, s.check_id) == ("fail", "no_sql", "rows_match")


@pytest.mark.parametrize("message_id", [None, ""])
def test_wi_m1_06_a_matched_hand_off_with_no_message_read_stays_unread(message_id):
    from genie_one_eval.contracts.observation import Handoff

    obs = observation_from_fixture(load_fixture("q02")).model_copy(update={"query_items": [], "result": []})
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    claimed = obs.model_copy(update={"handoff": Handoff(status="matched", agent_id="a1",
                                                        agent_conversation_id="cv1", message_id=message_id)})
    assert row_match(claimed, _question(), reference).reason == "handoff_unread"


def test_wi_m1_06_no_sql_where_the_reference_returns_no_rows_is_not_evaluable():
    """Diagnosis 1.9: an answer in words may rightly say there are none, so with no SQL anywhere an empty reference
    decides nothing; the no_sql fail is only where the reference returns rows."""
    from genie_one_eval.contracts.observation import Handoff

    obs = observation_from_fixture(load_fixture("q02")).model_copy(
        update={"query_items": [], "result": [], "citations": [], "handoff": None, "path_reasons": []})
    empty = ReferenceResult(columns=Q13_COLUMNS, rows=[])
    s = row_match(obs, _question(), empty)
    assert (s.outcome, s.reason) == ("not_evaluable", "no_sql_reference_empty")
    assert row_match(obs, _question(), ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())).reason == "no_sql"
    read = obs.model_copy(update={"handoff": Handoff(status="matched", agent_id="a1",
                                                     agent_conversation_id="cv1", message_id="m1")})
    assert row_match(read, _question(), empty).reason == "handoff_no_sql"  # the hand-off's reason first


def test_wi_m1_06_a_hand_off_whose_rows_are_unknown_stays_not_evaluable():
    from genie_one_eval.contracts.observation import Citation, Handoff

    obs = observation_from_fixture(load_fixture("q02")).model_copy(update={"query_items": [], "result": []})
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    agent = Citation(kind="agent", ref="a1", label="Agent", url="https://workspace.example.com/genie/rooms/a1")
    cited = obs.model_copy(update={"citations": [agent], "handoff": None})
    ambiguous = obs.model_copy(update={"handoff": Handoff(status="ambiguous", agent_id="a1")})
    for o, reason in ((cited, "handoff_unread"), (ambiguous, "handoff_ambiguous")):
        s = row_match(o, _question(), reference)
        assert (s.outcome, s.reason) == ("not_evaluable", reason)
    no_access = cited.model_copy(update={"path_reasons": ["no_access:eval_sp.genie_agents.can_view"]})
    assert row_match(no_access, _question(), reference).outcome == "not_evaluable"


def test_wi_m1_06_with_no_sql_the_reference_decides_first():
    """No reference SQL, or a reference that can't run, leaves the question out whatever the answer: never a no_sql
    fail, and never a hand-off reason."""
    from genie_one_eval.contracts.observation import Citation

    words = observation_from_fixture(load_fixture("q02")).model_copy(
        update={"query_items": [], "result": [], "handoff": None, "citations": []})
    agent = Citation(kind="agent", ref="a1", label="Agent", url="https://workspace.example.com/genie/rooms/a1")
    unread = words.model_copy(update={"citations": [agent]})
    no_ref = Question(id="q13", question="x")
    for obs in (words, unread):
        s = row_match(obs, no_ref, None)
        assert (s.outcome, s.reason) == ("not_evaluable", "no_reference_sql")
        failed = row_match(obs, _question(), ReferenceResult(error="TABLE_OR_VIEW_NOT_FOUND"))
        assert (failed.outcome, failed.reason) == ("not_evaluable", "reference_failed")
        hidden = row_match(obs, _question(), ReferenceResult(no_access=True, object="main.finance.revenue"))
        assert (hidden.outcome, hidden.reason) == ("not_evaluable", "reference_no_access")


def test_wi_m1_06_other_not_evaluable_reasons():
    obs = _q13()
    no_ref = Question(id="q13", question="x")
    assert row_match(obs, no_ref, None).reason == "no_reference_sql"
    failed = row_match(obs, _question(), ReferenceResult(error="TABLE_OR_VIEW_NOT_FOUND"))
    assert failed.outcome == "not_evaluable" and failed.reason == "reference_failed"
    assert failed.evidence["error"] == "TABLE_OR_VIEW_NOT_FOUND"
    errored = obs.model_copy(update={"status": "error"})
    assert row_match(errored, _question(), None).reason == "repeat_error"
    assert citation_match(errored, _question()).reason == "repeat_error"


def test_wi_m1_06_reference_sql_must_be_read_only():
    assert is_read_only("SELECT * FROM main.finance.revenue WHERE note = 'drop table x';")
    assert is_read_only("-- the total\nWITH t AS (SELECT 1 AS a) SELECT a FROM t")
    for sql in ["DROP TABLE main.finance.revenue", "SELECT 1; DELETE FROM t", "INSERT INTO t SELECT 1",
                "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", "UPDATE t SET a = 1", ""]:
        assert not is_read_only(sql), sql
    # A comment Databricks' lexer reads differently refuses (batch 1 re-review r2): it ends a line comment at a
    # carriage return, continues one past a trailing backslash, and lexes /*+ as a hint, not a comment.
    assert is_read_only("-- the total\r\nSELECT 1 /* a /* nested */ note */")
    for sql in ["SELECT 1 -- x\r; DROP TABLE t\n", "SELECT 1 -- x \\\n'\n; DROP TABLE t\n-- '",
                "SELECT /*+ X('*/ ') */ 1; DROP TABLE t; SELECT 1 /* ' */", "SELECT 1 /* /*+ */ ; DROP TABLE t */",
                "SELECT '${spark.some.setting}' AS v"]:
        assert not is_read_only(sql), sql


# --- AC-WI-M1-06.3 -----------------------------------------------------------


def test_wi_m1_06_citation_of_the_same_kind_and_ref_passes():
    obs = _q13()
    q = _question(expected_sources=[{"kind": "table_or_metric_view", "ref": "demo_catalog.demo_commercial_gold.t100_segment"}])
    s = citation_match(obs, q)
    assert s.outcome == "pass" and s.check_id == "citation_match"
    assert s.evidence["matched"]["ref"] == "demo_catalog.demo_commercial_gold.t100_segment"


def test_wi_m1_06_any_one_expected_source_satisfies_and_kind_must_match():
    obs = _q13()
    ref = "demo_catalog.demo_commercial_gold.t100_segment"
    # Every expected source must be cited; one cited of two no longer satisfies the check.
    anyone = _question(expected_sources=[{"kind": "page", "ref": "01234567-89ab-cdef-0123-456789abcdef"},
                                         {"kind": "table_or_metric_view", "ref": ref.upper()}])
    missed = citation_match(obs, anyone)
    assert missed.outcome == "fail" and missed.evidence["missing"] == [["page", "01234567-89ab-cdef-0123-456789abcdef"]]
    all_cited = _question(expected_sources=[{"kind": "table_or_metric_view", "ref": ref.upper()}])
    assert citation_match(obs, all_cited).outcome == "pass"
    wrong_kind = _question(expected_sources=[{"kind": "agent", "ref": ref}])
    s = citation_match(obs, wrong_kind)
    assert s.outcome == "fail" and s.reason == "expected_source_not_cited"
    assert citation_match(obs, _question()).reason == "no_expected_sources"


def test_wi_m1_06_same_kind_with_a_different_ref_fails():
    other = _question(expected_sources=[{"kind": "table_or_metric_view", "ref": "demo_catalog.demo_commercial_gold.other"}])
    s = citation_match(_q13(), other)
    assert s.outcome == "fail" and s.reason == "expected_source_not_cited"


# --- AC-WI-M1-06.4 -----------------------------------------------------------


def test_wi_m1_06_one_failing_repeat_fails_the_question_and_flags_it_inconsistent():
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    good, bad = _q13(repeat=1), _q13(repeat=2)
    bad.result[0].rows_sample[0][2] = "12.0"
    q = _question(expected_sources=[{"kind": "table_or_metric_view", "ref": "demo_catalog.demo_commercial_gold.t100_segment"}])
    scores = grade_exact(q, [good, bad], reference)
    per_repeat = {(s.repeat, s.check_id): s.outcome for s in scores if s.repeat > 0}
    assert per_repeat[(1, "rows_match")] == "pass" and per_repeat[(2, "rows_match")] == "fail"
    combined = {s.check_id: s for s in scores if s.repeat == 0}
    assert combined["rows_match"].outcome == "fail"
    assert combined["rows_match"].evidence["inconsistent"] is True
    assert combined["rows_match"].evidence["check_inconsistent"] is True
    assert combined["citation_match"].outcome == "pass"
    assert combined["citation_match"].evidence["inconsistent"] is True  # the question is inconsistent
    assert combined["citation_match"].evidence["check_inconsistent"] is False


def test_wi_m1_06_agreeing_repeats_are_consistent_and_errors_defer_to_evaluable_ones():
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    q = _question()
    both = {s.check_id: s for s in grade_exact(q, [_q13(1), _q13(2)], reference) if s.repeat == 0}
    assert both["rows_match"].outcome == "pass" and both["rows_match"].evidence["inconsistent"] is False
    errored = _q13(2).model_copy(update={"status": "error"})
    mixed = {s.check_id: s for s in grade_exact(q, [_q13(1), errored], reference) if s.repeat == 0}
    assert mixed["rows_match"].outcome == "pass"
    all_err = [_q13(1).model_copy(update={"status": "error"}), errored]
    none = {s.check_id: s for s in grade_exact(q, all_err, reference) if s.repeat == 0}
    assert none["rows_match"].outcome == "not_evaluable" and none["rows_match"].reason == "repeat_error"


def test_wi_m1_06_different_citation_sets_flag_inconsistent():
    reference = ReferenceResult(columns=Q13_COLUMNS, rows=_q13_rows())
    other = _q13(2)
    other.citations = [c for c in other.citations if c.kind != "table_or_metric_view"]
    combined = [s for s in grade_exact(_question(), [_q13(1), other], reference) if s.repeat == 0]
    assert all(s.evidence["inconsistent"] and s.evidence["citations_differ"] for s in combined)
