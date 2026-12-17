"""WI-M3G-08 W-03: the gate, ``qualify`` (AC-08 of lanes/qualify/requirements.md, its failure tables R-06
to R-08, and the lead's rulings R1 to R7 and R9 to R11 of 2026-11-08). The phrase gate, the row check
(``match_item``) and the route's SQL gate are the real ones; only the completers and the warehouse are fakes, and
they record every input. The other gate test files import this one's builders."""

from __future__ import annotations

import copy
import json

import pytest
from databricks.sdk import errors as sdk_errors

from genie_one_eval.contracts.benchmark import (
    QUALIFICATION_CHECKS,
    BenchmarkItem,
    GoldenRoute,
    Key,
    Provenance,
    parse,
)
from genie_one_eval.generate import qualify as gate
from genie_one_eval.generate.qualify_checks import ORDER, Candidate, error_class
from genie_one_eval.generate.store import RUNNABLE
from genie_one_eval.jobs.generate_entry import item_from_qualified
from genie_one_eval.store.sql import SqlError

MV = "main.demo.mv_revenue"
SQL = ("SELECT `region`, MEASURE(`net_revenue`) AS `net_revenue` FROM `main`.`demo`.`mv_revenue` "
       "WHERE `fiscal_quarter` IN ('2026-Q2') GROUP BY `region`")
RT_SQL = ("SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue "
          "WHERE fiscal_quarter = '2026-Q2' GROUP BY region")
PHRASER = "databricks-claude-sonnet-4-5"
OTHER = "databricks-gpt-oss-120b"
ROUTE = {
    "schema_version": 1, "kind": "metric_view", "asset_refs": [{"kind": "metric_view", "ref": MV}], "sql": SQL,
    "measure": "net_revenue", "group_by": ["region"],
    "filters": [{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2"]}],
    "time_grain": None, "as_of": None, "timezone": "America/New_York", "run_as": "app_sp", "curated": None,
    "corroboration": None, "agent": None, "accepted_sources": [{"kind": "metric_view", "ref": MV}],
}
COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]
ROWS = [["EMEA", 120.5], ["APAC", 98.0]]
MEASURE_CELLS = ("120.5", "98.0")  # the key's measure values: no model input ever holds one
HASH = "3b" * 32
RESTATEMENT = "net_revenue by region (restated)"
REPAIRED = "How much net revenue did each region book in 2026-Q2?"
METADATA = {MV: {
    "name": MV,
    "columns": [{"name": "region", "type_text": "STRING", "comment": "Sales region"},
                {"name": "fiscal_quarter", "type_text": "STRING", "comment": None},
                {"name": "net_revenue", "type_text": "DECIMAL(18,2)", "comment": "Revenue net of refunds"}],
    "values": {"region": ["EMEA", "APAC"], "fiscal_quarter": ["2026-Q2", "2026-Q3"]},
}}
CONTEXTS = {MV: "Revenue net of refunds, by region."}


def answer(**fields) -> str:
    return json.dumps(fields)


GOOD = "pass"  # the quality judge's pick: one of gate.QUALITY_CHOICES
UNREALISTIC = "judged_unrealistic"


def key(rows=None, row_count=None, rows_hash=HASH, columns=None) -> Key:
    rows = copy.deepcopy(ROWS if rows is None else rows)
    return parse(Key, {"columns": columns or COLUMNS, "row_count": len(rows) if row_count is None else row_count,
                       "rows_hash": rows_hash, "rows_sample": rows, "executed_at": "2026-11-05T10:00:00Z"})


# The round trip's own result: reordered rows and a renamed column, which the row check ignores.
RT_KEY = key(rows=[["APAC", 98.0], ["EMEA", 120.5]], rows_hash="5c" * 32,
             columns=[{"name": "region", "type_text": "STRING"}, {"name": "revenue", "type_text": "DOUBLE"}])
MISS = key(rows=[["APAC", 98.0], ["EMEA", 121.5]], rows_hash="6d" * 32)


def route(**changes) -> GoldenRoute:
    return parse(GoldenRoute, {**copy.deepcopy(ROUTE), **changes})


def candidate(n=1, *, k="default", pattern=None, question=None, r=None, asset=MV, **fields) -> Candidate:
    values = dict(
        item_id=f"g-{n:016x}", cell_id=f"cell-{n}", question=question or f"What was net revenue by region, case {n}?",
        restatement=RESTATEMENT, item_kind="keyed", expect="answer", route=r or route(),
        key=key() if k == "default" else k, key_strength="governed", pattern_id=pattern or f"revenue.m{n}:aggregation",
        provenance=parse(Provenance, {"schema_version": 1, "origin": "generated", "source": None}), asset_ref=asset)
    return Candidate(**{**values, **fields})


def keyless(n=7, **fields) -> Candidate:
    """A draft: corroborating writers that disagreed, so no key."""
    r = route(kind="corroborated_sql", corroboration={"models": [PHRASER, OTHER], "agreed": False})
    return candidate(n, k=None, r=r, key_strength="draft", **fields)


class Warehouse:
    """The executor: a back-quoted statement is the route's re-execution (``again``) or a literal read; any other is
    a round trip, answered from ``answers`` by SQL (default ``RT_KEY``). An exception answer is raised."""

    def __init__(self, answers=None, again=None, literals=None):
        self.answers = answers or {}
        self.again = again
        self.literals = literals if literals is not None else key(
            rows=[["2026-Q2"]], columns=[{"name": "fiscal_quarter", "type_text": "STRING"}], rows_hash="7e" * 32)
        self.calls: list[tuple[str, str]] = []

    def __call__(self, sql, *, run_as):
        self.calls.append((sql, run_as))
        if "GROUP BY `fiscal_quarter`" in sql:
            got = self.literals
        elif "`" in sql:
            got = self.again if self.again is not None else key()
        else:
            got = self.answers.get(sql, RT_KEY)
        if isinstance(got, BaseException):
            raise got
        return got

    def round_trips(self) -> list[tuple[str, str]]:
        return [c for c in self.calls if "`" not in c[0]]


class Model:
    """A completer: records every (prompt, payload) and answers by prompt id. A list answers in turn (its last
    answer repeats); an exception is raised."""

    def __init__(self, model, **answers):
        self.model = model
        self.answers = {pid: list(a) if isinstance(a, list) else [a] for pid, a in answers.items()}
        self.calls: list[tuple] = []

    def __call__(self, prompt, payload):
        self.calls.append((prompt, copy.deepcopy(payload)))
        queue = self.answers[prompt.id]
        got = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(got, BaseException):
            raise got
        return got

    def asked(self, prompt_id: str) -> list[dict]:
        return [payload for prompt, payload in self.calls if prompt.id == prompt_id]


def round_tripper(*answers) -> Model:
    return Model(OTHER, round_trip_sql=list(answers) if answers else answer(sql=RT_SQL))


def helper(quality=GOOD, repair=None) -> Model:
    """The repair slot's completer, which ``run`` gives the quality slot too unless a test passes its own."""
    return Model(PHRASER, question_quality=quality, repair_question=repair or answer(question=REPAIRED))


_D = object()


def run(cands=None, *, warehouse=None, rt=_D, repair=_D, quality=_D, contexts=None, metadata=None,
        phraser=PHRASER, max_repairs=1, carried=()) -> list:
    repair = helper() if repair is _D else repair
    return gate.qualify(
        [candidate()] if cands is None else cands, execute=warehouse or Warehouse(),
        contexts=CONTEXTS if contexts is None else contexts, metadata=METADATA if metadata is None else metadata,
        phraser_model=phraser, round_trip=round_tripper() if rt is _D else rt,
        repair=repair, quality=repair if quality is _D else quality, max_repairs=max_repairs, carried=carried)


def checks(q) -> dict:
    return {c.check: c for c in q.qualification.checks}


def outcome(check) -> tuple:
    return check.outcome, check.reason


RT_DETAIL = {"model": OTHER, "family": "openai", "phraser_model": PHRASER, "phraser_family": "anthropic",
             "prompt": "round_trip_sql@3", "phraser_prompt": None}
Q_DETAIL = {"model": PHRASER, "family": "anthropic", "prompt": "question_quality@5"}  # V5


def item(q) -> BenchmarkItem:
    return item_from_qualified(q, scope_id="finance-revenue", scope_version=1, version=1)


# --- AC-08: the round trip ---------------------------------------------------------------------

@pytest.mark.parametrize("run_as", ["app_sp", "persona:analyst"])
def test_wi_m3g_08_gate_a_reproducing_round_trip_passes(run_as):
    c = candidate(r=route(run_as=run_as))
    wh, rt = Warehouse(), round_tripper()
    (q,) = run([c], warehouse=wh, rt=rt)
    got = checks(q)
    assert got["round_trip"].outcome == "pass" and got["round_trip"].reason is None
    assert got["round_trip"].detail == RT_DETAIL
    assert (q.qualification.state, q.qualification.reasons) == ("qualified", [])
    assert q.qualification.repair.model_dump() == {"attempted": False, "failed_before": [], "outcome": None}
    assert q.qualification.key_at_generate == c.key and q.candidate == c
    assert wh.round_trips() == [(RT_SQL, run_as)]  # run once, as the route's own identity
    assert [p.id for p, _ in rt.calls] == ["round_trip_sql"]


def test_wi_m3g_08_gate_checks_are_every_contract_check_in_order():
    (q,) = run()
    assert [c.check for c in q.qualification.checks] == list(QUALIFICATION_CHECKS)
    assert [c for c in QUALIFICATION_CHECKS if c not in ("round_trip", "quality")] == list(ORDER)
    assert {c.check: c.outcome for c in q.qualification.checks} == {name: "pass" for name in QUALIFICATION_CHECKS}


@pytest.mark.parametrize("pattern,result,want", [
    ("revenue.m1:aggregation", RT_KEY, ("pass", None)),  # reordered rows, renamed column: the row check's match
    ("revenue.m1:aggregation", key(rows=[["APAC", 98.0, 3], ["EMEA", 120.5, 4]], columns=[
        {"name": "region", "type_text": "STRING"}, {"name": "n", "type_text": "DOUBLE"},
        {"name": "c", "type_text": "BIGINT"}]), ("pass", None)),  # projection: an extra column isn't a miss
    ("revenue.m1:aggregation", MISS, ("fail", "key_not_reproduced")),
    ("revenue.m1:aggregation", key(rows=[["EMEA", 120.5]]), ("fail", "key_not_reproduced")),
    ("revenue.m1:aggregation", key(rows=[], rows_hash="8f" * 32), ("fail", "key_not_reproduced")),  # no rows
    ("revenue.m1:aggregation", key(rows=[["EMEA"], ["APAC"]], columns=[{"name": "region", "type_text": "STRING"}]),
     ("fail", "key_not_reproduced")),  # a reference column missing
    ("revenue.m1:top_n", RT_KEY, ("fail", "key_not_reproduced")),  # a ranking compares in order
    ("revenue.m1:top_n", key(rows=[["EMEA", 120.5], ["APAC", 98.0]], rows_hash="9a" * 32), ("pass", None)),
])
def test_wi_m3g_08_gate_the_round_trip_is_compared_by_the_row_check(pattern, result, want):
    (q,) = run([candidate(pattern=pattern)], warehouse=Warehouse(answers={RT_SQL: result}), repair=None,
               quality=helper())
    assert outcome(checks(q)["round_trip"]) == want
    detail = dict(checks(q)["round_trip"].detail)
    if want[0] == "fail":  # Wave C fix 8 (benchmark 1.67): a miss names the row check's class beside the round trip's fields
        assert isinstance(detail.pop("diff"), str)
    assert detail == RT_DETAIL


@pytest.mark.parametrize("matched,why", [
    (("not_evaluable", "projection_too_large", {}), "not_evaluable"),
    (("error", None, {}), "not_evaluable"),  # anything but pass or fail is undecided
])
def test_wi_m3g_08_gate_only_a_row_check_pass_passes(monkeypatch, matched, why):
    monkeypatch.setattr(gate, "match_item", lambda *a, **kw: matched)
    (q,) = run()
    rt = checks(q)["round_trip"]
    assert (rt.outcome, rt.reason, rt.detail) == ("fail", "undecidable", {**RT_DETAIL, "undecidable": why})
    assert q.qualification.state == "excluded"


def test_wi_m3g_08_gate_a_row_check_that_raises_is_undecidable(monkeypatch):
    def boom(*a, **kw):
        raise ValueError("a cell it can't normalise")

    monkeypatch.setattr(gate, "match_item", boom)
    (q,) = run()
    assert checks(q)["round_trip"].detail == {**RT_DETAIL, "undecidable": "compare_error"}


def test_wi_m3g_08_gate_a_failed_round_trip_is_an_ambiguity_test_or_dropped():
    c = candidate()
    (q,) = run([c], warehouse=Warehouse(answers={RT_SQL: MISS}))  # the repaired question misses too
    assert (q.qualification.state, q.qualification.reasons) == ("ambiguity_test", ["round_trip:key_not_reproduced"])
    assert q.qualification.repair.model_dump() == {"attempted": True, "failed_before": ["round_trip"],
                                                   "outcome": "still_failing"}
    assert (q.candidate.item_kind, q.candidate.expect, q.candidate.key_strength) == ("ambiguous", "clarify", "draft")
    assert (q.candidate.route, q.candidate.key, q.candidate.item_id) == (c.route, c.key, c.item_id)
    assert q.qualification.key_at_generate == c.key
    # with another failure beside it, the item is dropped, every failure recorded
    (dropped,) = run([c], warehouse=Warehouse(answers={RT_SQL: MISS}), repair=helper(quality=UNREALISTIC))
    assert (dropped.qualification.state, dropped.qualification.reasons) == (
        "excluded", ["round_trip:key_not_reproduced", "quality:judged_unrealistic"])
    assert dropped.candidate.item_kind == "keyed"
    # a route error beside it: the miss can't be read as the question's ambiguity either
    (dropped,) = run([c], warehouse=Warehouse(answers={RT_SQL: MISS}, again=TimeoutError("x")))
    assert (dropped.qualification.state, dropped.qualification.reasons) == (
        "excluded", ["route_error:TimeoutError", "round_trip:key_not_reproduced"])
    assert dropped.candidate.item_kind == "keyed" and dropped.qualification.repair.attempted is False


ROUND_TRIP_FAILURES = {
    "missed": dict(warehouse=lambda: Warehouse(answers={RT_SQL: MISS})),
    "measure_bare": dict(warehouse=lambda: Warehouse(answers={RT_SQL: SqlError(
        "[METRIC_VIEW_MISSING_MEASURE_FUNCTION] The usage of measure column net_revenue requires MEASURE()")})),
    "sql_failed": dict(rt=lambda: round_tripper(answer(sql="DELETE FROM main.demo.mv_revenue"))),
    "statement_error": dict(warehouse=lambda: Warehouse(answers={RT_SQL: SqlError("bad column")})),
    "call_error": dict(rt=lambda: round_tripper(TimeoutError("gateway"))),
    "same_family": dict(rt=lambda: Model("databricks-claude-opus-4", round_trip_sql=answer(sql=RT_SQL))),
    "no_model": dict(rt=lambda: None),
    "incomplete": dict(warehouse=lambda: Warehouse(answers={RT_SQL: key(row_count=5)})),
    "no_metadata": dict(metadata=lambda: {MV: {"name": MV}}),
}
# Finding C: only a result that differs from the key is a definite miss. SQL that isn't usable, or that the
# warehouse refused, says nothing about the question, so it can't make an ambiguity test.
DEFINITE = ("missed",)


@pytest.mark.parametrize("case", list(ROUND_TRIP_FAILURES))
def test_wi_m3g_08_gate_a_failed_round_trip_is_never_a_keyed_question(case):
    kw = {k: make() for k, make in ROUND_TRIP_FAILURES[case].items()}
    (q,) = run(**kw, repair=None, quality=helper())
    assert checks(q)["round_trip"].outcome == "fail"
    assert q.qualification.state in ("ambiguity_test", "excluded")
    stored = item(q)
    assert not (stored.qualification.state in RUNNABLE and stored.item_kind == "keyed")  # no run reads it as keyed
    if q.qualification.state == "ambiguity_test":
        assert (stored.item_kind, stored.expect, stored.key_strength) == ("ambiguous", "clarify", "draft")
        assert checks(q)["round_trip"].reason == "key_not_reproduced"
    else:
        assert q.candidate.item_kind == "keyed"
    assert q.qualification.state == ("ambiguity_test" if case in DEFINITE else "excluded")


def test_wi_m3g_08_gate_a_round_trip_call_error_fails_round_trip():
    rt, h = round_tripper(TimeoutError("gateway token sk-SECRET timed out")), helper()
    (q,) = run(rt=rt, repair=h)
    got = checks(q)["round_trip"]
    assert (got.outcome, got.reason, got.detail) == (
        "fail", "undecidable", {**RT_DETAIL, "undecidable": "completer_error", "cause": error_class(TimeoutError("gateway"))})
    assert (q.qualification.state, q.qualification.reasons) == ("excluded", ["round_trip:undecidable"])
    assert q.qualification.repair.model_dump() == {"attempted": False, "failed_before": ["round_trip"], "outcome": None}
    assert h.asked("repair_question") == [] and len(rt.calls) == 1  # never repaired, never retried
    assert "SECRET" not in repr(q.qualification)


@pytest.mark.parametrize("raw", [
    "SELECT region FROM main.demo.mv_revenue",  # not JSON
    "", '{"sql": ', '["SELECT 1"]', '{"sql": 5}', '{"sql": ""}', '{"sql": "   "}',
    answer(sql=RT_SQL, note="extra"), answer(query=RT_SQL), "[" * 100_000,
])
def test_wi_m3g_08_gate_an_unusable_round_trip_answer_fails(raw):
    wh = Warehouse()
    (q,) = run(warehouse=wh, rt=round_tripper(raw), repair=None, quality=helper())
    got = checks(q)["round_trip"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {**RT_DETAIL, "undecidable": "unusable_answer"})
    assert wh.round_trips() == []


@pytest.mark.parametrize("sql", [
    "DELETE FROM main.demo.mv_revenue",
    "SELECT region FROM main.demo.mv_revenue; SELECT 1",
    "SELECT region FROM main.demo.other",
    "SELECT a.region FROM main.demo.mv_revenue a JOIN main.demo.other b ON a.region = b.region",
    "SELECT region FROM mv_revenue",
    "SELECT region, ai_query('m', region) FROM main.demo.mv_revenue",
    "SELECT region FROM main.demo.mv_revenue WHERE fiscal_quarter = :quarter",
    "SELECT region FROM main.demo.mv_revenue WHERE fiscal_quarter = :`quarter`",
    "SELECT region FROM main.demo.mv_revenue WHERE fiscal_quarter IN (:`quarter`)",
    "SELECT region FROM main.demo.mv_revenue WHERE fiscal_quarter = ?",
    "SELECT region FROM main.demo.mv_revenue WHERE fiscal_quarter = ${quarter}",
])
def test_wi_m3g_08_gate_a_round_trip_sql_that_is_not_one_read_only_select_of_the_asset_fails(sql):
    wh = Warehouse()
    (q,) = run(warehouse=wh, rt=round_tripper(answer(sql=sql)), repair=None, quality=helper())
    assert outcome(checks(q)["round_trip"]) == ("fail", "undecidable")
    assert checks(q)["round_trip"].detail["undecidable"] == "unusable_answer"
    assert wh.round_trips() == []  # refused, never executed


def test_wi_m3g_08_gate_a_cast_is_not_a_parameter():
    sql = "SELECT region, MEASURE(net_revenue)::DOUBLE AS n FROM main.demo.mv_revenue GROUP BY region"
    wh = Warehouse(answers={sql: RT_KEY})
    (q,) = run(warehouse=wh, rt=round_tripper(answer(sql=sql)))
    assert outcome(checks(q)["round_trip"]) == ("pass", None) and wh.round_trips() == [(sql, "app_sp")]


@pytest.mark.parametrize("sql,want", [
    ("SELECT payload:`region` FROM t", False),  # a semi-structured path read
    ("SELECT `payload`:`region` FROM t", False),
    ("SELECT f(x):`region` FROM t", False),
    ("SELECT a::`int` FROM t", False),
    ("SELECT a FROM t WHERE b = :`p`", True),
    ("SELECT a FROM t WHERE b IN (:`p`, 1)", True),
    ("SELECT a FROM t WHERE b = :p", True),
])
def test_wi_m3g_08_gate_a_back_quoted_marker_is_a_parameter_and_a_path_read_is_not(sql, want):
    assert gate._has_parameter(sql) is want


@pytest.mark.parametrize("error,want,error_class", [
    (SqlError("[METRIC_VIEW_MISSING_MEASURE_FUNCTION] The usage of measure column `net_revenue` requires MEASURE(), "
              "value 'EMEA'"), ("undecidable", "round_trip_sql_error"), "METRIC_VIEW_MISSING_MEASURE_FUNCTION"),
    (SqlError("  [UNRESOLVED_COLUMN.WITH_SUGGESTION] region2"), ("undecidable", "round_trip_sql_error"),
     "UNRESOLVED_COLUMN.WITH_SUGGESTION"),
    # Not the warehouse refusing the reader's SQL: no opening class, an access refusal, a cancel or the transport.
    (SqlError("column region2 not found"), ("undecidable", "execution_error"), None),
    (SqlError("see [ERROR] later"), ("undecidable", "execution_error"), None),
    (SqlError("[INSUFFICIENT_PERMISSIONS] User does not have SELECT on Table"), ("undecidable", "execution_error"),
     None),
    (SqlError("[TABLE_OR_VIEW_NOT_FOUND] The table or view cannot be found"), ("undecidable", "execution_error"),
     None),
    (SqlError("StatementState.CANCELED"), ("undecidable", "execution_error"), None),
    (SqlError("TimeoutError: the read timed out"), ("undecidable", "execution_error"), None),
    (SqlError("[INTERNAL_ERROR] no SELECT on the view", access_denied=True), ("undecidable", "execution_error"),
     None),
    (SqlError("no SELECT on the view", access_denied=True), ("undecidable", "execution_error"), None),
    (TimeoutError("warehouse"), ("undecidable", "execution_error"), None),
    (sdk_errors.PermissionDenied("no grant"), ("undecidable", "execution_error"), None),
    (RuntimeError("sdk"), ("undecidable", "execution_error"), None),
])
def test_wi_m3g_08_gate_a_round_trip_sql_error_fails(error, want, error_class):
    (q,) = run(warehouse=Warehouse(answers={RT_SQL: error}), repair=None, quality=helper())
    got = checks(q)["round_trip"]
    assert (got.reason, got.detail.get("undecidable")) == want
    assert got.detail.get("error_class") == error_class and "EMEA" not in repr(got.detail)  # the class, no text
    assert set(got.detail) - {"undecidable", "error_class"} == set(RT_DETAIL)
    assert q.qualification.state == "excluded"  # never an ambiguity test (finding C)


@pytest.mark.parametrize("result", [
    key(row_count=3),  # a sample shorter than its rows
    key(rows=[["r", 1.0]] * 200, row_count=201),  # over the row cap
    key(rows_hash=""), key(rows_hash="  "),
    {"columns": COLUMNS, "rows": ROWS},  # not a Key
])
def test_wi_m3g_08_gate_a_partial_round_trip_key_never_passes(result):
    (q,) = run(warehouse=Warehouse(answers={RT_SQL: result}), repair=None, quality=helper())
    got = checks(q)["round_trip"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {**RT_DETAIL, "undecidable": "incomplete_result"})


def test_wi_m3g_08_gate_a_partial_route_key_is_never_compared():
    big = key(rows=[["r", 1.0]] * 200, row_count=201)
    rt = round_tripper()
    (q,) = run([candidate(k=big)], warehouse=Warehouse(again=big), rt=rt, repair=None, quality=helper())
    assert checks(q)["round_trip"].detail == {**RT_DETAIL, "undecidable": "partial_key"}
    assert rt.calls == []


def test_wi_m3g_08_gate_a_keyless_item_runs_no_round_trip():
    rt, h, wh = round_tripper(), helper(), Warehouse()
    (q,) = run([keyless()], warehouse=wh, rt=rt, repair=h)
    got = checks(q)
    assert (got["round_trip"].outcome, got["round_trip"].reason, got["round_trip"].detail) == (
        "not_run", "no_key", RT_DETAIL)
    assert rt.calls == [] and wh.calls == []
    assert got["quality"].outcome == "pass" and len(h.asked("question_quality")) == 1  # quality needs no key
    assert (q.qualification.state, q.qualification.reasons, q.qualification.key_at_generate) == ("qualified", [], None)


# --- R5: one family rule, both families known and different -----------------------------------

class NoModel:
    def __call__(self, prompt, payload):
        raise AssertionError("called")


@pytest.mark.parametrize("phraser,rt", [
    (PHRASER, lambda: Model("databricks-claude-opus-4", round_trip_sql=answer(sql=RT_SQL))),  # one family
    ("my-house-model", lambda: round_tripper()),  # the phraser's family unknown
    (PHRASER, lambda: Model("my-other-model", round_trip_sql=answer(sql=RT_SQL))),  # the round trip's unknown
    (None, lambda: round_tripper()),
    (PHRASER, lambda: None),  # no endpoint
    (PHRASER, lambda: NoModel()),  # a completer without a model
    (PHRASER, lambda: Model(None, round_trip_sql=answer(sql=RT_SQL))),
])
def test_wi_m3g_08_gate_a_round_trip_without_a_distinct_model_never_passes(phraser, rt):
    completer, wh = rt(), Warehouse()
    (q,) = run(warehouse=wh, rt=completer, phraser=phraser)
    got = checks(q)["round_trip"]
    assert (got.outcome, got.reason, got.detail.get("undecidable")) == (
        "fail", "undecidable", "round_trip_model_missing")
    assert (q.qualification.state, q.qualification.reasons) == ("excluded", ["round_trip:undecidable"])
    assert q.qualification.repair.attempted is False
    assert wh.round_trips() == [] and (not isinstance(completer, Model) or completer.calls == [])


def test_wi_m3g_08_gate_with_no_endpoint_nothing_qualifies_and_nothing_raises():
    out = run([candidate(1), keyless(2)], rt=None, repair=None)
    assert [q.qualification.state for q in out] == ["excluded", "excluded"]
    assert [q.qualification.reasons for q in out] == [["round_trip:undecidable", "quality:undecidable"],
                                                      ["quality:undecidable"]]
    assert checks(out[1])["quality"].detail == {"model": None, "family": None, "prompt": "question_quality@5",
                                                "undecidable": "quality_model_missing"}


def test_wi_m3g_08_gate_one_model_family_rule():
    from genie_one_eval.contracts import benchmark as bm
    from genie_one_eval.generate import route as rt
    from genie_one_eval.jobs import generate_entry as rg

    from .contract_yaml import load_yaml
    from .test_wi_m3g_08_checks_deterministic import BENCHMARK

    families = load_yaml(BENCHMARK)["model_families"]
    assert bm.MODEL_FAMILIES == tuple((f["family"], tuple(f["tokens"])) for f in families)
    assert gate.model_family is rt.model_family is rg.model_family is bm.model_family
    assert [bm.model_family(m) for m in ("acme/gpt_5.turbo", "vendor.gemini", "x_claude", "a-llama", "gpt4o", 7)] == [
        "openai", "google", "anthropic", "meta", None, None]


# --- quality (Q-05) --------------------------------------------------------------------

@pytest.mark.parametrize("pick,reason", [
    ("judged_unrealistic", "judged_unrealistic"),
    ("judged_ambiguous", "judged_ambiguous"),
    ("hints_answer", "hints_answer"),
    ("pass", None),
])
def test_wi_m3g_08_gate_quality_verdicts_map_to_their_reasons(pick, reason):
    assert gate.QUALITY_CHOICES == ("pass", "judged_unrealistic", "judged_ambiguous", "hints_answer")
    assert gate.QUALITY.choices == gate.QUALITY_CHOICES and "{{ inputs }}" in gate.QUALITY.text  # a judge's prompt
    (q,) = run(repair=None, quality=helper(quality=pick))
    got = checks(q)["quality"]
    assert (got.outcome, got.reason, got.detail) == ("pass" if reason is None else "fail", reason, Q_DETAIL)


@pytest.mark.parametrize("raw,why", [
    (TimeoutError("judge sk-SECRET"), "completer_error"),
    (RuntimeError("gateway"), "completer_error"),
    ("", "unusable_answer"),
    ("Pass", "unusable_answer"),  # the judge adapter gives the choice exactly; anything else isn't one
    ("pass ", "unusable_answer"),
    ("realistic", "unusable_answer"),
    ("undecidable", "unusable_answer"),
    (None, "unusable_answer"),
    (("pass",), "unusable_answer"),  # a tuple: the fake reads a list as answers in turn
    (answer(realistic="yes", one_reading="yes", hints_answer="no", rationale="r"), "unusable_answer"),  # v1's shape
])
def test_wi_m3g_08_gate_an_unusable_quality_answer_never_passes(raw, why):
    h = helper(quality=raw)
    (q,) = run(repair=h)
    got = checks(q)["quality"]
    cause = {"cause": error_class(raw)} if why == "completer_error" else {}  # The class of what the judge raised
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {**Q_DETAIL, "undecidable": why, **cause})
    assert (q.qualification.state, q.qualification.reasons) == ("excluded", ["quality:undecidable"])
    assert h.asked("repair_question") == []  # undecidable: never repaired
    assert "SECRET" not in repr(q.qualification)


def test_wi_m3g_08_gate_quality_has_its_own_slot_and_none_is_undecidable():
    own, h = Model("databricks-gemini-2-5-pro", question_quality=GOOD), helper()
    (q,) = run(repair=h, quality=own)
    assert checks(q)["quality"].detail == {"model": "databricks-gemini-2-5-pro", "family": "google",
                                           "prompt": "question_quality@5"}
    assert len(own.asked("question_quality")) == 1 and h.calls == []
    h = helper()
    (q,) = run(repair=h, quality=None)  # never the repair completer in its place
    got = checks(q)["quality"]
    assert (got.outcome, got.reason, got.detail.get("undecidable")) == ("fail", "undecidable", "quality_model_missing")
    assert h.asked("question_quality") == []


# --- R10: a later candidate holding an earlier one's item_id --------------------------------------

@pytest.mark.parametrize("later", [
    lambda: candidate(1, question="Which region led net revenue?", pattern="revenue.other:lookup"),
    lambda: keyless(1, question="Which region led net revenue?", pattern="revenue.other:lookup"),
])
def test_wi_m3g_08_gate_a_later_item_with_an_earlier_items_id_gets_its_own_checks(later):
    first, second = candidate(1), later()
    rt, h = round_tripper(), helper()
    out = run([first, second], rt=rt, repair=h)
    assert [q.candidate for q in out] == [first, second]
    assert (out[0].qualification.state, out[0].qualification.reasons) == ("qualified", [])
    got = checks(out[1])
    assert (got["duplicate"].outcome, got["duplicate"].reason, got["duplicate"].detail) == (
        "fail", "duplicate_of", {"duplicate_of": first.item_id})
    for name, check in got.items():
        if name != "duplicate":
            want = "no_key" if second.key is None and name in gate.KEY_CHECKS else "duplicate_of"
            assert (check.outcome, check.reason, check.detail) == ("not_run", want, {})
    assert (out[1].qualification.state, out[1].qualification.reasons) == ("excluded", ["duplicate:duplicate_of"])
    assert out[1].qualification.repair.model_dump() == {"attempted": False, "failed_before": ["duplicate"],
                                                        "outcome": None}
    asked = [p["question"] for p in rt.asked("round_trip_sql") + h.asked("question_quality")]
    assert asked == [first.question, first.question]  # no model call for the later one
    item(out[1])


@pytest.mark.parametrize("rebuilt", [lambda: candidate(1), lambda: keyless(1)], ids=["keyed", "keyless"])
def test_wi_m3g_09_a_candidate_a_carried_item_holds_fails_duplicate_with_no_gate_model_call(rebuilt):
    # benchmark 1.7 §5: an item the version carries is earlier than every candidate, and collides by item_id only
    again = rebuilt()
    other = candidate(2, pattern=again.pattern_id)
    rt, h, wh, alone = round_tripper(), helper(quality=GOOD), Warehouse(), Warehouse()
    out = run([again, other], warehouse=wh, rt=rt, repair=h, carried=frozenset({again.item_id}))
    run([other], warehouse=alone)
    assert wh.calls == alone.calls  # nor a warehouse check: its route was checked when it was built
    got = checks(out[0])
    assert (got["duplicate"].outcome, got["duplicate"].reason, got["duplicate"].detail) == (
        "fail", "duplicate_of", {"duplicate_of": again.item_id})
    assert all(c.outcome == "not_run" for n, c in got.items() if n != "duplicate")
    assert (out[0].qualification.state, out[0].qualification.reasons) == ("excluded", ["duplicate:duplicate_of"])
    assert out[0].candidate == again and out[0].qualification.repair.attempted is False
    assert outcome(checks(out[1])["duplicate"]) == ("pass", None)  # the carried rebuild's pattern holds no slot
    assert (out[1].qualification.state, out[1].qualification.reasons) == ("qualified", [])
    asked = [p["question"] for p in rt.asked("round_trip_sql") + h.asked("question_quality") + h.asked("repair_question")]
    assert asked == [other.question, other.question]  # the carried ID's candidate asked nothing
    item(out[0])
    assert outcome(checks(run([rebuilt()])[0])["duplicate"]) == ("pass", None)  # without the carried IDs


# --- R11: every outcome is a BenchmarkItem -----------------------------------------------------

def test_wi_m3g_08_gate_every_outcome_survives_the_benchmark_item_contract():
    outcomes = {
        "qualified": run(),
        "ambiguity_test": run(warehouse=Warehouse(answers={RT_SQL: MISS})),
        "excluded": run(repair=helper(quality=UNREALISTIC, repair=TimeoutError("x"))),
        "qualified keyless": run([keyless()]),
        "excluded keyless": run([keyless()], repair=helper(quality="not json")),
        "excluded duplicate": run([candidate(1), candidate(1, cell_id="cell-2", question="Again?")])[1:],
        "excluded route error": run(warehouse=Warehouse(again=TimeoutError("x"))),
    }
    states = {}
    for name, (q,) in outcomes.items():
        stored = item(q)
        assert stored.qualification == q.qualification and stored.item_id == q.candidate.item_id
        assert (stored.qualification.reasons == []) == (stored.qualification.state == "qualified")
        states[name] = (stored.qualification.state, stored.item_kind, stored.key_strength)
    assert states == {
        "qualified": ("qualified", "keyed", "governed"),
        "ambiguity_test": ("ambiguity_test", "ambiguous", "draft"),
        "excluded": ("excluded", "keyed", "governed"),
        "qualified keyless": ("qualified", "keyed", "draft"),
        "excluded keyless": ("excluded", "keyed", "draft"),
        "excluded duplicate": ("excluded", "keyed", "governed"),
        "excluded route error": ("excluded", "keyed", "governed"),
    }
    assert outcomes["excluded route error"][0].qualification.reasons == ["route_error:TimeoutError"]


# --- batch 4 review P1-1: only a keyed question has a quality rule ------------------------------

UNGATED = {
    # benchmark 1.61 §5b: a keyless out_of_scope or ambiguous item has its kind's own rule (test_f082_special_gate)
    "ambiguous with a key": {"item_kind": "ambiguous", "expect": "clarify", "key_strength": "draft"},
    "follow_up": {"item_kind": "follow_up"},
    "persona": {"item_kind": "persona"},
}


@pytest.mark.parametrize("fields", list(UNGATED.values()), ids=list(UNGATED))
def test_wi_m3g_08_gate_a_kind_with_no_quality_rule_is_never_judged_or_repaired(fields):
    # Its question copies the asset's context too: rewording would be offered to a keyed item.
    c = candidate(question=CONTEXTS[MV], **fields)
    rt, h = round_tripper(), helper()
    (q,) = run([c], rt=rt, repair=h)
    got = checks(q)
    assert outcome(got["leaks_context"]) == ("fail", "question_in_context")
    assert outcome(got["quality"]) == ("fail", "undecidable")
    assert got["quality"].detail["undecidable"] == "kind_not_gated"
    want_rt = ("not_run", "no_key") if c.key is None else ("fail", "undecidable")
    assert outcome(got["round_trip"]) == want_rt
    if c.key is not None:
        assert got["round_trip"].detail["undecidable"] == "kind_not_gated"
    assert rt.calls == [] and h.calls == []  # no model judged it, and no rewording was offered
    assert q.qualification.state == "excluded" and "quality:undecidable" in q.qualification.reasons
    assert q.qualification.repair.attempted is False and q.candidate == c


def test_wi_m3g_08_gate_an_ambiguity_test_is_ambiguous_by_contract():
    (q,) = run(warehouse=Warehouse(answers={RT_SQL: MISS}))
    stored = item(q).model_dump(mode="json")
    with pytest.raises(ValueError, match="ambiguity_test"):
        BenchmarkItem.model_validate({**stored, "item_kind": "keyed", "expect": "answer", "key_strength": "governed"})
    qualification = stored["qualification"]
    for reasons in ([], ["quality:hints_answer"], ["round_trip:key_not_reproduced", "quality:hints_answer"]):
        with pytest.raises(ValueError, match="reason"):
            BenchmarkItem.model_validate({**stored, "qualification": {**qualification, "reasons": reasons}})
