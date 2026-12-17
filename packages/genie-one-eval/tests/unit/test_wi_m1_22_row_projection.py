"""The row check matches by projection (question_set.yaml@1.1).

Synthetic answers only; qa's fixtures from the human's runs are theirs.
"""

import itertools
from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Column, Observation, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question, QuestionSetError, load_question_set
from genie_one_eval.scorers import exact
from genie_one_eval.scorers.exact import ReferenceResult, row_match

ANSWER_COLS = [("origin", "STRING"), ("destination", "STRING"), ("year", "INT"), ("load_factor_pct", "DOUBLE"), ("flights", "BIGINT")]
ANSWER_ROW = ["SNA", "SFO", "2025", "90.6", "1234"]
ONE_VALUE = ReferenceResult(columns=[{"name": "v", "type_text": "DOUBLE"}], rows=[["90.60"]])


def _result(item_id, cols, rows, row_count=None):
    return QueryResult(
        item_id=item_id,
        columns=[Column(name=n, type_text=t) for n, t in cols],
        row_count=len(rows) if row_count is None else row_count,
        rows_sample=rows,
        rows_hash="0" * 64,
    )


def _obs(*results):
    return Observation(
        run_id="r", question_id="q1", repeat=1, identity="app", status="completed", polls=3,
        asked_at=datetime(2026, 10, 30, tzinfo=timezone.utc),
        query_items=[QueryItem(item_id=r.item_id, sql="SELECT 1") for r in results],
        result=list(results),
    )


def _question(**kw):
    return Question(id="q1", question="Load factor?", reference_sql="SELECT 1", **kw)


# --- AC-WI-M1-22.1 -------------------------------------------------------------------------------


def test_wi_m1_22_one_value_reference_found_in_a_five_column_answer_passes():
    """G-JDG-01: ADR-034's projection rule."""
    s = row_match(_obs(_result("i1", ANSWER_COLS, [ANSWER_ROW])), _question(), ONE_VALUE)
    assert (s.outcome, s.reason) == ("pass", None)
    assert s.evidence == {"match": "projection", "item_id": "i1", "columns": [{"reference": 0, "answer": 3}], "compared": "rows"}


def test_wi_m1_22_equal_width_answer_in_another_column_order_passes_with_the_mapping():
    ref = ReferenceResult(columns=[{"name": "a", "type_text": "BIGINT"}, {"name": "b", "type_text": "STRING"}],
                          rows=[["1", "x"], ["2", "y"]])
    s = row_match(_obs(_result("i1", [("b", "STRING"), ("a", "BIGINT")], [["y", "2"], ["x", "1"]])), _question(), ref)
    assert s.outcome == "pass" and s.evidence["columns"] == [{"reference": 0, "answer": 1}, {"reference": 1, "answer": 0}]


_AB = [{"name": "a", "type_text": "STRING"}, {"name": "b", "type_text": "STRING"}]
# (answer columns, answer rows, reference, question): passes and fails of each kind, both rules.
RELATED = [
    (ANSWER_COLS, [ANSWER_ROW], ONE_VALUE, {}),
    (ANSWER_COLS, [["SNA", "SFO", "2025", "90.5", "1234"]], ONE_VALUE, {}),
    (ANSWER_COLS, [ANSWER_ROW, ANSWER_ROW], ONE_VALUE, {}),
    ([("b", "STRING"), ("a", "BIGINT")], [["y", "2"], ["x", "1"]],
     ReferenceResult(columns=[{"name": "a", "type_text": "BIGINT"}, {"name": "b", "type_text": "STRING"}],
                     rows=[["1", "x"], ["2", "y"]]), {}),
    ([("x", "STRING"), ("y", "STRING"), ("z", "STRING")], [["a", "d", "z"], ["c", "b", "z"]],
     ReferenceResult(columns=_AB, rows=[["a", "b"], ["c", "d"]]), {}),
    ([("x", "STRING"), ("y", "STRING"), ("z", "STRING")], [["SNA", "SFO", "SNA"]],
     ReferenceResult(columns=_AB, rows=[["SNA", "SNA"]]), {}),
    ([("k", "STRING"), ("v", "BIGINT")], [["b", "2"], ["a", "1"]],
     ReferenceResult(columns=[{"name": "v", "type_text": "BIGINT"}], rows=[["1"], ["2"]]), {}),
    (ANSWER_COLS, [ANSWER_ROW], ReferenceResult(columns=[{"name": n, "type_text": t} for n, t in ANSWER_COLS],
                                                rows=[ANSWER_ROW]), {"rows_match": "exact"}),
    (ANSWER_COLS, [ANSWER_ROW], ONE_VALUE, {"rows_match": "exact"}),
    ([("a", "STRING"), ("b", "STRING")], [["c", "d"], ["a", "b"], ["e", "f"]],
     ReferenceResult(columns=_AB, rows=[["a", "b"], ["c", "d"], ["e", "f"]]), {"rows_match": "exact"}),
    ([("a", "STRING"), ("b", "STRING")], [["c", "d"], ["a", "x"], ["e", "f"]],
     ReferenceResult(columns=_AB, rows=[["a", "b"], ["c", "d"], ["e", "f"]]), {"rows_match": "exact"}),
]


def _verdict(s):
    """Everything a row match decides, with column names left out (evidence names a reference column), and
    the first differing row, which points the reader at the answer's rows in their own order."""
    items = [{k: (v["index"] if k == "unmatched_reference_column" and v else v) for k, v in item.items()
              if k != "first_difference"} for item in s.evidence.get("items", [])]
    return s.outcome, s.reason, s.evidence.get("match"), s.evidence.get("columns"), s.evidence.get("item_id"), items


@pytest.mark.parametrize("cols, rows, ref, kw", RELATED)
def test_wi_m1_22_renaming_columns_alike_in_answer_and_reference_changes_no_row_match(cols, rows, ref, kw):
    """MR-JDG-01: one renaming of every name, applied to the answer and the reference alike."""
    names = sorted({n for n, _ in cols} | {c["name"] for c in ref.columns})
    new = {n: f"renamed_{i}" for i, n in enumerate(reversed(names))}
    renamed = ReferenceResult(columns=[{**c, "name": new[c["name"]]} for c in ref.columns], rows=ref.rows)
    before = row_match(_obs(_result("i1", cols, rows)), _question(**kw), ref)
    after = row_match(_obs(_result("i1", [(new[n], t) for n, t in cols], rows)), _question(**kw), renamed)
    assert _verdict(after) == _verdict(before)


@pytest.mark.parametrize("cols, rows, ref, kw", RELATED)
def test_wi_m1_22_permuting_an_answers_rows_changes_no_row_match(cols, rows, ref, kw):
    """MR-JDG-02, both rules: an answer's rows in every order, the question not order sensitive."""
    before = row_match(_obs(_result("i1", cols, rows)), _question(**kw), ref)
    for order in itertools.permutations(rows):
        assert _verdict(row_match(_obs(_result("i1", cols, list(order))), _question(**kw), ref)) == _verdict(before)


# --- AC-WI-M1-22.2 -------------------------------------------------------------------------------


def test_wi_m1_22_wrong_value_fails_rows_differ_naming_the_reference_column():
    wrong = ["SNA", "SFO", "2025", "90.5", "1234"]
    s = row_match(_obs(_result("i1", ANSWER_COLS, [wrong])), _question(), ONE_VALUE)
    assert (s.outcome, s.reason) == ("fail", "rows_differ")
    (item,) = s.evidence["items"]
    assert item["unmatched_reference_column"] == {"index": 0, "name": "v"}


def test_wi_m1_22_fewer_answer_columns_or_another_row_count_fail_with_their_reason():
    two = ReferenceResult(columns=[{"name": "a", "type_text": "STRING"}, {"name": "v", "type_text": "DOUBLE"}],
                          rows=[["SNA", "90.6"]])
    narrow = row_match(_obs(_result("i1", [("v", "DOUBLE")], [["90.6"]])), _question(), two)
    assert (narrow.outcome, narrow.reason) == ("fail", "column_count")
    rows = row_match(_obs(_result("i1", ANSWER_COLS, [ANSWER_ROW, ANSWER_ROW])), _question(), ONE_VALUE)
    assert (rows.outcome, rows.reason) == ("fail", "row_count")


def test_wi_m1_22_order_sensitive_projection_compares_rows_as_a_list():
    ref = ReferenceResult(columns=[{"name": "v", "type_text": "BIGINT"}], rows=[["1"], ["2"]])
    answer = _result("i1", [("k", "STRING"), ("v", "BIGINT")], [["b", "2"], ["a", "1"]])
    assert row_match(_obs(answer), _question(), ref).outcome == "pass"
    s = row_match(_obs(answer), _question(order_sensitive=True), ref)
    assert (s.outcome, s.reason) == ("fail", "rows_differ")


# --- AC-WI-M1-22.3 -------------------------------------------------------------------------------


def test_wi_m1_22_values_from_different_rows_dont_combine():
    ref = ReferenceResult(columns=[{"name": "a", "type_text": "STRING"}, {"name": "b", "type_text": "STRING"}],
                          rows=[["a", "b"], ["c", "d"]])
    mixed = _result("i1", [("x", "STRING"), ("y", "STRING"), ("z", "STRING")], [["a", "d", "z"], ["c", "b", "z"]])
    s = row_match(_obs(mixed), _question(), ref)
    assert (s.outcome, s.reason) == ("fail", "rows_differ")
    assert s.evidence["items"][0]["unmatched_reference_column"] is None  # each column alone matches
    aligned = _result("i1", [("x", "STRING"), ("y", "STRING"), ("z", "STRING")], [["a", "b", "z"], ["c", "d", "z"]])
    assert row_match(_obs(aligned), _question(), ref).outcome == "pass"


def test_wi_m1_22_two_reference_columns_need_two_distinct_answer_columns():
    ref = ReferenceResult(columns=[{"name": "a", "type_text": "STRING"}, {"name": "b", "type_text": "STRING"}],
                          rows=[["SNA", "SNA"]])
    once = _result("i1", [("x", "STRING"), ("y", "STRING")], [["SNA", "SFO"]])
    assert row_match(_obs(once), _question(), ref).reason == "rows_differ"
    twice = _result("i1", [("x", "STRING"), ("y", "STRING"), ("z", "STRING")], [["SNA", "SFO", "SNA"]])
    assert row_match(_obs(twice), _question(), ref).evidence["columns"] == [{"reference": 0, "answer": 0}, {"reference": 1, "answer": 2}]


def test_wi_m1_22_one_mapping_per_item_and_any_item_may_pass():
    good = _result("good", ANSWER_COLS, [ANSWER_ROW])
    bad = _result("bad", [("v", "DOUBLE")], [["1.0"]])
    s = row_match(_obs(bad, good), _question(), ONE_VALUE)
    assert s.outcome == "pass" and s.evidence["item_id"] == "good"


# --- AC-WI-M1-22.4 -------------------------------------------------------------------------------


def test_wi_m1_22_rows_match_exact_keeps_the_equal_shape_rule():
    s = row_match(_obs(_result("i1", ANSWER_COLS, [ANSWER_ROW])), _question(rows_match="exact"), ONE_VALUE)
    assert (s.outcome, s.reason) == ("fail", "column_count")
    same = ReferenceResult(columns=[{"name": n, "type_text": t} for n, t in ANSWER_COLS], rows=[ANSWER_ROW])
    s = row_match(_obs(_result("i1", ANSWER_COLS, [ANSWER_ROW])), _question(rows_match="exact"), same)
    assert s.outcome == "pass" and s.evidence["match"] == "exact" and s.evidence["columns"][4] == {"reference": 4, "answer": 4}


def test_wi_m1_22_rows_match_loads_defaults_and_rejects_another_value_naming_it():
    base = "schema_version: 1\nscope: demo\nkind: target\nquestions:\n  - id: q1\n    question: Load factor?\n"
    assert load_question_set(base.encode()).question_set.questions[0].rows_match == "projection"
    exact_set = load_question_set((base + "    rows_match: exact\n").encode()).question_set
    q = exact_set.questions[0]
    assert q.rows_match == "exact"
    # Stored in questions.expectations_json, and read back the way grade does.
    stored = {k: v for k, v in q.expectations().items() if k != "schema_version"}
    assert Question(id=q.id, question=q.question, **stored).rows_match == "exact"
    with pytest.raises(QuestionSetError) as e:
        load_question_set((base + "    rows_match: fuzzy\n").encode())
    assert e.value.path == "questions[0].rows_match"


# --- AC-WI-M1-22.5 -------------------------------------------------------------------------------


def test_wi_m1_22_large_answer_of_another_width_is_projection_too_large():
    big_ref = ReferenceResult(columns=[{"name": "v", "type_text": "BIGINT"}], rows=[[str(i)] for i in range(250)])
    sample = [["k", str(i), "x", "y", "z"] for i in range(200)]
    big = _result("i1", [("k", "STRING"), ("v", "BIGINT"), ("x", "STRING"), ("y", "STRING"), ("z", "STRING")], sample, row_count=250)
    s = row_match(_obs(big), _question(), big_ref)
    assert (s.outcome, s.reason) == ("not_evaluable", "projection_too_large")
    # Another item failing outright doesn't turn the unknown into a fail.
    other = _result("i2", [("v", "BIGINT")], [["1"]])
    assert row_match(_obs(other, big), _question(), big_ref).reason == "projection_too_large"


def test_wi_m1_22_an_impossible_injective_match_is_refused_without_searching(monkeypatch):
    # Review r2 P1: 1 row, 10 reference columns of one value, but only 9 answer columns hold it.
    # Unpruned, the search walks 9! partial assignments. The matching check refuses it first.
    ref = ReferenceResult(columns=[{"name": f"r{j}", "type_text": "STRING"} for j in range(10)], rows=[["v"] * 10])
    answer = _result("i1", [(f"a{k}", "STRING") for k in range(12)], [["v"] * 9 + ["w", "w", "w"]])
    steps = []
    monkeypatch.setattr(exact, "MAX_EXPANSIONS", 0)  # any search step at all would overflow
    monkeypatch.setattr(exact, "_has_injective_assignment",
                        lambda c, real=exact._has_injective_assignment: steps.append(1) or real(c))
    s = row_match(_obs(answer), _question(), ref)
    assert (s.outcome, s.reason) == ("fail", "rows_differ") and steps == [1]


def test_wi_m1_22_every_search_step_counts_against_the_limit(monkeypatch):
    # A feasible column matching whose rows break only at the last column: no complete mapping is
    # ever reached, so only a limit on every step can stop a wide version of it.
    ref = ReferenceResult(columns=[{"name": n, "type_text": "STRING"} for n in "abc"], rows=[["a", "x", "p"], ["b", "y", "q"]])
    cols = [(f"{n}{i}", "STRING") for n in "abc" for i in range(3)]  # each reference column has 3 look-alikes
    rows = [["a"] * 3 + ["x"] * 3 + ["q"] * 3, ["b"] * 3 + ["y"] * 3 + ["p"] * 3]
    answer = _result("i1", cols, rows)
    assert row_match(_obs(answer), _question(), ref).reason == "rows_differ"
    monkeypatch.setattr(exact, "MAX_EXPANSIONS", 5)
    s = row_match(_obs(answer), _question(), ref)
    assert (s.outcome, s.reason) == ("not_evaluable", "projection_too_large")
    assert s.evidence["items"][0]["search_steps"] == 5
