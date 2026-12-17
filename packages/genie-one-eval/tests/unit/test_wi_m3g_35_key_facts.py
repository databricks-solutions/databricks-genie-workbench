"""benchmark 1.35 key_facts (the human's choice 2026-11-24, after run 6): a generated item's expected facts at grade.

A generated item whose key_strength is in calibration_strengths and whose key (the reference result grade holds for
it) has 1 to KEY_FACTS_MAX_ROWS rows gets one fact per key row, in the key's row order: text values in double quotes,
numbers as written, so facts_match reads exactly those values. Any other generated item has no facts; a curated
question keeps its own. Synthetic data only: the keys below are made up.
"""

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from genie_one_eval.contracts.benchmark import CALIBRATION_STRENGTHS, KEY_FACTS_MAX_ROWS
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers.exact import ReferenceResult
from genie_one_eval.scorers.facts import NO_EXPECTED_FACTS, VALUES_FOUND, expected_values, facts_verdict, with_key_facts

from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: F401 (the fixture)

COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "orders", "type_text": "BIGINT"},
           {"name": "share_pct", "type_text": "DOUBLE"}, {"name": "revenue", "type_text": "DECIMAL(18,2)"}]
ROWS = [["North", "1204", "41.5", "98000.50"], ["South", "877", "30.25", "-120.00"], ["East", "15", "0.5", "7"],
        ["West", "3", "0.125", "1"]]


def _key(n: int) -> ReferenceResult:
    return ReferenceResult(columns=COLUMNS, rows=[list(r) for r in ROWS[:n]])


def _item(key_strength="certified", facts=()) -> Question:
    return Question(id="g-00000000000000a1", question="Which regions sold the most?", reference_sql="SELECT 1",
                    key_strength=key_strength, expected_facts=list(facts))


def _obs(answer: str) -> Observation:
    return Observation(run_id="r", question_id="g-00000000000000a1", repeat=1, identity="app", status="completed",
                       asked_at=datetime(2026, 11, 24, tzinfo=UTC), polls=1, final_answer=answer)


def test_wi_m3g_35_a_one_row_certified_key_gives_one_fact():
    q = with_key_facts(_item(), _key(1))
    assert q.expected_facts == ['"North", 1204, 41.5, 98000.50']


def test_wi_m3g_35_a_three_row_key_gives_one_fact_per_row_in_the_keys_row_order():
    assert KEY_FACTS_MAX_ROWS == 3
    q = with_key_facts(_item("defined"), _key(3))
    assert q.expected_facts == ['"North", 1204, 41.5, 98000.50', '"South", 877, 30.25, -120.00', '"East", 15, 0.5, 7']


def test_wi_m3g_35_a_four_row_key_gives_no_facts():
    q = with_key_facts(_item(), _key(4))
    assert q.expected_facts == []
    assert facts_verdict(q, _obs("North 1204"))[1] == NO_EXPECTED_FACTS


@pytest.mark.parametrize("strength", sorted(CALIBRATION_STRENGTHS))
def test_wi_m3g_35_every_calibration_strength_gets_facts(strength):
    assert with_key_facts(_item(strength), _key(1)).expected_facts == ['"North", 1204, 41.5, 98000.50']


@pytest.mark.parametrize("strength", ["inferred", "corroborated", "routing"])
def test_wi_m3g_35_an_inferred_item_gets_no_facts_and_never_keeps_any_of_its_own(strength):
    assert with_key_facts(_item(strength), _key(1)).expected_facts == []
    assert with_key_facts(_item(strength, facts=['"planted" 5']), _key(1)).expected_facts == []


def test_wi_m3g_35_a_curated_question_keeps_its_own_facts_untouched():
    curated = Question(id="q13", question="Which route?", reference_sql="SELECT 1", expected_facts=['"SNA" 90.6'])
    assert with_key_facts(curated, _key(1)) is curated
    bare = Question(id="q01", question="How many?", reference_sql="SELECT 1")
    assert with_key_facts(bare, _key(1)).expected_facts == []


def test_wi_m3g_35_a_generated_items_own_facts_are_replaced_by_its_keys():
    assert with_key_facts(_item(facts=['"other" 1']), _key(1)).expected_facts == ['"North", 1204, 41.5, 98000.50']


@pytest.mark.parametrize("reference", [
    None,
    ReferenceResult(error="TABLE_OR_VIEW_NOT_FOUND"),
    ReferenceResult(columns=COLUMNS, rows=[list(ROWS[0])], error="the statement failed"),
    ReferenceResult(columns=COLUMNS, rows=[list(ROWS[0])], error="denied", no_access=True, object="t"),
    ReferenceResult(columns=COLUMNS, rows=[]),
], ids=["no_reference", "errored", "errored_with_rows", "no_access", "empty"])
def test_wi_m3g_35_an_errored_missing_or_empty_key_gives_no_facts(reference):
    assert with_key_facts(_item(), reference).expected_facts == []


@pytest.mark.parametrize("row", [
    ['Say "hi"', "1", "1", "1"],  # a quote inside a text value can't be read back as that value
    [None, None, None, None],  # a row with no value names nothing
    ["", " ", None, None],
], ids=["quote_in_text", "all_null", "blank_text"])
def test_wi_m3g_35_an_unreadable_key_gives_no_facts(row):
    assert with_key_facts(_item(), ReferenceResult(columns=COLUMNS, rows=[row])).expected_facts == []


def test_wi_m3g_35_the_facts_round_trip_through_facts_matchs_value_extraction():
    """Each fact's numbers and quoted strings, as facts_match reads them, are exactly its key row's values."""
    tricky = [["Q3 2026 - Lisbon", "-42", "3.9", "1E+3"],  # a text holding numbers; a number in exponent form
              ["$5M, 10% off", "0", "12.50", "1000"],  # a text holding a currency, a scale word and a percent
              ["São Paulo", "7", None, "2.5e-3"]]  # a null cell names nothing
    key = ReferenceResult(columns=COLUMNS, rows=tricky)
    facts = with_key_facts(_item(), key).expected_facts
    want = [(["Q3 2026 - Lisbon"], [Decimal("-42"), Decimal("3.9"), Decimal("1000")]),
            (["$5M, 10% off"], [Decimal("0"), Decimal("12.50"), Decimal("1000")]),
            (["São Paulo"], [Decimal("7"), Decimal("0.0025")])]
    got = [(strings, [n.value for n in numbers]) for numbers, strings in map(expected_values, facts)]
    assert got == want
    # each number at the precision the key writes it in: 12.50 is matched by 12.50, not by 12.5x
    assert [n.quantum for n in expected_values(facts[1])[0]] == [Decimal(1), Decimal("0.01"), Decimal(1)]


def test_wi_m3g_35_a_numeric_cell_that_isnt_one_number_gives_no_facts():
    """"1,000" in a DECIMAL column is no number the warehouse writes; read back it'd be one value or two, so the key
    is unreadable rather than a guess."""
    key = ReferenceResult(columns=COLUMNS, rows=[["South", "0", "12.50", "1,000"]])
    assert with_key_facts(_item(), key).expected_facts == []


def test_wi_m3g_35_an_answer_stating_the_key_is_values_found_and_one_missing_a_value_fails():
    q = with_key_facts(_item(), _key(2))
    # a number the key writes bare matches any currency but no percentage (the facts check's own rule)
    found = "North had 1,204 orders (share 41.5, $98,000.50); South had 877 (share 30.25, -$120.00)."
    assert facts_verdict(q, _obs(found))[1] == VALUES_FOUND
    outcome, reason, evidence = facts_verdict(q, _obs("North had 1,204 orders (share 41.5, $98,000.50)."))
    assert (outcome, reason) == ("fail", "expected_value_missing")
    assert "South" in evidence["missing_values"] and "877" in evidence["missing_values"]


def _graded(fake_mlflow, monkeypatch):
    """The prepare test's generated version (Certified q13, Defined q01, Inferred q02) run through grade with keys of
    one row each; MLflow's fake and every evaluate call's questions are kept."""
    from genie_one_eval.scorers import run as scorers_run

    from .test_wi_m3g_11_benchmark_prepare import SMALL_KEYS, _graded_benchmark_run

    fakes, evaluated = [], []
    real_evaluate = scorers_run.evaluate_run

    def evaluate(**kw):
        evaluated.extend(kw["questions"])
        return real_evaluate(**kw)

    monkeypatch.setattr(scorers_run, "evaluate_run", evaluate)
    s, w, _ = _graded_benchmark_run(lambda **kw: fakes.append(fake_mlflow(**kw)) or fakes[-1], monkeypatch,
                                    keys=SMALL_KEYS)
    return s, w, fakes[0], evaluated


KEY_FACTS = {"q13": '"SNA", "SFO", 90.6', "q01": "21932"}  # SMALL_KEYS' rows as facts


def test_wi_m3g_35_grade_gives_a_certified_or_defined_item_its_keys_facts_and_stores_them_nowhere(fake_mlflow,
                                                                                                 monkeypatch):
    from .test_wi_m3g_11_benchmark_prepare import Q01, Q02, Q13

    s, w, f, evaluated = _graded(fake_mlflow, monkeypatch)
    run_id = w.engine.table("runs").rows[0]["run_id"]
    facts = {(r["question_id"], int(r["repeat"])): r["reason"] for r in s.store.scores(run_id)
             if r["check_id"] == "facts_match" and int(r["repeat"]) >= 1}
    assert facts and {r for (q, _), r in facts.items() if q in (Q13, Q01)} == {VALUES_FOUND}
    assert {r for (q, _), r in facts.items() if q == Q02} == {NO_EXPECTED_FACTS}  # Inferred: none, 1-row key or not
    # stored nowhere: not in questions.expectations_json, benchmark_items, the dataset, or evaluate's expectations
    questions = w.engine.table("questions").rows
    assert questions and all(json.loads(r["expectations_json"])["expected_facts"] == [] for r in questions)
    for name in ("questions", "benchmark_items"):
        rows = w.engine.table(name).rows
        assert rows and not [r for r in rows for fact in KEY_FACTS.values() if any(fact in str(v) for v in r.values())]
    records = [record for ds in f.datasets.values() for record in ds.rows]
    assert records and all(not record["expectations"].get("expected_facts") for record in records)
    assert not [r for r in records for fact in KEY_FACTS.values() if fact in json.dumps(r)]
    assert evaluated and all(q.expected_facts == [] for q in evaluated)


def test_wi_m3g_35_a_recommendation_quoting_a_key_fact_or_its_values_is_refused():
    """The facts come from key rows, which the firewall's corpus holds as reference values (grade builds it from the
    questions as stored and the references it read): a text quoting a fact, or any one of its values, never ships."""
    from genie_one_eval.pipeline import firewall_corpus
    from genie_one_eval.recommend.firewall import CORPUS_NUMBER, CORPUS_TEXT, gate

    item = _item()
    key = _key(3)
    corpus = firewall_corpus([item], [], [], {item.id: key})  # the item as stored: no facts of its own
    facts = with_key_facts(item, key).expected_facts
    texts = [f"Add a note: {fact}." for fact in facts]
    texts += [f"Describe the column as {v}." for row in key.rows for v in row]
    reasons = {gate(t, corpus, lever="table_comment", owner_role=None) for t in texts}
    assert reasons <= {CORPUS_TEXT, CORPUS_NUMBER} and None not in reasons
    assert gate("Describe the region column as the sales territory.", corpus, lever="table_comment",
                owner_role=None) is None


def test_wi_m3g_35_python_typed_cells_are_written_as_numbers_and_text():
    key = ReferenceResult(columns=[{"name": "a", "type_text": "STRING"}, {"name": "b", "type_text": "BIGINT"},
                                   {"name": "c", "type_text": "DOUBLE"}, {"name": "d", "type_text": "BOOLEAN"},
                                   {"name": "e", "type_text": "DATE"}],
                          rows=[["x", 12, 0.25, True, "2026-01-31"]])
    (fact,) = with_key_facts(_item(), key).expected_facts
    numbers, strings = expected_values(fact)
    assert [n.value for n in numbers] == [Decimal("12"), Decimal("0.25")]
    assert strings == ["x", "True", "2026-01-31"]
