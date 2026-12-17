"""An authored benchmark item as an MLflow record, and back (mlflow_conventions datasets.benchmark 1.31).

The expected answer travels as MLflow's expected_response; origin and the grading tags ride on the record's tags, and the
reader gives them back: as a Question for a run, as an item for the Benchmark screen."""

from __future__ import annotations

from genie_one_eval.contracts.question_set import ExpectedSource, Question
from genie_one_eval.datasets import mlflow_uc


def _question() -> Question:
    return Question(id="q-net-revenue", question="What was net revenue last quarter?",
                    expected_answer="Net revenue was 3.9 million dollars.",
                    expected_sources=[ExpectedSource(kind="table_or_metric_view", ref="main.finance.revenue")])


def test_an_authored_record_carries_the_answer_as_expected_response_and_the_grading_tags():
    record = mlflow_uc.authored_record(_question(), origin="chat", graded_by="1234", verdict_trace_id="tr-1",
                                       verdict_assessment_id="a-1")
    assert record["inputs"] == {"question": "What was net revenue last quarter?", "question_id": "q-net-revenue"}
    assert record["expectations"]["expected_response"] == "Net revenue was 3.9 million dollars."
    assert "expected_answer" not in record["expectations"]
    assert record["tags"] == {"origin": "chat", "graded_by": "1234", "verdict_trace_id": "tr-1",
                              "verdict_assessment_id": "a-1"}
    assert "set_kind" not in record["tags"]  # a benchmark record's name implies its kind (1.25a)


def test_an_ungraded_record_leaves_the_grading_tags_out():
    record = mlflow_uc.authored_record(_question(), origin="csv")
    assert record["tags"] == {"origin": "csv"}


def test_the_reader_maps_an_authored_record_back():
    record = mlflow_uc.authored_record(_question(), origin="chat", graded_by="1234", verdict_trace_id="tr-1",
                                       verdict_assessment_id="a-1")
    question, kind = mlflow_uc.question_from_record(record, "target")
    assert kind == "target"
    assert question.expected_answer == "Net revenue was 3.9 million dollars."
    assert question.provenance is not None and question.provenance.origin == "chat"
    item = mlflow_uc.record_fields(record)
    assert item["expected_answer"] == "Net revenue was 3.9 million dollars."
    assert (item["origin"], item["graded_by"], item["verdict_trace_id"], item["verdict_assessment_id"]) == (
        "chat", "1234", "tr-1", "a-1")
    assert item["expected_sources"] == [{"kind": "table_or_metric_view", "ref": "main.finance.revenue"}]


def test_a_generated_record_with_no_origin_reads_as_generated():
    record = {"inputs": {"question": "How many orders?", "question_id": "g-1"},
              "expectations": {"reference_sql": "SELECT 1"}, "tags": {"item_kind": "keyed"}}
    question, _ = mlflow_uc.question_from_record(record, "target")
    assert question.provenance is None  # a generated question takes its stored item's provenance (run_keys)
    assert mlflow_uc.record_origin(record) == "generated"
    assert mlflow_uc.record_fields(record)["origin"] == "generated"
