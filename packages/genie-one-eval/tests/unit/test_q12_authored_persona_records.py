"""Lane Q12 (mlflow_conventions 1.39, F-105's seam): an authored benchmark record carries its question's per-persona
expectations, and the reader gives them back, so a run of the saved version grades each persona against its own ground
truth. A question with none writes the record exactly as before. Synthetic data only."""

from __future__ import annotations

import numpy as np

from genie_one_eval.contracts.question_set import Question, parse_question_set
from genie_one_eval.datasets import mlflow_uc

EMEA = "syn_cat.syn_fin.mv_revenue_emea"


def _question(personas: dict | None) -> Question:
    doc = {"id": "q-syn", "question": "What was net revenue last quarter?", "expected_answer": "About 3.9 million."}
    if personas is not None:
        doc["personas"] = personas
    return parse_question_set({"schema_version": 1, "scope": "syn", "kind": "target", "questions": [doc]}).questions[0]


PERSONAS = {"emea": {"expect": "answer", "expected_answer": "About 1.2 million.", "expected_facts": ['"1.2 million"'],
                     "expected_sources": [{"kind": "table_or_metric_view", "ref": EMEA, "name": "EMEA revenue"}]},
            "outsider": {"expect": "refusal"}}


def test_q12_a_record_carries_each_persona_s_expectation_and_reads_back_as_the_question_s_personas():
    record = mlflow_uc.authored_record(_question(PERSONAS), origin="chat")
    question, _ = mlflow_uc.question_from_record(record, "target")
    emea = question.personas["emea"]
    assert (emea.expect, emea.expected_answer, emea.expected_facts) == ("answer", "About 1.2 million.", ['"1.2 million"'])
    assert [(s.kind, s.ref, s.name) for s in emea.expected_sources] == [("table_or_metric_view", EMEA, "EMEA revenue")]
    assert question.personas["outsider"].expect == "refusal"
    assert question.personas["outsider"].expected_answer is None


def test_q12_a_record_read_back_from_a_frame_with_numpy_lists_still_reads_its_personas():
    record = mlflow_uc.authored_record(_question(PERSONAS), origin="chat")
    entry = record["expectations"]["personas"]["emea"]
    entry["expected_facts"] = np.array(entry["expected_facts"], dtype=object)
    question, _ = mlflow_uc.question_from_record(record, "target")
    assert question.personas["emea"].expected_facts == ['"1.2 million"']


def test_q12_a_question_without_personas_writes_the_record_as_before():
    record = mlflow_uc.authored_record(_question(None), origin="chat")
    assert "personas" not in record["expectations"]
    assert mlflow_uc.question_from_record(record, "target")[0].personas is None


def test_q12_a_draft_opened_from_the_version_reads_the_personas_as_a_draft_question_holds_them():
    fields = mlflow_uc.record_persona_fields(mlflow_uc.authored_record(_question(PERSONAS), origin="chat"))
    assert fields["emea"]["expected_answer"] == "About 1.2 million."
    assert fields["outsider"] == {"expect": "refusal"}
    assert mlflow_uc.record_persona_fields(mlflow_uc.authored_record(_question(None), origin="chat")) == {}
