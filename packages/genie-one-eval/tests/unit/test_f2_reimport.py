"""F2 defect (found on dev): a Chat-saved question set re-imported at the same version fails at
``dataset_import`` (ValueError, "holds a record that isn't this YAML's"). A record with no expected answer, facts
or sources is written with empty and null expectations; the read-back of those is not the written form, so
``same_record`` differs between the write and the re-read. These tests run the import twice through the fake,
which reads records back as Unity Catalog does (the ``uc_observed`` read-back, observed on dev 2026-12-04; READBACKS
in test_wi_m2_03_datasets_and_experiment.py).

Synthetic data only. MLflow is the wi_m2_03 fake.
"""

import math

import pytest
import yaml

from genie_one_eval.contracts.question_set import load_question_set
from genie_one_eval.contracts.run import dataset_ref
from genie_one_eval.datasets.mlflow_uc import import_question_set, read_pinned, records, same_record

from .test_wi_m2_03_datasets_and_experiment import _read_back, fake_mlflow  # noqa: F401 (the fixture)

# The read-back the re-import tests run under: Unity Catalog's, as observed on dev (see READBACKS in the fake).
REAL_READBACKS = ("uc_observed",)
SOURCE = {"kind": "table_or_metric_view", "ref": "demo_catalog.demo_commercial_gold.t100_segment"}
PROVENANCE = {"schema_version": 1, "origin": "chat", "source": None}


def _set(*questions):
    doc = {"schema_version": 1, "scope": "chat-questions", "kind": "target", "contract_version": "1.11",
           "description": "Chat questions", "questions": list(questions)}
    return load_question_set(yaml.safe_dump(doc, sort_keys=False).encode())


def _q(**kw):
    return {"id": "q1", "question": "How many flights did Southwest fly in 2024?", **kw}


# The five no-op cases from the defect, plus the brief's own YAML (an answerless question with chat provenance).
CASES = {
    "answerless": _q(),
    "facts_only": _q(expected_facts=["The count is 42."]),  # 1.11: a fact names a number or a quoted value
    "sources_only": _q(expected_sources=[SOURCE]),
    "expected_answer_only": _q(expected_answer="Synthetic answer, read by a person, never graded."),
    "chat_provenance": _q(provenance=PROVENANCE),
    "brief_yaml": _q(provenance=PROVENANCE),
}


def _name(loaded):
    return dataset_ref("main", "genie_one_eval", "chat-questions", "target", version=loaded.version)


def _import(loaded):
    return import_question_set(loaded.question_set, "main", "genie_one_eval", "101", version=loaded.version)


@pytest.mark.parametrize("readback", REAL_READBACKS)
@pytest.mark.parametrize("case", sorted(CASES))
def test_f2_a_reimport_of_a_question_with_empty_or_null_expectations_is_a_no_op(fake_mlflow, readback, case):
    f = fake_mlflow(readback=readback)
    loaded = _set(CASES[case])
    _import(loaded)  # the first import writes the version's dataset
    ds = f.datasets[_name(loaded)]
    assert ds.merges == 1 and len(ds.rows) == 1
    digest, dataset_id = ds.digest, ds.dataset_id
    f.calls.clear()
    _import(loaded)  # the re-import: its records are this YAML's, so nothing is written
    assert f.calls == ["get_dataset", "to_df"]
    assert (ds.merges, ds.digest, ds.dataset_id) == (1, digest, dataset_id)


@pytest.mark.parametrize("readback", REAL_READBACKS)
def test_f2_a_truly_different_record_is_still_refused(fake_mlflow, readback):
    """The fix normalises empty and null; it must not let a different record through."""
    f = fake_mlflow(readback=readback)
    loaded = _set(CASES["answerless"])
    _import(loaded)
    ds = f.datasets[_name(loaded)]
    for change in ({"expected_facts": ["A fact somebody added by hand."]}, {"reference_sql": "SELECT 1"},
                   {"expected_sources": [SOURCE]}):
        edited = records(loaded.question_set)[0]
        edited["expectations"] = {**edited["expectations"], **change}
        ds.merge_records([edited])  # by hand, in the version's dataset
        with pytest.raises(ValueError, match="^dataset_import: "):
            _import(loaded)
        ds.rows = records(loaded.question_set)  # back to this YAML's record for the next change
    assert _import(loaded) is ds  # the restored record is complete again: no write, same dataset


def test_f2_a_chat_only_field_doesnt_change_the_record():
    """expected_answer and provenance aren't in a dataset record (record()), so a question with them is the
    same record as one without."""
    plain = records(_set(CASES["answerless"]).question_set)[0]
    for case in ("expected_answer_only", "chat_provenance"):
        assert same_record(records(_set(CASES[case]).question_set)[0]) == same_record(plain)


@pytest.mark.parametrize("readback", REAL_READBACKS)
def test_f2_same_record_normalises_empty_and_null_on_both_sides(readback):
    written = records(_set(CASES["answerless"]).question_set)[0]
    assert same_record(_read_back(written, readback)) == same_record(written)


def test_f2_same_record_treats_nan_as_null_but_refuses_nan_inside_a_list():
    written = records(_set(CASES["facts_only"]).question_set)[0]
    nan_for_null = {**written, "expectations": {**written["expectations"], "reference_sql": math.nan}}
    assert same_record(nan_for_null) == same_record(written)
    with pytest.raises(ValueError):  # a NaN inside a list is not a null: the golden pin's refusal still holds
        same_record({**written, "expectations": {**written["expectations"], "key_terms": [math.nan]}})


@pytest.mark.parametrize("readback", REAL_READBACKS)
@pytest.mark.parametrize("case", ["answerless", "facts_only", "sources_only"])
def test_f2_the_pinned_read_of_such_a_dataset_gives_its_questions(fake_mlflow, readback, case):
    """The ask and grade path reads the same records back (read_pinned): they must come back as their questions."""
    fake_mlflow(readback=readback)
    loaded = _set(CASES[case])
    _import(loaded)
    [question] = read_pinned(_name(loaded)).questions
    assert question.id == "q1" and question.reference_sql is None and question.expected_route is None
    assert question.expected_facts == (["The count is 42."] if case == "facts_only" else [])
    assert [s.model_dump() for s in question.expected_sources] == ([SOURCE] if case == "sources_only" else [])
