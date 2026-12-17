"""The review queue (MLflow labeling session) and the version gate. Offline: the MLflow labeling
call is replaced by a fake review queue on ``mlflow.genai``; nothing reaches a live service."""

import mlflow
import pytest

from genie_one_eval.review import queue
from genie_one_eval.review.queue import ReviewQueueUnavailable, create_review_queue, require_review_queue
from genie_one_eval.scorers.labels import LabelImportError, import_drafts

NEW_MLFLOW = "3.17.2"
OLD_MLFLOW = "3.11.1"
SCHEMAS = {"facts_match": "schema-facts", "context_sufficiency": "schema-sufficiency"}


class FakeSession:
    def __init__(self, name, label_schemas):
        self.name = name
        self.label_schemas = label_schemas


class FakeReviewQueue:
    """Stands in for mlflow.genai.create_labeling_session; records what it was asked for."""

    def __init__(self):
        self.calls = []

    def create_labeling_session(self, name, **kwargs):
        self.calls.append((name, kwargs))
        return FakeSession(name, kwargs.get("label_schemas"))


@pytest.fixture
def fake_mlflow(monkeypatch):
    fake = FakeReviewQueue()
    monkeypatch.setattr(mlflow.genai, "create_labeling_session", fake.create_labeling_session)
    return fake


def _labels():
    return import_drafts(
        [
            {"item_id": "q-1", "check": "facts_match", "value": True, "model": "m-a",
             "evidence": "result row shows 3.9M"},
            {"item_id": "q-2", "check": "context_sufficiency", "value": False, "model": "m-a",
             "evidence": "the cited page does not define refunds"},
        ],
        mlflow_version=NEW_MLFLOW,
    )


def test_wi_m3_25_2_each_label_carries_its_schema_and_its_evidence_beside_it(fake_mlflow):
    rq = create_review_queue("review-q1", schemas=SCHEMAS, labels=_labels(), mlflow_version=NEW_MLFLOW)
    assert fake_mlflow.calls[0][0] == "review-q1"
    assert sorted(fake_mlflow.calls[0][1]["label_schemas"]) == ["schema-facts", "schema-sufficiency"]
    by_item = {row["item_id"]: row for row in rq.rows}
    assert by_item["q-1"]["schema"] == "schema-facts"
    assert by_item["q-1"]["evidence"] == "result row shows 3.9M"
    assert by_item["q-2"]["schema"] == "schema-sufficiency"
    assert by_item["q-2"]["evidence"] == "the cited page does not define refunds"


def test_wi_m3_25_2_a_label_whose_check_has_no_schema_refuses_the_queue(fake_mlflow):
    with pytest.raises(ValueError, match="context_sufficiency"):
        create_review_queue("review-q1", schemas={"facts_match": "schema-facts"}, labels=_labels(),
                            mlflow_version=NEW_MLFLOW)
    assert fake_mlflow.calls == []


def test_wi_m3_25_6_below_3_14_the_queue_is_refused_with_the_reason(fake_mlflow):
    with pytest.raises(ReviewQueueUnavailable) as err:
        require_review_queue(OLD_MLFLOW)
    assert str(err.value) == "review queues need MLflow 3.14.0 (WI-M3a-01)"


def test_wi_m3_25_6_import_is_refused_below_3_14_and_nothing_falls_back(fake_mlflow):
    records = [{"item_id": "q-1", "check": "facts_match", "value": True, "model": "m-a", "evidence": "x"}]
    with pytest.raises(ReviewQueueUnavailable, match="review queues need MLflow 3.14.0"):
        import_drafts(records, mlflow_version=OLD_MLFLOW)
    with pytest.raises(ReviewQueueUnavailable):
        create_review_queue("review-q1", schemas=SCHEMAS, labels=_labels(), mlflow_version=OLD_MLFLOW)
    assert fake_mlflow.calls == []


def test_wi_m3_25_6_the_minimum_is_inclusive_at_3_14_0():
    require_review_queue("3.14.0")
    require_review_queue("3.17.2")
    with pytest.raises(ReviewQueueUnavailable):
        require_review_queue("3.13.9")
    with pytest.raises(ReviewQueueUnavailable):
        require_review_queue("not-a-version")


def test_wi_m3_25_6_the_import_error_type_is_not_the_refusal():
    # a missing-evidence rejection is a LabelImportError; the version refusal is never mistaken for it
    assert not issubclass(ReviewQueueUnavailable, LabelImportError)
    assert queue.REVIEW_QUEUE_MIN_MLFLOW == "3.14.0"
