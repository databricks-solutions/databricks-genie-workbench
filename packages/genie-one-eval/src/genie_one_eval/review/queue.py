"""The review queue.

A review queue is an MLflow labeling session over label schemas. Creating one needs MLflow 3.14.0 or later
; below that the call is refused with the reason, and nothing falls back silently.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import mlflow

from genie_one_eval.contracts import mlflow_conventions as conventions

REVIEW_QUEUE_MIN_MLFLOW = conventions.REVIEW_QUEUE_MIN_MLFLOW  # mlflow_conventions 1.24
REFUSAL = "review queues need MLflow 3.14.0 (WI-M3a-01)"


class ReviewQueueUnavailable(RuntimeError):
    """The review queue API isn't available on this MLflow; the caller refuses, it doesn't fall back."""


def _version(text: str) -> tuple[int, ...] | None:
    """A dotted version as ints (3.17.2 ->), or None when a part isn't a number."""
    try:
        return tuple(int(part) for part in text.split("."))
    except ValueError:
        return None


def require_review_queue(mlflow_version: str) -> None:
    """Refuse unless ``mlflow_version`` is at least REVIEW_QUEUE_MIN_MLFLOW. An unreadable version is refused too."""
    have = _version(mlflow_version)
    if have is None or have < _version(REVIEW_QUEUE_MIN_MLFLOW):
        raise ReviewQueueUnavailable(REFUSAL)


@dataclass(frozen=True)
class ReviewQueue:
    name: str
    session: Any
    rows: list[dict[str, Any]] = field(default_factory=list)  # item_id, check, schema, evidence per label


def create_review_queue(name: str, *, labels: Sequence[Any], schemas: Mapping[str, str] = conventions.LABEL_SCHEMAS,
                        mlflow_version: str) -> ReviewQueue:
    """A labeling session over the schemas of the labels' checks, each row carrying its schema and evidence.

    ``schemas`` maps each check to the name of its label schema; a label whose check has none refuses the queue.
    ``labels`` are scorers.labels.Label records (their ``check``, ``item_id`` and ``evidence``).
    """
    require_review_queue(mlflow_version)
    missing = sorted({lab.check for lab in labels} - set(schemas))
    if missing:
        raise ValueError(f"no label schema for check(s): {', '.join(missing)}")
    names = sorted({schemas[lab.check] for lab in labels})
    session = mlflow.genai.create_labeling_session(name, label_schemas=names)
    rows = [{"item_id": lab.item_id, "check": lab.check, "schema": schemas[lab.check], "evidence": lab.evidence}
            for lab in labels]
    return ReviewQueue(name=name, session=session, rows=rows)
