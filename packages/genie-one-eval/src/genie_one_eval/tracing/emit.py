"""The one module that calls MLflow's span-starting and tagging API (trace review r2, decided past
the cap). Every span name and tag or metadata key it's given must be a member of the mirror's
``SpanName`` or ``TagKey`` (or a ``Patterned`` built from one); anything else raises
``ConventionError`` before MLflow is called, however the value was bound. The guard kit holds
this module as the only approved site of those calls (test_wi_m2_34, test_wi_m2_27).

Scope: this is a check against drift from the conventions contract, not a security boundary
beyond the type check: a caller can still hand over a member with the wrong value.
"""

from __future__ import annotations

import mlflow

from genie_one_eval.contracts import mlflow_conventions as conventions


def tag_dict(tags: dict) -> dict[str, str]:
    """Typed keys to MLflow's text keys, every value as text; raises on a key that isn't a TagKey."""
    return {conventions.tag_text(k): str(v) for k, v in tags.items()}


def start_root(name, *, span_type, inputs: dict, attributes: dict, tags: dict, metadata: dict,
               experiment_id: str, start_time_ns: int):
    """A trace's root span, with its tags and metadata."""
    return mlflow.start_span_no_context(
        name=conventions.span_text(name), span_type=span_type, inputs=inputs, attributes=attributes,
        tags=tag_dict(tags), metadata=tag_dict(metadata), experiment_id=experiment_id, start_time_ns=start_time_ns,
    )


def start_child(name, *, span_type, parent, inputs: dict, attributes: dict, start_time_ns: int):
    """A child span of ``parent``."""
    return mlflow.start_span_no_context(name=conventions.span_text(name), span_type=span_type, parent_span=parent,
                                        inputs=inputs, attributes=attributes, start_time_ns=start_time_ns)


def set_run_tags(tags: dict) -> None:
    """The active MLflow run's tags."""
    mlflow.set_tags(tag_dict(tags))
