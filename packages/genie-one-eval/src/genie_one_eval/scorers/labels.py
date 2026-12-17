"""Curator labels.

A drafted label is AI output: it carries its evidence, ``drafted_by: ai`` and no confirmer. It counts toward agreement
only once a human confirms it (``confirmed_by: human``, with the reviewer). A confirmation by the drafter's own model
(or by ``ai``) is refused, and a label that doesn't meet that rule never counts. Agreement is Cohen's kappa per check
over confirmed labels only, computed by calibration.kappa; drafts never move it.

Pure: no MLflow here. Creating the review queue is genie_one_eval.review.queue.

The record keys (item_id, check, value, evidence, model) are this module's file shape, pending a contract name.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from typing import Any

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.review.queue import require_review_queue
from genie_one_eval.scorers import calibration

DRAFTED_BY = conventions.LABEL_DRAFTED_BY  # mlflow_conventions 1.24 curator_labels
CONFIRMED_BY = conventions.LABEL_CONFIRMED_BY
MIN_CONFIRMED = calibration.MIN_PAIRS  # benchmark.yaml calibration.min_pairs
NOT_EVALUABLE = f"not evaluable: fewer than {MIN_CONFIRMED} confirmed labels"


class LabelImportError(ValueError):
    """A drafted label that can't be imported; the message names the check."""


@dataclass(frozen=True)
class Label:
    item_id: str
    check: str
    draft: bool  # what the drafter said; kept on a flip
    value: bool  # the current value: the draft, or the curator's value after a flip
    evidence: str
    model: str  # the drafter's model
    drafted_by: str = DRAFTED_BY
    confirmed_by: str | None = None
    reviewer: str | None = None
    flipped: bool = False


@dataclass(frozen=True)
class AgreementReport:
    check: str
    confirmed: int
    kappa: float | None
    status: str  # "evaluable", NOT_EVALUABLE, or "not evaluable: no variation"
    possible_bias: bool  # every confirmed label matches the grader, at MIN_CONFIRMED or more
    flip_rate: float | None  # flipped confirmed labels / confirmed labels


def import_drafts(records: Iterable[dict[str, Any]], *, mlflow_version: str) -> list[Label]:
    """Drafted labels from file records. Refused on an MLflow below the review queue API, and each
    record needs a check, a boolean value, its drafter's model and non-blank evidence."""
    require_review_queue(mlflow_version)
    out = []
    for rec in records:
        check = rec.get("check")
        if not isinstance(check, str) or not check:
            raise LabelImportError("label has no check")
        item = rec.get("item_id")
        evidence = rec.get("evidence")
        if not isinstance(evidence, str) or not evidence.strip():
            raise LabelImportError(f"label {check!r} on {item!r} has no evidence")
        value = rec.get("value")
        if not isinstance(value, bool):
            raise LabelImportError(f"label {check!r} on {item!r}: value must be true or false")
        model = rec.get("model")
        if not isinstance(model, str) or not model:
            raise LabelImportError(f"label {check!r} on {item!r} names no drafter model")
        out.append(Label(item_id=item, check=check, draft=value, value=value, evidence=evidence, model=model))
    return out


def confirm(label: Label, *, reviewer: str, value: bool | None = None) -> Label:
    """A curator's confirmation: stored as confirmed_by human with the reviewer. ``value`` (optional) flips it; the
    draft is kept. The drafter's model, ``ai`` and a blank reviewer can't confirm."""
    if not isinstance(reviewer, str) or not reviewer.strip():
        raise ValueError("a confirmation needs a reviewer")
    if reviewer in (label.model, DRAFTED_BY):
        raise ValueError("a drafter can't confirm its own label")
    new = label.value if value is None else value
    if not isinstance(new, bool):
        raise ValueError("a confirmed value must be true or false")
    return replace(label, value=new, confirmed_by=CONFIRMED_BY, reviewer=reviewer, flipped=new != label.draft)


def counts_toward_agreement(label: Label) -> bool:
    """Only a human confirmation by someone other than the drafter counts (fail closed)."""
    return (label.confirmed_by == CONFIRMED_BY and bool(label.reviewer)
            and label.reviewer not in (label.model, DRAFTED_BY))


def agreement(pairs: Iterable[tuple[Label, bool]], *, check: str) -> AgreementReport:
    """Agreement for one check over its confirmed labels. ``pairs`` are (label, the grader's verdict on that item)."""
    rows = [(lab, grader) for lab, grader in pairs if lab.check == check and counts_toward_agreement(lab)]
    n = len(rows)
    flip_rate = None if n == 0 else sum(1 for lab, _ in rows if lab.flipped) / n
    if n < MIN_CONFIRMED:
        return AgreementReport(check, n, None, NOT_EVALUABLE, False, flip_rate)
    k = calibration.kappa([calibration.Pair(lab.item_id, grader, lab.value) for lab, grader in rows])
    status = "evaluable" if k is not None else "not evaluable: no variation"
    possible_bias = all(grader == lab.value for lab, grader in rows)
    return AgreementReport(check, n, None if k is None else round(float(k), 6), status, possible_bias, flip_rate)
